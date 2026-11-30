use std::collections::HashMap;
use std::slice::from_raw_parts;
use std::sync::atomic::AtomicIsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use prost::{Message, Name};
use prost_types::Any;
use tokio::sync::oneshot::{Sender, channel};
use zeroize::{Zeroize, Zeroizing};

use crate::Error;
use crate::proto::request::Payload;
use crate::proto::response::Result as ResponseResult;
use crate::proto::{
    CancellationTokenSourceCancelRequest, CancellationTokenSourceCreateRequest,
    CancellationTokenSourceFreeRequest, Error as SdkError, ErrorDomain, Request, Response,
    StreamReadRequest,
};

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct ByteArray {
    pub pointer: *const u8,
    pub length: usize,
}

impl From<&[u8]> for ByteArray {
    fn from(bytes: &[u8]) -> Self {
        Self {
            pointer: bytes.as_ptr(),
            length: bytes.len(),
        }
    }
}

impl ByteArray {
    /// Borrow bytes owned by the caller for the duration of a native callback.
    ///
    /// The nonempty buffer must be valid until the borrow ends.
    pub unsafe fn borrow(&self) -> &[u8] {
        if self.length == 0 {
            return &[];
        }
        // SAFETY: The library owns this buffer until the callback returns.
        unsafe { from_raw_parts(self.pointer, self.length) }
    }
}

unsafe extern "C" {
    fn proton_drive_sdk_handle_request(
        request: ByteArray,
        bindings_handle: isize,
        response_action: extern "C" fn(isize, ByteArray),
    );
    fn proton_drive_sdk_handle_response(sdk_handle: isize, response: ByteArray);
}

pub(crate) fn respond(handle: isize, result: Option<ResponseResult>) {
    let mut response = Response { result };
    #[cfg(test)]
    if replies::deliver(handle, &response) {
        return;
    }
    let bytes = Zeroizing::new(response.encode_to_vec());
    if let Some(ResponseResult::Value(value)) = &mut response.result {
        value.value.zeroize();
    }
    // SAFETY: The library parses the response before returning. The callback
    // provides the matching handle for this one reply.
    unsafe { proton_drive_sdk_handle_response(handle, bytes.as_slice().into()) }
}

struct Reply {
    response: Response,
    items: Vec<Vec<u8>>,
    buffer: Option<Vec<u8>>,
}

struct ReplyData {
    value: Option<Any>,
    items: Vec<Vec<u8>>,
    buffer: Option<Vec<u8>>,
}

struct Pending {
    sender: Sender<Result<Reply, Error>>,
    items: Vec<Vec<u8>>,
    buffer: Option<Vec<u8>>,
}

type PendingReplies = HashMap<isize, Pending>;

static NEXT_HANDLE: AtomicIsize = AtomicIsize::new(1);
static PENDING: LazyLock<Mutex<PendingReplies>> = LazyLock::new(Mutex::default);

pub(crate) fn next_handle() -> Result<isize, Error> {
    NEXT_HANDLE
        .fetch_update(Relaxed, Relaxed, |handle| handle.checked_add(1))
        .map_err(|_| Error::HandleExhausted)
}

fn pending_replies() -> MutexGuard<'static, PendingReplies> {
    PENDING.lock().unwrap_or_else(PoisonError::into_inner)
}

struct PendingReply(isize);

impl Drop for PendingReply {
    fn drop(&mut self) {
        pending_replies().remove(&self.0);
    }
}

/// Messages the library uses when it rejects a file or folder name.
pub(crate) const INVALID_NAME_MESSAGES: [&str; 2] = [
    "Name must not be empty",
    "Name must be 255 characters long at most",
];

/// Convert an error returned by the Proton library into a typed error.
///
/// The mount reacts differently to conflicts, missing folders, invalid names,
/// and network outages, so those are pulled out of the library's generic error
/// message here.
pub(crate) fn error_from_sdk(error: SdkError) -> Error {
    let domain = error.domain();
    let kind = error.r#type.unwrap_or_default();
    let message = error.message.unwrap_or_default();
    let code = error.primary_code;
    let secondary = error.secondary_code;

    if domain == ErrorDomain::SuccessfulCancellation {
        return Error::Cancelled;
    }
    if domain == ErrorDomain::Network
        || (domain == ErrorDomain::Transport && secondary.unwrap_or(0) == 0)
    {
        return Error::Network(message);
    }
    match kind.as_str() {
        "NodeWithSameNameExistsException" => Error::NameExists,
        "RevisionDraftConflictException" => Error::RevisionConflict,
        "ParentFolderNotFoundException" => Error::ParentMissing,
        "ValidationException"
            if INVALID_NAME_MESSAGES
                .iter()
                .any(|text| message.starts_with(text)) =>
        {
            Error::InvalidName(message)
        }
        _ => Error::Library {
            kind,
            message,
            code,
        },
    }
}

fn reply_value(response: Response) -> Result<Option<Any>, Error> {
    match response.result {
        None => Ok(None),
        Some(ResponseResult::Value(value)) => Ok(Some(value)),
        Some(ResponseResult::Error(error)) => Err(error_from_sdk(error)),
    }
}

extern "C" fn receive_reply(handle: isize, bytes: ByteArray) {
    let pending = pending_replies().remove(&handle);
    if let Some(Pending {
        sender,
        items,
        buffer,
    }) = pending
    {
        // SAFETY: Decode an owned reply while the library's buffer is alive.
        let result = Response::decode(unsafe { bytes.borrow() })
            .map(|response| Reply {
                response,
                items,
                buffer,
            })
            .map_err(Error::from);
        let _ = sender.send(result);
    }
}

pub(crate) extern "C" fn receive_item(handle: isize, bytes: ByteArray) {
    if let Some(pending) = pending_replies().get_mut(&handle) {
        // SAFETY: Copy the library's buffer before returning.
        pending.items.push(unsafe { bytes.borrow() }.to_vec());
    }
}

/// Sends typed messages to Proton's native Drive library.
#[derive(Clone, Default)]
pub struct Bridge {
    _private: (),
}

/// A cancellation source owned by the Proton library.
#[derive(Debug)]
pub struct CancellationToken(pub(crate) i64);

impl Bridge {
    pub fn new() -> Self {
        Self::default()
    }

    async fn call_raw(
        &self,
        handle: isize,
        payload: Payload,
        buffer: Option<Vec<u8>>,
    ) -> Result<ReplyData, Error> {
        let (sender, receiver) = channel();
        // A pending native stream read owns its buffer until the native
        // callback completes, even when its Rust caller is cancelled.
        let _pending = if buffer.is_none() {
            Some(PendingReply(handle))
        } else {
            None
        };
        pending_replies().insert(
            handle,
            Pending {
                sender,
                items: Vec::new(),
                buffer,
            },
        );

        let mut request = Request {
            payload: Some(payload),
        };
        let bytes = Zeroizing::new(request.encode_to_vec());
        if let Some(Payload::DriveClientCreate(create)) = &mut request.payload {
            create.cache_encryption_key.zeroize();
        }
        // SAFETY: The library parses the request before returning. Callbacks
        // find their owned reply and item storage by handle.
        unsafe { proton_drive_sdk_handle_request(bytes.as_slice().into(), handle, receive_reply) };

        drop(bytes);
        let reply = receiver.await.map_err(|_| Error::ReplyClosed)??;
        Ok(ReplyData {
            value: reply_value(reply.response)?,
            items: reply.items,
            buffer: reply.buffer,
        })
    }

    pub(crate) async fn value_at<T: Default + Name>(
        &self,
        handle: isize,
        payload: Payload,
    ) -> Result<Option<T>, Error> {
        let value = self.call_raw(handle, payload, None).await?.value;
        value
            .map(|value| value.to_msg())
            .transpose()
            .map_err(Error::from)
    }

    pub(crate) async fn optional<T: Default + Name>(
        &self,
        payload: Payload,
    ) -> Result<Option<T>, Error> {
        self.value_at(next_handle()?, payload).await
    }

    pub(crate) async fn value<T: Default + Name>(&self, payload: Payload) -> Result<T, Error> {
        self.optional(payload).await?.ok_or(Error::UnexpectedReply)
    }

    pub(crate) async fn empty(&self, payload: Payload) -> Result<(), Error> {
        let ReplyData { value, items, .. } = self.call_raw(next_handle()?, payload, None).await?;
        if value.is_some() || !items.is_empty() {
            return Err(Error::UnexpectedReply);
        }
        Ok(())
    }

    pub(crate) async fn collect<T: Default + Message>(
        &self,
        payload: Payload,
    ) -> Result<Vec<T>, Error> {
        let ReplyData { value, items, .. } = self.call_raw(next_handle()?, payload, None).await?;
        if value.is_some() {
            return Err(Error::UnexpectedReply);
        }
        items
            .into_iter()
            .map(|bytes| T::decode(bytes.as_slice()).map_err(Error::from))
            .collect()
    }

    pub(crate) async fn read_stream(&self, handle: i64, length: i32) -> Result<Vec<u8>, Error> {
        let mut buffer = vec![0; usize::try_from(length).map_err(|_| Error::UnexpectedReply)?];
        let request = Payload::StreamRead(StreamReadRequest {
            stream_handle: Some(handle),
            buffer_pointer: Some(buffer.as_mut_ptr() as i64),
            buffer_length: Some(length),
        });
        let reply = self.call_raw(next_handle()?, request, Some(buffer)).await?;
        let count: i32 = reply.value.ok_or(Error::UnexpectedReply)?.to_msg()?;
        if !(0..=length).contains(&count) {
            return Err(Error::UnexpectedReply);
        }
        let mut bytes = reply.buffer.ok_or(Error::UnexpectedReply)?;
        bytes.truncate(count as usize);
        Ok(bytes)
    }

    pub async fn create_cancellation_token(&self) -> Result<CancellationToken, Error> {
        let handle = self
            .value(Payload::CancellationTokenSourceCreate(
                CancellationTokenSourceCreateRequest {},
            ))
            .await?;
        if handle == 0 {
            return Err(Error::UnexpectedReply);
        }
        Ok(CancellationToken(handle))
    }

    pub async fn cancel(&self, token: &CancellationToken) -> Result<(), Error> {
        self.empty(Payload::CancellationTokenSourceCancel(
            CancellationTokenSourceCancelRequest {
                cancellation_token_source_handle: Some(token.0),
            },
        ))
        .await
    }

    pub async fn free_cancellation_token(&self, token: CancellationToken) -> Result<(), Error> {
        self.empty(Payload::CancellationTokenSourceFree(
            CancellationTokenSourceFreeRequest {
                cancellation_token_source_handle: Some(token.0),
            },
        ))
        .await
    }
}

#[cfg(test)]
pub(crate) mod replies;

#[cfg(test)]
mod tests;
