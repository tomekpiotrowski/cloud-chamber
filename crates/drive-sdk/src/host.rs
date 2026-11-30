use std::collections::HashMap;
use std::future::Future;
use std::slice::from_raw_parts_mut;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use account::{
    API_URL, Address, Addresses, Error as AccountError, SessionManager, add_app_version,
    retry_delay,
};
use bytes::Bytes;
use prost::{Message, Name};
use prost_types::Any;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method, Response as HttpResult, StatusCode, Url};
use tokio::runtime::Handle;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace, warn};
use zeroize::Zeroize;

use crate::Error;
use crate::bridge::{Bridge, ByteArray, next_handle, respond};
use crate::proto::account_request::Payload as AccountRequestKind;
use crate::proto::response::Result as Reply;
use crate::proto::{
    AccountRequest, Address as SdkAddress, AddressKey as SdkAddressKey, Error as SdkError,
    ErrorDomain, HttpClient, HttpHeader, HttpRequest, HttpRequestType, HttpResponse, LogEvent,
    RepeatedBytesValue,
};

const REQUEST_CHUNK: i32 = 64 * 1024;
const MAX_REQUEST_BODY: usize = 16 * 1024 * 1024;
const RETRIES: u32 = 3;

/// What the Drive library asks this program to do for it.
///
/// The library makes no network requests and holds no account keys.
struct Host {
    runtime: Handle,
    /// Proton's account and Drive server.
    api: Url,
    client: Client,
    session: SessionManager,
    addresses: Addresses,
    expired: CancellationToken,
}

struct ResponseStream {
    runtime: Handle,
    state: AsyncMutex<StreamState>,
}

struct StreamState {
    response: HttpResult,
    remaining: Bytes,
}

static HOSTS: LazyLock<Mutex<HashMap<isize, Arc<Host>>>> = LazyLock::new(Mutex::default);
static REQUESTS: LazyLock<Mutex<HashMap<isize, CancellationToken>>> = LazyLock::new(Mutex::default);
static STREAMS: LazyLock<Mutex<HashMap<isize, Arc<ResponseStream>>>> =
    LazyLock::new(Mutex::default);

pub(crate) struct Registration {
    pub handle: isize,
    pub expired: CancellationToken,
}

impl Registration {
    pub fn new(
        client: Client,
        session: SessionManager,
        addresses: Addresses,
    ) -> Result<Self, Error> {
        Self::of(Host {
            runtime: Handle::current(),
            api: Url::parse(API_URL).expect("the Proton API URL is valid"),
            client,
            session,
            addresses,
            expired: CancellationToken::new(),
        })
    }

    fn of(host: Host) -> Result<Self, Error> {
        let handle = next_handle()?;
        let expired = host.expired.clone();
        HOSTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(handle, Arc::new(host));
        Ok(Self { handle, expired })
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        HOSTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.handle);
    }
}

pub(crate) fn http_callbacks() -> HttpClient {
    HttpClient {
        request_function: Some(request_http as *const () as i64),
        response_content_read_action: Some(read_http as *const () as i64),
        response_content_dispose_action: Some(dispose_http as *const () as i64),
        cancellation_action: Some(cancel_http as *const () as i64),
    }
}

fn reply_message<T: Name>(message: &T) -> Result<Any, Error> {
    Ok(Any::from_msg(message)?)
}

fn send_reply(handle: isize, result: Result<Any, Error>) {
    let reply = match result {
        Ok(value) => Reply::Value(value),
        Err(error) => {
            let domain = match &error {
                Error::Cancelled => ErrorDomain::SuccessfulCancellation,
                Error::Account(AccountError::Network(_)) => ErrorDomain::Network,
                _ => ErrorDomain::Undefined,
            };
            Reply::Error(SdkError {
                r#type: Some("drive-mount".into()),
                message: Some(error.to_string()),
                domain: Some(domain.into()),
                ..SdkError::default()
            })
        }
    };
    respond(handle, Some(reply));
}

fn find_host(handle: isize) -> Option<Arc<Host>> {
    HOSTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&handle)
        .cloned()
}

pub(crate) extern "C" fn request_account(host: isize, bytes: ByteArray, reply: isize) {
    // SAFETY: Decode synchronously while the SDK's buffer is valid.
    let request = AccountRequest::decode(unsafe { bytes.borrow() });
    match (find_host(host), request) {
        (Some(host), Ok(request)) => {
            let runtime = host.runtime.clone();
            runtime.spawn(async move {
                let result = host.account_response(request).await;
                host.note_expiry(&result);
                send_reply(reply, result);
            });
        }
        (None, _) => send_reply(reply, Err(Error::Cancelled)),
        (_, Err(error)) => send_reply(reply, Err(error.into())),
    }
}

impl Host {
    /// Let the program know once it has to sign in again.
    fn note_expiry<T>(&self, result: &Result<T, Error>) {
        if matches!(result, Err(Error::Account(AccountError::SessionExpired))) {
            self.expired.cancel();
        }
    }

    async fn account_response(&self, request: AccountRequest) -> Result<Any, Error> {
        let addresses = &self.addresses;
        match request.payload.ok_or(Error::UnexpectedReply)? {
            AccountRequestKind::GetDefaultAddress(_) => {
                address_message(addresses.default_address()?)
            }
            AccountRequestKind::GetAddress(request) => {
                address_message(addresses.by_id(request.address_id.as_deref().unwrap_or_default())?)
            }
            AccountRequestKind::GetAddressPrimaryPrivateKey(request) => {
                let address = addresses.by_id(request.address_id.as_deref().unwrap_or_default())?;
                reply_message(&*address.keys[address.primary_key_index].private_key)
            }
            AccountRequestKind::GetAddressPrivateKeys(request) => {
                let address = addresses.by_id(request.address_id.as_deref().unwrap_or_default())?;
                let mut keys = RepeatedBytesValue {
                    value: address
                        .keys
                        .iter()
                        .map(|key| key.private_key.to_vec())
                        .collect(),
                };
                let reply = reply_message(&keys);
                keys.value.zeroize();
                reply
            }
            AccountRequestKind::GetAddressPublicKeys(request) => {
                let email = request.email_address.as_deref().unwrap_or_default();
                let keys = match addresses.by_email(email) {
                    Some(address) => address
                        .keys
                        .iter()
                        .filter(|key| key.allow_verification)
                        .map(|key| key.public_key.clone())
                        .collect(),
                    None => self.session.public_keys(email).await?,
                };
                reply_message(&RepeatedBytesValue { value: keys })
            }
        }
    }
}

fn address_message(address: &Address) -> Result<Any, Error> {
    reply_message(&SdkAddress {
        address_id: Some(address.id.clone()),
        email_address: Some(address.email.clone()),
        order: Some(address.order),
        status: Some(address.status),
        primary_key_index: Some(address.primary_key_index as i32),
        keys: address
            .keys
            .iter()
            .map(|key| SdkAddressKey {
                address_id: Some(address.id.clone()),
                address_key_id: Some(key.id.clone()),
                is_active: Some(key.active),
                is_allowed_for_encryption: Some(key.allow_encryption),
                is_allowed_for_verification: Some(key.allow_verification),
            })
            .collect(),
    })
}

pub(crate) extern "C" fn disabled_feature(_: isize, _: ByteArray) -> i32 {
    0
}

pub(crate) extern "C" fn log_event(_: isize, bytes: ByteArray) {
    // SAFETY: Decode synchronously while the SDK's buffer is valid.
    if let Ok(event) = LogEvent::decode(unsafe { bytes.borrow() }) {
        // The SDK can log request URLs containing access tokens. Its category
        // and level still identify the source without retaining its message.
        let category = event.category_name.as_deref().unwrap_or_default();
        match event.level.unwrap_or_default() {
            4..=5 => error!(category, "Proton library error"),
            3 => warn!(category, "Proton library warning"),
            1..=2 => debug!(category, "Proton library activity"),
            _ => trace!(category, "Proton library activity"),
        }
    }
}

extern "C" fn request_http(host: isize, bytes: ByteArray, reply: isize) -> isize {
    let Some(host) = find_host(host) else {
        send_reply(reply, Err(Error::Cancelled));
        return 0;
    };
    // SAFETY: Decode synchronously while the SDK's buffer is valid.
    let request = HttpRequest::decode(unsafe { bytes.borrow() });
    let operation = next_handle();
    match (request, operation) {
        (Ok(request), Ok(operation)) => {
            let cancellation = CancellationToken::new();
            REQUESTS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(operation, cancellation.clone());
            let runtime = host.runtime.clone();
            runtime.spawn(async move {
                // Finish any native reads before replying. Once we reply the
                // library releases its request body stream.
                let result = match PreparedRequest::new(request, &host.api).await {
                    Ok(request) => cancellation
                        .run_until_cancelled(host.send(request))
                        .await
                        .unwrap_or(Err(Error::Cancelled)),
                    Err(error) => Err(error),
                };
                REQUESTS
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&operation);
                send_reply(reply, result);
            });
            operation
        }
        (Err(error), _) => {
            send_reply(reply, Err(error.into()));
            0
        }
        (_, Err(error)) => {
            send_reply(reply, Err(error));
            0
        }
    }
}

extern "C" fn cancel_http(operation: isize) {
    if let Some(token) = REQUESTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&operation)
    {
        token.cancel();
    }
}

struct PreparedRequest {
    url: Url,
    method: Method,
    headers: HeaderMap,
    body: Option<Bytes>,
}

impl PreparedRequest {
    /// Check a request from the library and make it ready to send.
    ///
    /// Every request sent carries the session, so this is what keeps it with
    /// Proton. `api` is Proton's own server except in tests.
    async fn new(request: HttpRequest, api: &Url) -> Result<Self, Error> {
        let kind = request.r#type();
        let url = Url::parse(request.url.as_deref().unwrap_or_default())
            .map_err(|_| Error::UnexpectedReply)?;
        if !is_proton_url(&url) && url.origin() != api.origin() {
            let host = url.host_str().unwrap_or_default().to_owned();
            return Err(Error::ForeignAddress(host));
        }
        let method = Method::from_bytes(request.method.as_deref().unwrap_or_default().as_bytes())
            .map_err(|_| Error::UnexpectedReply)?;
        if !matches!(method, Method::GET | Method::HEAD | Method::POST)
            || matches!(
                kind,
                HttpRequestType::StorageUpload | HttpRequestType::SmallUpload
            )
        {
            return Err(Error::UnexpectedReply);
        }
        let mut headers = HeaderMap::new();
        for header in request.headers {
            let name =
                HeaderName::from_bytes(header.name.as_deref().unwrap_or_default().as_bytes())
                    .map_err(|_| Error::UnexpectedReply)?;
            if name == AUTHORIZATION || name == "x-pm-uid" {
                continue;
            }
            for value in header.values {
                headers.append(
                    &name,
                    HeaderValue::from_str(&value).map_err(|_| Error::UnexpectedReply)?,
                );
            }
        }
        add_app_version(&mut headers);
        let body = if let Some(stream) = request.sdk_content_handle {
            Some(read_sdk_body(stream).await?)
        } else {
            None
        };
        Ok(Self {
            url,
            method,
            headers,
            body,
        })
    }
}

fn is_proton_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.port_or_known_default() == Some(443)
        && url.username().is_empty()
        && url.password().is_none()
        && url
            .host_str()
            .is_some_and(|host| host.ends_with(".proton.me"))
}

async fn read_sdk_body(handle: i64) -> Result<Bytes, Error> {
    let bridge = Bridge::new();
    read_body(|| bridge.read_stream(handle, REQUEST_CHUNK)).await
}

/// Collect a request body which the library hands over in pieces.
async fn read_body<F, Fut>(mut next_piece: F) -> Result<Bytes, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Vec<u8>, Error>>,
{
    let mut body = Vec::new();
    loop {
        let bytes = next_piece().await?;
        if bytes.is_empty() {
            return Ok(Bytes::from(body));
        }
        if body.len() + bytes.len() > MAX_REQUEST_BODY {
            return Err(Error::UnexpectedReply);
        }
        body.extend_from_slice(&bytes);
    }
}

impl Host {
    /// Send a request to Proton, signed with the session.
    ///
    /// That includes the storage servers which hold file contents.
    async fn send(&self, request: PreparedRequest) -> Result<Any, Error> {
        let mut session = self.session.session().await;
        let mut refreshed = false;
        let mut attempt = 0;
        let response = loop {
            let mut builder = self
                .client
                .request(request.method.clone(), request.url.clone())
                .headers(request.headers.clone());
            builder = session.authorize(builder);
            if let Some(body) = &request.body {
                builder = builder.body(body.clone());
            }

            match builder.send().await {
                Ok(response) if response.status() == StatusCode::UNAUTHORIZED && !refreshed => {
                    drop(response);
                    refreshed = true;
                    let renewed = self.session.refresh(&session).await.map_err(Error::from);
                    self.note_expiry(&renewed);
                    session = renewed?;
                }
                Ok(response)
                    if attempt < RETRIES
                        && matches!(
                            response.status(),
                            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
                        ) =>
                {
                    let delay = retry_delay(response.headers(), attempt);
                    drop(response);
                    sleep(delay).await;
                    attempt += 1;
                }
                Ok(response) => break response,
                Err(error) if attempt < RETRIES && (error.is_timeout() || error.is_connect()) => {
                    sleep(retry_delay(&HeaderMap::new(), attempt)).await;
                    attempt += 1;
                }
                Err(error) => return Err(AccountError::Network(error.without_url()).into()),
            }
        };

        let stream = next_handle()?;
        let header_map = response.headers();
        let reply = reply_message(&HttpResponse {
            status_code: Some(i32::from(response.status().as_u16())),
            headers: header_map
                .keys()
                .map(|name| HttpHeader {
                    name: Some(name.to_string()),
                    values: header_map
                        .get_all(name)
                        .iter()
                        .filter_map(|value| value.to_str().ok())
                        .map(str::to_string)
                        .collect(),
                })
                .collect(),
            bindings_content_handle: Some(stream as i64),
        })?;
        let stream_data = Arc::new(ResponseStream {
            runtime: self.runtime.clone(),
            state: AsyncMutex::new(StreamState {
                response,
                remaining: Bytes::new(),
            }),
        });
        STREAMS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(stream, stream_data);
        Ok(reply)
    }
}

extern "C" fn read_http(stream: isize, buffer: ByteArray, reply: isize) -> isize {
    let stream = STREAMS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&stream)
        .cloned();
    let Some(stream) = stream else {
        send_reply(reply, Err(Error::Cancelled));
        return 0;
    };

    // Use integer addresses to transfer this SDK-owned, pinned buffer to a
    // Rust task. The SDK holds it until send_reply resolves the read.
    let pointer = buffer.pointer as usize;
    let length = buffer.length;
    let runtime = stream.runtime.clone();
    runtime.spawn(async move {
        let result = async {
            if length == 0 {
                return reply_message(&0_i32);
            }
            if pointer == 0 || length > i32::MAX as usize {
                return Err(Error::UnexpectedReply);
            }
            let mut state = stream.state.lock().await;
            while state.remaining.is_empty() {
                let Some(bytes) = state
                    .response
                    .chunk()
                    .await
                    .map_err(|error| AccountError::Network(error.without_url()))?
                else {
                    return reply_message(&0_i32);
                };
                state.remaining = bytes;
            }
            let count = length.min(state.remaining.len());
            let bytes = state.remaining.split_to(count);
            // SAFETY: The SDK pins this buffer until it receives a reply.
            unsafe { from_raw_parts_mut(pointer as *mut u8, count) }.copy_from_slice(&bytes);
            reply_message(&(count as i32))
        }
        .await;
        send_reply(reply, result);
    });
    0
}

extern "C" fn dispose_http(stream: isize) {
    STREAMS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&stream);
}

#[cfg(test)]
mod tests;
