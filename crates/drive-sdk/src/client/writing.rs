use std::path::Path;
use std::time::SystemTime;

use chrono::{DateTime, SecondsFormat, Utc};
use tokio::runtime::Handle;
use tracing::warn;

use super::{DriveClient, NativeResource, Node, folder_node, ignore_progress};
use crate::Error;
use crate::bridge::{Bridge, error_from_sdk, receive_item};
use crate::proto::request::Payload;
use crate::proto::{
    AvailableNameTarget, DriveClientCreateFolderRequest, DriveClientGetAvailableNameRequest,
    DriveClientGetFileRevisionUploaderRequest, DriveClientGetFileUploaderRequest,
    DriveClientMoveNodesRequest, DriveClientTrashNodesRequest, FileUploaderFreeRequest, FolderNode,
    NodeMoveItem, NodeResultPair, UploadControllerAwaitCompletionRequest,
    UploadControllerDisposeRequest, UploadControllerFreeRequest, UploadFromFileRequest,
    UploadResult,
};

/// Proton Drive API response codes matched when mapping write errors.
const CODE_INVALID_VALUE: i64 = 2001;
const CODE_ALREADY_EXISTS: i64 = 2500;
const CODE_DOES_NOT_EXIST: i64 = 2501;

/// Text the library uses when folder creation cannot find the parent folder.
pub(crate) const PARENT_NOT_FOUND_MESSAGE: &str = "Parent node not found.";

/// Identifiers assigned by Proton Drive to an uploaded file or revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Uploaded {
    pub node: String,
    pub revision: String,
}

impl DriveClient {
    /// Upload a new file to a Proton Drive folder from a local path.
    ///
    /// The file is uploaded in full through the Proton library's uploader and
    /// controller handles, which are always released before returning.
    pub async fn upload_file(
        &self,
        parent: &str,
        name: &str,
        media_type: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, Error> {
        let size = i64::try_from(size).map_err(|_| Error::UnexpectedReply)?;
        let path = path.to_str().ok_or(Error::InvalidPath)?.to_owned();
        let parent = parent.to_owned();
        let name = name.to_owned();
        let media_type = media_type.to_owned();
        self.operation(|token| async move {
            let request = upload_file_request(
                self.native(),
                &parent,
                &name,
                &media_type,
                size,
                modified,
                token,
            );
            self.run_upload(request, &path, token)
                .await
                .map_err(upload_file_error)
        })
        .await
    }

    /// Upload a new revision of an existing file from a local path.
    ///
    /// The server verifies that `current_revision` is still active and refuses
    /// with a conflict if the file changed elsewhere.
    pub async fn upload_revision(
        &self,
        current_revision: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, Error> {
        let size = i64::try_from(size).map_err(|_| Error::UnexpectedReply)?;
        let path = path.to_str().ok_or(Error::InvalidPath)?.to_owned();
        let current_revision = current_revision.to_owned();
        self.operation(|token| async move {
            let request = upload_revision_request(
                self.native(),
                &current_revision,
                size,
                modified,
                token,
            );
            self.run_upload(request, &path, token)
                .await
                .map_err(upload_revision_error)
        })
        .await
    }

    /// Create a folder inside `parent` and return the new node.
    pub async fn create_folder(&self, parent: &str, name: &str) -> Result<Node, Error> {
        let parent = parent.to_owned();
        let name = name.to_owned();
        self.operation(|token| async move {
            let folder: FolderNode = self
                .0
                .bridge
                .value(create_folder_request(self.native(), &parent, &name, token))
                .await
                .map_err(create_folder_error)?;
            folder_node(folder).ok_or(Error::UnexpectedReply)
        })
        .await
    }

    /// Move or rename a single node on Proton Drive.
    pub async fn move_node(
        &self,
        node: &str,
        current_parent: &str,
        current_name: &str,
        target_parent: &str,
        target_name: &str,
    ) -> Result<(), Error> {
        let node = node.to_owned();
        let current_parent = current_parent.to_owned();
        let current_name = current_name.to_owned();
        let target_parent = target_parent.to_owned();
        let target_name = target_name.to_owned();
        self.operation(|token| async move {
            let results: Vec<NodeResultPair> = self
                .0
                .bridge
                .collect(move_node_request(
                    self.native(),
                    &node,
                    &current_parent,
                    &current_name,
                    &target_parent,
                    &target_name,
                    token,
                ))
                .await
                .map_err(move_error)?;
            check_node_results(results).map_err(move_error)
        })
        .await
    }

    /// Move a single node to Proton Drive's trash.
    pub async fn trash(&self, node: &str) -> Result<(), Error> {
        let node = node.to_owned();
        self.operation(|token| async move {
            let results: Vec<NodeResultPair> = self
                .0
                .bridge
                .collect(trash_request(self.native(), &node, token))
                .await
                .map_err(trash_error)?;
            check_node_results(results).map_err(trash_error)
        })
        .await
    }

    /// Ask Proton Drive for a free file name based on `name` inside `parent`.
    ///
    /// Used when uploading a conflict copy so it never collides with an existing
    /// entry in the same folder.
    pub async fn available_name(&self, parent: &str, name: &str) -> Result<String, Error> {
        let parent = parent.to_owned();
        let name = name.to_owned();
        self.operation(|token| async move {
            self.0
                .bridge
                .value(available_name_request(self.native(), &parent, &name, token))
                .await
                .map_err(available_name_error)
        })
        .await
    }

    async fn run_upload(
        &self,
        uploader_request: Payload,
        path: &str,
        token: i64,
    ) -> Result<Uploaded, Error> {
        let bridge = &self.0.bridge;
        let uploader: i64 = bridge.value(uploader_request).await?;
        if uploader == 0 {
            return Err(Error::UnexpectedReply);
        }
        let uploader = NativeResource::new(
            uploader,
            Payload::FileUploaderFree(FileUploaderFreeRequest {
                file_uploader_handle: Some(uploader),
            }),
        );
        let result = self.upload_with(&uploader, path, token).await;
        let cleanup = uploader.close().await;
        let uploaded = result?;
        cleanup?;
        Ok(uploaded)
    }

    async fn upload_with(
        &self,
        uploader: &NativeResource,
        path: &str,
        token: i64,
    ) -> Result<Uploaded, Error> {
        let bridge = &self.0.bridge;
        let controller: i64 = bridge
            .value(upload_from_file_request(uploader.handle, path, token))
            .await?;
        if controller == 0 {
            return Err(Error::UnexpectedReply);
        }
        let controller = UploadControllerGuard::new(controller);
        let result: Result<UploadResult, Error> = bridge
            .value(Payload::UploadControllerAwaitCompletion(
                UploadControllerAwaitCompletionRequest {
                    upload_controller_handle: Some(controller.handle),
                },
            ))
            .await;
        let cleanup = controller.close().await;
        let uploaded = result?;
        cleanup?;
        Ok(Uploaded {
            node: uploaded.node_uid.ok_or(Error::UnexpectedReply)?,
            revision: uploaded.revision_uid.ok_or(Error::UnexpectedReply)?,
        })
    }
}

/// Releases an upload controller by disposing its draft and stream before freeing the handle.
///
/// The library's free call only drops the handle table entry and does not dispose
/// the controller, so skipping dispose would leak open files and server drafts.
struct UploadControllerGuard {
    handle: i64,
    active: bool,
    runtime: Handle,
}

impl UploadControllerGuard {
    fn new(handle: i64) -> Self {
        Self {
            handle,
            active: true,
            runtime: Handle::current(),
        }
    }

    async fn close(mut self) -> Result<(), Error> {
        self.active = false;
        release_upload_controller(self.handle).await
    }
}

impl Drop for UploadControllerGuard {
    fn drop(&mut self) {
        if self.active {
            let handle = self.handle;
            self.active = false;
            self.runtime.spawn(async move {
                if let Err(error) = release_upload_controller(handle).await {
                    warn!(%error, "could not release an upload controller");
                }
            });
        }
    }
}

async fn release_upload_controller(handle: i64) -> Result<(), Error> {
    let bridge = Bridge::new();
    let dispose = bridge
        .empty(Payload::UploadControllerDispose(
            UploadControllerDisposeRequest {
                upload_controller_handle: Some(handle),
            },
        ))
        .await;
    let free = bridge
        .empty(Payload::UploadControllerFree(UploadControllerFreeRequest {
            upload_controller_handle: Some(handle),
        }))
        .await;
    dispose?;
    free
}

/// Format a timestamp in the ISO 8601 form Proton's library parser accepts.
///
/// The library accepts at most 7 fractional digits, so microseconds with a `Z`
/// suffix preserve sub-second precision without exceeding the limit.
pub(crate) fn format_modification_time(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Micros, true)
}

pub(crate) fn upload_file_request(
    client_handle: Option<i64>,
    parent: &str,
    name: &str,
    media_type: &str,
    size: i64,
    modified: Option<SystemTime>,
    token: i64,
) -> Payload {
    Payload::DriveClientGetFileUploader(DriveClientGetFileUploaderRequest {
        client_handle,
        parent_folder_uid: Some(parent.into()),
        name: Some(name.into()),
        media_type: Some(media_type.into()),
        size: Some(size),
        last_modification_time: modified.map(format_modification_time),
        additional_metadata: Vec::new(),
        override_existing_draft_by_other_client: Some(false),
        no_waiting: None,
        cancellation_token_source_handle: Some(token),
    })
}

pub(crate) fn upload_revision_request(
    client_handle: Option<i64>,
    current_revision: &str,
    size: i64,
    modified: Option<SystemTime>,
    token: i64,
) -> Payload {
    Payload::DriveClientGetFileRevisionUploader(DriveClientGetFileRevisionUploaderRequest {
        client_handle,
        current_active_revision_uid: Some(current_revision.into()),
        size: Some(size),
        last_modification_time: modified.map(format_modification_time),
        additional_metadata: Vec::new(),
        no_waiting: None,
        cancellation_token_source_handle: Some(token),
    })
}

pub(crate) fn upload_from_file_request(uploader_handle: i64, path: &str, token: i64) -> Payload {
    Payload::UploadFromFile(UploadFromFileRequest {
        uploader_handle: Some(uploader_handle),
        thumbnails: Vec::new(),
        file_path: Some(path.into()),
        progress_action: Some(ignore_progress as *const () as i64),
        cancellation_token_source_handle: Some(token),
        sha1_function: None,
    })
}

pub(crate) fn create_folder_request(
    client_handle: Option<i64>,
    parent: &str,
    name: &str,
    token: i64,
) -> Payload {
    Payload::DriveClientCreateFolder(DriveClientCreateFolderRequest {
        client_handle,
        parent_folder_uid: Some(parent.into()),
        folder_name: Some(name.into()),
        last_modification_time: None,
        cancellation_token_source_handle: Some(token),
    })
}

pub(crate) fn move_node_request(
    client_handle: Option<i64>,
    node: &str,
    current_parent: &str,
    current_name: &str,
    target_parent: &str,
    target_name: &str,
    token: i64,
) -> Payload {
    Payload::DriveClientMoveNodes(DriveClientMoveNodesRequest {
        client_handle,
        items: vec![NodeMoveItem {
            node_uid: Some(node.into()),
            current_parent_uid: Some(current_parent.into()),
            current_name: Some(current_name.into()),
            target_name: Some(target_name.into()),
            new_media_type: None,
        }],
        target_parent_folder_uid: Some(target_parent.into()),
        cancellation_token_source_handle: Some(token),
        yield_action: Some(receive_item as *const () as i64),
    })
}

pub(crate) fn trash_request(client_handle: Option<i64>, node: &str, token: i64) -> Payload {
    Payload::DriveClientTrashNodes(DriveClientTrashNodesRequest {
        client_handle,
        node_uids: vec![node.into()],
        cancellation_token_source_handle: Some(token),
        yield_action: Some(receive_item as *const () as i64),
    })
}

pub(crate) fn available_name_request(
    client_handle: Option<i64>,
    parent: &str,
    name: &str,
    token: i64,
) -> Payload {
    Payload::DriveClientGetAvailableName(DriveClientGetAvailableNameRequest {
        client_handle,
        parent_folder_uid: Some(parent.into()),
        name: Some(name.into()),
        cancellation_token_source_handle: Some(token),
        target: Some(AvailableNameTarget::File.into()),
    })
}

pub(crate) fn check_node_results(results: Vec<NodeResultPair>) -> Result<(), Error> {
    if results.is_empty() {
        return Err(Error::UnexpectedReply);
    }
    for pair in results {
        if let Some(error) = pair.error {
            return Err(error_from_sdk(error));
        }
    }
    Ok(())
}

fn is_api_exception(kind: &str) -> bool {
    kind == "ProtonApiException" || kind.starts_with("ProtonApiException<")
}

pub(crate) fn upload_file_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::ParentMissing,
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::ParentMissing
        }
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_ALREADY_EXISTS) =>
        {
            Error::NameExists
        }
        Error::Library {
            kind,
            message,
            code,
        } if kind == "ValidationException"
            || (is_api_exception(&kind) && code == Some(CODE_INVALID_VALUE)) =>
        {
            Error::InvalidName(message)
        }
        error => error,
    }
}

pub(crate) fn upload_revision_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::NodeMissing,
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_ALREADY_EXISTS) =>
        {
            Error::RevisionConflict
        }
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::NodeMissing
        }
        error => error,
    }
}

pub(crate) fn create_folder_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::ParentMissing,
        Error::Library { kind, message, .. }
            if kind == "InvalidOperationException" && message == PARENT_NOT_FOUND_MESSAGE =>
        {
            Error::ParentMissing
        }
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_ALREADY_EXISTS) =>
        {
            Error::NameExists
        }
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::ParentMissing
        }
        Error::Library {
            kind,
            message,
            code,
        } if kind == "ValidationException"
            || (is_api_exception(&kind) && code == Some(CODE_INVALID_VALUE)) =>
        {
            Error::InvalidName(message)
        }
        error => error,
    }
}

pub(crate) fn move_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::ParentMissing,
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_ALREADY_EXISTS) =>
        {
            Error::NameExists
        }
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::ParentMissing
        }
        Error::Library {
            kind,
            message,
            code,
        } if kind == "ValidationException"
            || (is_api_exception(&kind) && code == Some(CODE_INVALID_VALUE)) =>
        {
            Error::InvalidName(message)
        }
        error => error,
    }
}

pub(crate) fn trash_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::ParentMissing,
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::ParentMissing
        }
        error => error,
    }
}

pub(crate) fn available_name_error(error: Error) -> Error {
    match error {
        Error::Library { kind, .. } if kind == "NodeNotFoundException" => Error::ParentMissing,
        Error::Library { kind, code, .. }
            if is_api_exception(&kind) && code == Some(CODE_DOES_NOT_EXIST) =>
        {
            Error::ParentMissing
        }
        error => error,
    }
}

/// Guess the media type of a file from its extension.
///
/// Proton Drive stores a media type alongside each file and uses it to display
/// icons and previews. Unknown extensions fall back to `application/octet-stream`.
pub fn media_type(name: &str) -> &'static str {
    let extension = match Path::new(name).extension().and_then(|value| value.to_str()) {
        Some(extension) => extension.to_ascii_lowercase(),
        None => return "application/octet-stream",
    };
    match extension.as_str() {
        "txt" | "log" => "text/plain",
        "md" | "markdown" => "text/markdown",
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "csv" => "text/csv",
        "js" | "mjs" => "text/javascript",
        "ts" | "mts" => "text/typescript",
        "json" => "application/json",
        "xml" => "application/xml",
        "yaml" | "yml" => "application/yaml",
        "toml" => "application/toml",
        "rs" => "text/x-rust",
        "py" => "text/x-python",
        "c" | "h" => "text/x-c",
        "cc" | "cpp" | "cxx" | "hpp" => "text/x-c++",
        "go" => "text/x-go",
        "java" => "text/x-java",
        "sh" => "application/x-sh",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "bmp" => "image/bmp",
        "ico" => "image/x-icon",
        "tif" | "tiff" => "image/tiff",
        "avif" => "image/avif",
        "mp3" => "audio/mpeg",
        "ogg" => "audio/ogg",
        "wav" => "audio/wav",
        "flac" => "audio/flac",
        "m4a" => "audio/mp4",
        "mp4" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "avi" => "video/x-msvideo",
        "zip" => "application/zip",
        "tar" => "application/x-tar",
        "gz" => "application/gzip",
        "xz" => "application/x-xz",
        "zst" => "application/zstd",
        "7z" => "application/x-7z-compressed",
        "rar" => "application/vnd.rar",
        "wasm" => "application/wasm",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" => "application/vnd.oasis.opendocument.text",
        "ods" => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" => "application/vnd.oasis.opendocument.presentation",
        "rtf" => "application/rtf",
        "epub" => "application/epub+zip",
        _ => "application/octet-stream",
    }
}
