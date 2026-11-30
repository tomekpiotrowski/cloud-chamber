use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use account::{API_URL, SessionManager, http_client};
use chrono::DateTime;
use reqwest::Client;
use tokio::runtime::Handle;
use tracing::{debug, warn};

use crate::Error;
use crate::bridge::{Bridge, ByteArray, CancellationToken, receive_item};
use crate::host::{Registration, disabled_feature, http_callbacks, log_event, request_account};
use crate::proto::drive_event::Event;
use crate::proto::node::Node as SdkNodeKind;
use crate::proto::request::Payload;
use crate::proto::string_result::Result as NameResult;
use crate::proto::telemetry::Logger;
use crate::proto::{
    DownloadControllerAwaitCompletionRequest, DownloadControllerFreeRequest, DownloadToFileRequest,
    DriveClientCreateRequest, DriveClientEnumerateEventsRequest,
    DriveClientEnumerateFolderChildrenRequest, DriveClientEnumerateNodesRequest,
    DriveClientFreeRequest, DriveClientGetFileDownloaderRequest,
    DriveClientGetMyFilesFolderRequest, DriveClientGetNodeRequest, DriveEvent as SdkEvent,
    FileDownloaderFreeRequest, FolderNode, Node as SdkNode, ProtonDriveClientOptions, StringResult,
    Telemetry,
};

/// How many nodes the library reads from Proton in one request.
const NODE_BATCH: usize = 50;

/// Proton Docs and Sheets, which are listed as files.
///
/// Drive holds none of their contents, so reading one would give an empty file.
const ONLINE_ONLY: [&str; 2] = ["application/vnd.proton.doc", "application/vnd.proton.sheet"];

/// What the library says about an entry whose data on Proton is incomplete.
///
/// Such an entry must not hide the others in its folder.
///
/// The library uses the same kind of error for unrelated failures, which have to
/// stay errors, so the text tells them apart. A test checks that the pinned
/// library source still says each of these.
const INCOMPLETE_ENTRY: [&str; 8] = [
    "Node is a folder, but folder properties are missing",
    "Node is an album, but album properties are missing",
    "Node is a file, but file properties are missing",
    "Node is a non-draft file, but active revision properties are missing",
    "Folder node does not have a key",
    "No share available to access node",
    "No album node passphrase decryption key found",
    "Cyclic parent structure detected",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: String,
    pub parent: Option<String>,
    pub name: Option<String>,
    pub event_scope: String,
    pub created: SystemTime,
    pub trashed: bool,
    pub kind: NodeKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeKind {
    Folder,
    File(Revision),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revision {
    pub id: String,
    pub claimed_size: Option<u64>,
    pub storage_size: u64,
    pub modified: Option<SystemTime>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveEvent {
    pub cursor: Option<String>,
    pub kind: EventKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventKind {
    Updated {
        id: String,
        parent: Option<String>,
        trashed: bool,
    },
    Deleted {
        id: String,
    },
    ContinuityLost,
    ScopeAccessLost,
    CursorAdvanced,
    Other,
}

/// A connection to Proton Drive.
#[derive(Clone)]
pub struct DriveClient(Arc<Connection>);

struct Connection {
    bridge: Bridge,
    native: Option<NativeResource>,
    registration: Option<Registration>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        let native = self.native.take();
        let registration = self.registration.take();
        if let Some(native) = native {
            let runtime = native.runtime.clone();
            runtime.spawn(async move {
                let _registration = registration;
                if let Err(error) = native.close().await {
                    warn!(%error, "could not release the Proton Drive client");
                }
            });
        }
    }
}

impl DriveClient {
    pub async fn connect(
        session: SessionManager,
        cache_path: &Path,
        client_uid: Option<&str>,
    ) -> Result<Self, Error> {
        let addresses = session.addresses().await?;
        let current = session.session().await;
        let cache_path = cache_path.to_str().ok_or(Error::InvalidPath)?;
        let bridge = Bridge::new();
        let client: Client = http_client()?;
        let registration = Registration::new(client, session, addresses)?;
        let handle: i64 = bridge
            .value_at(
                registration.handle,
                create_request(API_URL, Some(cache_path), current.cache_key(), client_uid),
            )
            .await?
            .filter(|handle| *handle != 0)
            .ok_or(Error::UnexpectedReply)?;

        Ok(Self(Arc::new(Connection {
            bridge,
            native: Some(NativeResource::new(
                handle,
                Payload::DriveClientFree(DriveClientFreeRequest {
                    client_handle: Some(handle),
                }),
            )),
            registration: Some(registration),
        })))
    }

    pub async fn session_expired(&self) {
        self.0
            .registration
            .as_ref()
            .unwrap()
            .expired
            .cancelled()
            .await;
    }

    fn native(&self) -> Option<i64> {
        self.0.native.as_ref().map(|native| native.handle)
    }

    async fn operation<T, F, Fut>(&self, request: F) -> Result<T, Error>
    where
        F: FnOnce(i64) -> Fut,
        Fut: Future<Output = Result<T, Error>>,
    {
        let token = CancelGuard::new(self.0.bridge.create_cancellation_token().await?);
        let result = request(token.token.as_ref().unwrap().0).await;
        let cleanup = token.close().await;
        let result = result?;
        cleanup?;
        Ok(result)
    }

    pub async fn my_files_folder(&self) -> Result<Node, Error> {
        self.operation(|token| async move {
            let folder: FolderNode = self
                .0
                .bridge
                .value(Payload::DriveClientGetMyFilesFolder(
                    DriveClientGetMyFilesFolderRequest {
                        client_handle: self.native(),
                        cancellation_token_source_handle: Some(token),
                    },
                ))
                .await?;
            folder_node(folder).ok_or(Error::UnexpectedReply)
        })
        .await
    }

    pub async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, Error> {
        let ids: Vec<String> = self
            .operation(|token| async move {
                self.0
                    .bridge
                    .collect(Payload::DriveClientEnumerateFolderChildren(
                        DriveClientEnumerateFolderChildrenRequest {
                            client_handle: self.native(),
                            folder_uid: Some(folder.into()),
                            yield_action: Some(receive_item as *const () as i64),
                            cancellation_token_source_handle: Some(token),
                        },
                    ))
                    .await
            })
            .await?;
        self.nodes(&ids).await
    }

    /// A node, unless it has gone or is of a kind the library cannot read.
    pub async fn node(&self, id: &str) -> Result<Option<Node>, Error> {
        let result = self
            .operation(|token| async move {
                let node: Option<SdkNode> = self
                    .0
                    .bridge
                    .optional(Payload::DriveClientGetNode(DriveClientGetNodeRequest {
                        client_handle: self.native(),
                        node_uid: Some(id.into()),
                        cancellation_token_source_handle: Some(token),
                    }))
                    .await?;
                Ok(node.and_then(convert_node))
            })
            .await;
        match result {
            Err(error) if is_unreadable(&error) => {
                warn!(id, %error, "skipping a Drive entry the library cannot read");
                Ok(None)
            }
            result => result,
        }
    }

    /// The nodes which exist and can be read, in the order asked for.
    pub async fn nodes(&self, ids: &[String]) -> Result<Vec<Node>, Error> {
        readable_nodes(ids, |batch| self.fetch_nodes(batch)).await
    }

    async fn fetch_nodes(&self, ids: Vec<String>) -> Result<Vec<Node>, Error> {
        self.operation(|token| async move {
            let nodes: Vec<SdkNode> = self
                .0
                .bridge
                .collect(Payload::DriveClientEnumerateNodes(
                    DriveClientEnumerateNodesRequest {
                        client_handle: self.native(),
                        node_uids: ids,
                        yield_action: Some(receive_item as *const () as i64),
                        cancellation_token_source_handle: Some(token),
                    },
                ))
                .await?;
            Ok(nodes.into_iter().filter_map(convert_node).collect())
        })
        .await
    }

    pub async fn events(
        &self,
        scope: &str,
        cursor: Option<&str>,
    ) -> Result<Vec<DriveEvent>, Error> {
        self.operation(|token| async move {
            let events: Vec<SdkEvent> = self
                .0
                .bridge
                .collect(Payload::DriveClientEnumerateEvents(
                    DriveClientEnumerateEventsRequest {
                        client_handle: self.native(),
                        tree_event_scope_id: Some(scope.into()),
                        cursor_event_id: cursor.map(str::to_owned),
                        yield_action: Some(receive_item as *const () as i64),
                        cancellation_token_source_handle: Some(token),
                    },
                ))
                .await?;
            Ok(events.into_iter().map(convert_event).collect())
        })
        .await
    }

    pub async fn download_to_file(&self, revision: &str, path: &Path) -> Result<(), Error> {
        self.operation(|token| self.download(revision, path, token))
            .await
    }

    async fn download(&self, revision: &str, path: &Path, token: i64) -> Result<(), Error> {
        let path = path.to_str().ok_or(Error::InvalidPath)?;
        let bridge = &self.0.bridge;
        let downloader: i64 = bridge
            .value(Payload::DriveClientGetFileDownloader(
                DriveClientGetFileDownloaderRequest {
                    client_handle: self.native(),
                    revision_uid: Some(revision.into()),
                    no_waiting: None,
                    cancellation_token_source_handle: Some(token),
                },
            ))
            .await?;
        let downloader = NativeResource::new(
            downloader,
            Payload::FileDownloaderFree(FileDownloaderFreeRequest {
                file_downloader_handle: Some(downloader),
            }),
        );
        let result = self.download_with(&downloader, path, token).await;
        let cleanup = downloader.close().await;
        result?;
        cleanup
    }

    async fn download_with(
        &self,
        downloader: &NativeResource,
        path: &str,
        token: i64,
    ) -> Result<(), Error> {
        let bridge = &self.0.bridge;
        let controller: i64 = bridge
            .value(Payload::DownloadToFile(DownloadToFileRequest {
                downloader_handle: Some(downloader.handle),
                file_path: Some(path.into()),
                progress_action: Some(ignore_progress as *const () as i64),
                cancellation_token_source_handle: Some(token),
            }))
            .await?;
        let controller = NativeResource::new(
            controller,
            Payload::DownloadControllerFree(DownloadControllerFreeRequest {
                download_controller_handle: Some(controller),
            }),
        );
        let result = bridge
            .empty(Payload::DownloadControllerAwaitCompletion(
                DownloadControllerAwaitCompletionRequest {
                    download_controller_handle: Some(controller.handle),
                },
            ))
            .await
            .map_err(download_error);
        let cleanup = controller.close().await;
        result?;
        cleanup
    }
}

/// Whether the library gave up because of the entry it met.
///
/// It does so for uploads which have not finished, for types it does not know and
/// for entries with parts missing.
fn is_unreadable(error: &Error) -> bool {
    let Error::Library { kind, message, .. } = error else {
        return false;
    };
    match kind.as_str() {
        "NotSupportedException" => true,
        "InvalidOperationException" => INCOMPLETE_ENTRY
            .iter()
            .any(|text| message.starts_with(text)),
        _ => false,
    }
}

/// Fetch nodes while leaving out the ones the library cannot read.
///
/// One such node fails the whole request it is part of, and a folder must still
/// list everything else.
///
/// A failed batch is halved until the unreadable nodes are alone. Other failures
/// are returned, so that a listing is never silently cut short.
async fn readable_nodes<F, Fut>(ids: &[String], fetch: F) -> Result<Vec<Node>, Error>
where
    F: Fn(Vec<String>) -> Fut,
    Fut: Future<Output = Result<Vec<Node>, Error>>,
{
    let mut nodes = Vec::new();
    // The next batch to fetch is last.
    let mut pending: Vec<&[String]> = ids.chunks(NODE_BATCH).rev().collect();
    while let Some(batch) = pending.pop() {
        match fetch(batch.to_vec()).await {
            Ok(found) => nodes.extend(found),
            Err(error) if is_unreadable(&error) => match batch {
                [id] => warn!(%id, %error, "skipping a Drive entry the library cannot read"),
                _ => {
                    let (first, second) = batch.split_at(batch.len() / 2);
                    pending.extend([second, first]);
                }
            },
            Err(error) => return Err(error),
        }
    }
    Ok(nodes)
}

/// Name a download which arrived but could not be trusted.
fn download_error(error: Error) -> Error {
    match error {
        Error::Library { kind, message, .. }
            if matches!(
                kind.as_str(),
                "DataIntegrityException" | "FileContentsDecryptionException"
            ) =>
        {
            Error::Verification(message)
        }
        error => error,
    }
}

pub(crate) fn create_request(
    base_url: &str,
    cache_path: Option<&str>,
    cache_key: &[u8; 32],
    client_uid: Option<&str>,
) -> Payload {
    Payload::DriveClientCreate(DriveClientCreateRequest {
        base_url: Some(base_url.into()),
        http_client: Some(http_callbacks()),
        client_options: Some(ProtonDriveClientOptions {
            uid: client_uid.map(str::to_owned),
            bindings_language: Some("Rust".into()),
            block_transfer_parallelism: Some(4),
            ..ProtonDriveClientOptions::default()
        }),
        account_request_action: Some(request_account as *const () as i64),
        cache_path: cache_path.map(str::to_owned),
        telemetry: Some(Telemetry {
            logger: Some(Logger::LogAction(log_event as *const () as i64)),
            record_metric_action: None,
        }),
        feature_enabled_function: Some(disabled_feature as *const () as i64),
        cache_encryption_key: Some(cache_key.to_vec()),
        search_index_path: None,
    })
}

extern "C" fn ignore_progress(_: isize, _: ByteArray) {}

struct NativeResource {
    handle: i64,
    release: Option<Payload>,
    runtime: Handle,
}

impl NativeResource {
    fn new(handle: i64, release: Payload) -> Self {
        Self {
            handle,
            release: Some(release),
            runtime: Handle::current(),
        }
    }

    async fn close(mut self) -> Result<(), Error> {
        Bridge::new().empty(self.release.take().unwrap()).await
    }
}

impl Drop for NativeResource {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            self.runtime.spawn(async move {
                if let Err(error) = Bridge::new().empty(release).await {
                    warn!(%error, "could not release a Proton library resource");
                }
            });
        }
    }
}

struct CancelGuard {
    token: Option<CancellationToken>,
    runtime: Handle,
}

impl CancelGuard {
    fn new(token: CancellationToken) -> Self {
        Self {
            token: Some(token),
            runtime: Handle::current(),
        }
    }

    async fn close(mut self) -> Result<(), Error> {
        Bridge::new()
            .free_cancellation_token(self.token.take().unwrap())
            .await
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.runtime.spawn(async move {
                let bridge = Bridge::new();
                let _ = bridge.cancel(&token).await;
                let _ = bridge.free_cancellation_token(token).await;
            });
        }
    }
}

fn convert_name(value: Option<StringResult>) -> Option<String> {
    match value?.result? {
        NameResult::Value(name) => Some(name),
        NameResult::Error(_) => None,
    }
}

fn folder_node(folder: FolderNode) -> Option<Node> {
    Some(Node {
        id: folder.uid?,
        parent: folder.parent_uid,
        name: convert_name(folder.name),
        event_scope: folder.tree_event_scope_id.unwrap_or_default(),
        created: folder
            .creation_time
            .and_then(|value| value.try_into().ok())
            .unwrap_or(UNIX_EPOCH),
        trashed: folder.trash_time.is_some(),
        kind: NodeKind::Folder,
    })
}

fn convert_node(node: SdkNode) -> Option<Node> {
    match node.node? {
        SdkNodeKind::Folder(folder) => folder_node(folder),
        SdkNodeKind::File(file) => {
            if file
                .media_type
                .as_deref()
                .is_some_and(|media_type| ONLINE_ONLY.contains(&media_type))
            {
                debug!(id = ?file.uid, "skipping a Proton document without downloadable contents");
                return None;
            }
            let revision = file.active_revision?;
            Some(Node {
                id: file.uid?,
                parent: file.parent_uid,
                name: convert_name(file.name),
                event_scope: file.tree_event_scope_id.unwrap_or_default(),
                created: file
                    .creation_time
                    .and_then(|value| value.try_into().ok())
                    .unwrap_or(UNIX_EPOCH),
                trashed: file.trash_time.is_some(),
                kind: NodeKind::File(Revision {
                    id: revision.uid?,
                    claimed_size: revision.claimed_size.and_then(|size| size.try_into().ok()),
                    storage_size: revision
                        .storage_size
                        .and_then(|size| size.try_into().ok())
                        .unwrap_or_default(),
                    modified: revision
                        .claimed_modification_time
                        .and_then(|time| DateTime::parse_from_rfc3339(&time).ok())
                        .map(SystemTime::from),
                }),
            })
        }
        _ => None,
    }
}

fn convert_event(event: SdkEvent) -> DriveEvent {
    let kind = match event.event {
        Some(Event::NodeUpdated(event)) => EventKind::Updated {
            id: event.node_uid.unwrap_or_default(),
            parent: event.parent_node_uid,
            trashed: event.is_trashed.unwrap_or_default(),
        },
        Some(Event::NodeDeleted(event)) => EventKind::Deleted {
            id: event.node_uid.unwrap_or_default(),
        },
        Some(Event::ContinuityLost(_)) => EventKind::ContinuityLost,
        Some(Event::ScopeAccessLost(_)) => EventKind::ScopeAccessLost,
        Some(Event::CursorAdvanced(_)) => EventKind::CursorAdvanced,
        _ => EventKind::Other,
    };
    DriveEvent {
        cursor: event.id.filter(|id| !id.is_empty()),
        kind,
    }
}

mod writing;

pub use writing::{Uploaded, media_type};

#[cfg(test)]
mod conversion_tests;

#[cfg(test)]
mod reading_tests;

#[cfg(test)]
mod writing_tests;

#[cfg(test)]
mod tests {
    use lets_expect::lets_expect;
    use tempfile::tempdir;

    use super::writing::{
        available_name_request, create_folder_request, move_node_request, trash_request,
        upload_file_request, upload_revision_request,
    };
    use super::{API_URL, Bridge, DriveClientFreeRequest, Error, Payload, create_request};

    const TEST_CACHE_KEY: [u8; 32] = [1; 32];

    /// Create a native client with a metadata cache, free it, and report
    /// whether its database was created.
    async fn opened_metadata_database() -> Result<bool, Error> {
        let directory = tempdir().unwrap();
        let database = directory.path().join("metadata");
        let bridge = Bridge::new();
        let request = create_request(
            API_URL,
            database.to_str(),
            &TEST_CACHE_KEY,
            Some("11111111-2222-4333-8444-555555555555"),
        );
        let handle: i64 = bridge.value(request).await?;
        let created = database.is_file();
        let free = Payload::DriveClientFree(DriveClientFreeRequest {
            client_handle: Some(handle),
        });
        bridge.empty(free).await?;
        Ok(created)
    }

    async fn rejected_client() -> Result<i64, Error> {
        let request = create_request("https://drive-api.proton.me", None, &TEST_CACHE_KEY, None);
        Bridge::new().value(request).await
    }

    /// Send a write request against an invalid client handle and verify the
    /// native library rejects it cleanly while the cancellation token is freed.
    async fn rejected_write_request(kind: &str) -> Result<(), Error> {
        let bridge = Bridge::new();
        let token = bridge.create_cancellation_token().await?;
        let handle = token.0;
        let payload = match kind {
            "upload_file" => upload_file_request(
                Some(0),
                "vol~parent",
                "file.txt",
                "text/plain",
                10,
                None,
                handle,
            ),
            "upload_revision" => {
                upload_revision_request(Some(0), "vol~file~rev", 10, None, handle)
            }
            "create_folder" => create_folder_request(Some(0), "vol~parent", "folder", handle),
            "move_node" => move_node_request(
                Some(0),
                "vol~node",
                "vol~parent",
                "old",
                "vol~parent",
                "new",
                handle,
            ),
            "trash" => trash_request(Some(0), "vol~node", handle),
            "available_name" => available_name_request(Some(0), "vol~parent", "file.txt", handle),
            _ => unreachable!(),
        };
        let result = bridge.empty(payload).await;
        let freed = bridge.free_cancellation_token(token).await;
        freed?;
        result
    }

    lets_expect! { #tokio_test
        expect(opened_metadata_database().await.unwrap()) as a_native_client {
            to open_its_metadata_database { be_true }
        }

        expect(rejected_client().await) as a_request_the_library_rejects {
            to match_pattern!(Err(Error::Library { .. }))
        }

        expect(rejected_write_request(kind).await) as a_write_request_with_an_invalid_client {
            when(kind = "upload_file") as uploading_a_new_file to match_pattern!(Err(Error::Library { .. }))
            when(kind = "upload_revision") as uploading_a_revision to match_pattern!(Err(Error::Library { .. }))
            when(kind = "create_folder") as creating_a_folder to match_pattern!(Err(Error::Library { .. }))
            when(kind = "move_node") as moving_a_node to match_pattern!(Err(Error::Library { .. }))
            when(kind = "trash") as trashing_a_node to match_pattern!(Err(Error::Library { .. }))
            when(kind = "available_name") as asking_for_an_available_name to match_pattern!(Err(Error::Library { .. }))
        }
    }
}
