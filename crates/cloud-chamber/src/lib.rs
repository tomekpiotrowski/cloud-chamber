mod cache;
mod filesystem;
mod tree;
pub mod uploads;

use std::io::Error as IoError;
use std::path::Path;
use std::time::SystemTime;

use async_trait::async_trait;
use drive_sdk::{DriveClient, DriveEvent, Error as DriveError, Node, Uploaded};
use fuser::Errno;
use thiserror::Error;
use tracing::warn;

pub use cache::{Cache, create_private_dir};
pub use filesystem::{Mount, MountOptions, mount};
pub use uploads::{Summary as UploadSummary, discard_pending, pending_summary};

/// What the mount needs from Proton Drive.
///
/// Tests mount a stand-in, so they need no account or network.
#[async_trait]
pub trait Drive: Send + Sync + 'static {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, DriveError>;
    async fn node(&self, id: &str) -> Result<Option<Node>, DriveError>;
    async fn events(
        &self,
        scope: &str,
        cursor: Option<&str>,
    ) -> Result<Vec<DriveEvent>, DriveError>;
    async fn download(&self, revision: &str, path: &Path) -> Result<(), DriveError>;
    async fn upload_file(
        &self,
        parent: &str,
        name: &str,
        media_type: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, DriveError>;
    async fn upload_revision(
        &self,
        current_revision: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, DriveError>;
    async fn create_folder(&self, parent: &str, name: &str) -> Result<Node, DriveError>;
    async fn move_node(
        &self,
        node: &str,
        current_parent: &str,
        current_name: &str,
        target_parent: &str,
        target_name: &str,
    ) -> Result<(), DriveError>;
    async fn trash(&self, node: &str) -> Result<(), DriveError>;
    async fn available_name(&self, parent: &str, name: &str) -> Result<String, DriveError>;
}

#[async_trait]
impl Drive for DriveClient {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, DriveError> {
        self.folder_children(folder).await
    }

    async fn node(&self, id: &str) -> Result<Option<Node>, DriveError> {
        self.node(id).await
    }

    async fn events(
        &self,
        scope: &str,
        cursor: Option<&str>,
    ) -> Result<Vec<DriveEvent>, DriveError> {
        self.events(scope, cursor).await
    }

    async fn download(&self, revision: &str, path: &Path) -> Result<(), DriveError> {
        self.download_to_file(revision, path).await
    }

    async fn upload_file(
        &self,
        parent: &str,
        name: &str,
        media_type: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, DriveError> {
        self.upload_file(parent, name, media_type, size, modified, path)
            .await
    }

    async fn upload_revision(
        &self,
        current_revision: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, DriveError> {
        self.upload_revision(current_revision, size, modified, path)
            .await
    }

    async fn create_folder(&self, parent: &str, name: &str) -> Result<Node, DriveError> {
        self.create_folder(parent, name).await
    }

    async fn move_node(
        &self,
        node: &str,
        current_parent: &str,
        current_name: &str,
        target_parent: &str,
        target_name: &str,
    ) -> Result<(), DriveError> {
        self.move_node(
            node,
            current_parent,
            current_name,
            target_parent,
            target_name,
        )
        .await
    }

    async fn trash(&self, node: &str) -> Result<(), DriveError> {
        self.trash(node).await
    }

    async fn available_name(&self, parent: &str, name: &str) -> Result<String, DriveError> {
        self.available_name(parent, name).await
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Drive(#[from] DriveError),
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("the Drive entry has disappeared")]
    Missing,
    #[error("an entry with that name already exists")]
    Exists,
    #[error("the Drive entry is a folder")]
    IsDirectory,
    #[error("the Drive entry is a file")]
    NotDirectory,
    #[error("the folder is not empty")]
    NotEmpty,
    #[error("invalid argument")]
    InvalidArgument,
    #[error("operation is not supported")]
    NotSupported,
    #[error("the file contents did not match the listed size")]
    InvalidFileSize,
    #[error("access to My Files was lost")]
    ScopeAccessLost,
}

impl Error {
    pub(crate) fn errno(&self) -> Errno {
        match self {
            Self::Missing | Self::Drive(DriveError::ParentMissing | DriveError::NodeMissing) => {
                Errno::ENOENT
            }
            Self::Exists | Self::Drive(DriveError::NameExists) => Errno::EEXIST,
            Self::IsDirectory => Errno::EISDIR,
            Self::NotDirectory => Errno::ENOTDIR,
            Self::NotEmpty => Errno::ENOTEMPTY,
            Self::InvalidArgument | Self::Drive(DriveError::InvalidName(_)) => Errno::EINVAL,
            Self::NotSupported => Errno::ENOTSUP,
            Self::Drive(DriveError::Network(message)) => {
                warn!(%message, "could not reach Proton Drive");
                Errno::EIO
            }
            error => {
                warn!(%error, "cloud-chamber filesystem operation failed");
                Errno::EIO
            }
        }
    }
}
