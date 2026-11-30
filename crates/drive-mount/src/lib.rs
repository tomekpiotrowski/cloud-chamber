mod cache;
mod filesystem;
mod tree;

use std::io::Error as IoError;
use std::path::Path;

use async_trait::async_trait;
use drive_sdk::{DriveClient, DriveEvent, Error as DriveError, Node};
use fuser::Errno;
use thiserror::Error;
use tracing::warn;

pub use cache::{Cache, create_private_dir};
pub use filesystem::{Mount, mount};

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
}

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Drive(#[from] DriveError),
    #[error(transparent)]
    Io(#[from] IoError),
    #[error("the Drive entry has disappeared")]
    Missing,
    #[error("the Drive entry is a folder")]
    IsDirectory,
    #[error("the Drive entry is a file")]
    NotDirectory,
    #[error("the file contents did not match the listed size")]
    InvalidFileSize,
    #[error("access to My Files was lost")]
    ScopeAccessLost,
}

impl Error {
    fn errno(&self) -> Errno {
        match self {
            Self::Missing => Errno::ENOENT,
            Self::IsDirectory => Errno::EISDIR,
            Self::NotDirectory => Errno::ENOTDIR,
            error => {
                warn!(%error, "drive-mount filesystem operation failed");
                Errno::EIO
            }
        }
    }
}
