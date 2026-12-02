use std::collections::HashMap;
use std::fs::{
    DirBuilder, File, FileTimes, OpenOptions, Permissions, read_dir, remove_dir_all, remove_file,
    rename, set_permissions, symlink_metadata,
};
use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};

use drive_sdk::Revision;
use hex::encode;
use rustix::process::geteuid;
use sha2::{Digest, Sha256};
use tempfile::Builder;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::spawn_blocking;
use tracing::warn;

use crate::uploads::clone_or_copy;
use crate::{Drive, Error};

const STAGING_PREFIX: &str = ".download-";

/// Create a folder which only this user can open.
///
/// Downloaded files and Proton metadata are stored unencrypted or beside secrets.
pub fn create_private_dir(path: &Path) -> IoResult<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    let metadata = symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != geteuid().as_raw() {
        return Err(IoError::new(
            ErrorKind::PermissionDenied,
            "cache directory must belong to this user",
        ));
    }
    if metadata.permissions().mode() & 0o777 != 0o700 {
        set_permissions(path, Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Downloaded file revisions, kept up to a size limit.
///
/// Proton files can only be read after download and verification.
///
/// A revision never changes, so its ID names the local copy. The least recently
/// used copies are removed first, and open ones are kept.
pub struct Cache {
    directory: PathBuf,
    limit: u64,
    files: Mutex<Files>,
}

#[derive(Default)]
struct Files {
    open: HashMap<PathBuf, Weak<File>>,
    downloads: HashMap<PathBuf, Weak<AsyncMutex<()>>>,
}

impl Cache {
    pub fn new(directory: PathBuf, limit: u64) -> IoResult<Self> {
        create_private_dir(&directory)?;
        for entry in read_dir(&directory)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(STAGING_PREFIX)
                && entry.file_type()?.is_dir()
            {
                remove_dir_all(entry.path())?;
            }
        }
        Ok(Self {
            directory,
            limit,
            files: Mutex::default(),
        })
    }

    pub fn size(directory: &Path) -> IoResult<u64> {
        Ok(cache_entries(directory)?
            .into_iter()
            .map(|entry| entry.size)
            .sum())
    }

    pub async fn acquire(
        &self,
        drive: &dyn Drive,
        revision: &Revision,
    ) -> Result<Arc<File>, Error> {
        let key = encode(Sha256::digest(revision.id.as_bytes()));
        let path = self.directory.join(key);
        let download_lock = {
            let mut files = self.files.lock().unwrap();
            files.downloads.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = files.downloads.get(&path).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(AsyncMutex::new(()));
                files.downloads.insert(path.clone(), Arc::downgrade(&lock));
                lock
            }
        };
        let _downloading = download_lock.lock().await;

        {
            let mut files = self.files.lock().unwrap();
            if let Some(file) = files.open.get(&path).and_then(Weak::upgrade) {
                touch(&file);
                return Ok(file);
            }
            match File::open(&path) {
                // A crash or a damaged disk can leave a short file behind.
                // It is downloaded again.
                Ok(file) if has_size(&file, revision.claimed_size)? => {
                    return Ok(Self::pin(&mut files, path, file));
                }
                Ok(_) => remove_file(&path)?,
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }

        // The final name is visible only once the library has verified the
        // complete file. Concurrent opens wait on the same download.
        let staging = Builder::new()
            .prefix(STAGING_PREFIX)
            .tempdir_in(&self.directory)?;
        let temporary = staging.path().join("download");
        drive.download(&revision.id, &temporary).await?;
        let file = File::open(&temporary)?;
        if !has_size(&file, revision.claimed_size)? {
            return Err(Error::InvalidFileSize);
        }
        file.set_permissions(Permissions::from_mode(0o600))?;
        // The contents must reach the disk before the final name does.
        let file = spawn_blocking(move || file.sync_all().map(|()| file))
            .await
            .map_err(IoError::other)??;
        let mut files = self.files.lock().unwrap();
        rename(temporary, &path)?;
        let file = Self::pin(&mut files, path, file);
        Ok(file)
    }

    fn pin(files: &mut Files, path: PathBuf, file: File) -> Arc<File> {
        touch(&file);
        let file = Arc::new(file);
        files.open.insert(path, Arc::downgrade(&file));
        file
    }

    /// Store an uploaded file's contents in the cache under its new revision ID.
    ///
    /// Reuses the uploaded bytes immediately so opening the file again needs no
    /// download, using a reflink where the disk supports it.
    pub fn store_from(&self, revision: &str, source: &File) -> IoResult<()> {
        let key = encode(Sha256::digest(revision.as_bytes()));
        let destination = self.directory.join(key);
        let staging = Builder::new()
            .prefix(STAGING_PREFIX)
            .tempdir_in(&self.directory)?;
        let temporary = staging.path().join("upload");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        clone_or_copy(source, &file)?;
        file.sync_all()?;
        touch(&file);
        let _files = self.files.lock().unwrap();
        rename(&temporary, &destination)?;
        Ok(())
    }

    pub fn evict(&self) -> IoResult<()> {
        let mut files = self.files.lock().unwrap();
        files.open.retain(|_, file| file.strong_count() > 0);
        let mut entries = cache_entries(&self.directory)?;
        let mut size: u64 = entries.iter().map(|entry| entry.size).sum();
        entries.sort_by_key(|entry| entry.accessed);
        for entry in entries {
            if size <= self.limit {
                break;
            }
            if files
                .open
                .get(&entry.path)
                .and_then(Weak::upgrade)
                .is_none()
            {
                match remove_file(entry.path) {
                    Ok(()) => size -= entry.size,
                    Err(error) if error.kind() == ErrorKind::NotFound => size -= entry.size,
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }
}

/// Whether a file is as long as the revision says, when it says.
fn has_size(file: &File, expected: Option<u64>) -> IoResult<bool> {
    Ok(match expected {
        Some(expected) => file.metadata()?.len() == expected,
        None => true,
    })
}

fn touch(file: &File) {
    if let Err(error) = file.set_times(FileTimes::new().set_modified(SystemTime::now())) {
        warn!(%error, "could not update when a cached file was last used");
    }
}

struct CachedEntry {
    path: PathBuf,
    size: u64,
    accessed: SystemTime,
}

fn cache_entries(directory: &Path) -> IoResult<Vec<CachedEntry>> {
    let entries = match read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut files = Vec::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let metadata = entry.metadata()?;
            files.push(CachedEntry {
                path: entry.path(),
                size: metadata.len(),
                accessed: metadata.modified().unwrap_or(UNIX_EPOCH),
            });
        }
    }
    Ok(files)
}
