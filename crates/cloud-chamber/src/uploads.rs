use std::collections::HashSet;
use std::fs::{File, OpenOptions, read_dir, read_to_string, remove_dir_all, remove_file, rename};
use std::io::{Error as IoError, ErrorKind, Result as IoResult, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Local};
use getrandom::fill;
use hex::encode;
use libc::{Ioctl, ioctl};
use serde::{Deserialize, Serialize};
use serde_json::{from_str, to_vec};
use tracing::warn;

use crate::create_private_dir;

/// Linux `FICLONE` ioctl number (`_IOW(0x94, 9, int)`).
const FICLONE: Ioctl = 0x4004_9409;
const MAX_NAME_BYTES: usize = 255;
const COPY_CHUNK: usize = 64 * 1024;
const TEMP_PREFIX: &str = ".tmp-";

/// A file modification timestamp stored inside a queue record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timestamp {
    pub secs: i64,
    pub nanos: u32,
}

impl Timestamp {
    pub fn from_system_time(time: SystemTime) -> Self {
        match time.duration_since(UNIX_EPOCH) {
            Ok(duration) => Self {
                secs: duration.as_secs() as i64,
                nanos: duration.subsec_nanos(),
            },
            Err(error) => {
                let duration = error.duration();
                let secs = duration.as_secs() as i64;
                let nanos = duration.subsec_nanos();
                if nanos == 0 {
                    Self {
                        secs: -secs,
                        nanos: 0,
                    }
                } else {
                    Self {
                        secs: -secs - 1,
                        nanos: 1_000_000_000 - nanos,
                    }
                }
            }
        }
    }

    pub fn to_system_time(self) -> SystemTime {
        if self.secs >= 0 {
            UNIX_EPOCH + Duration::new(self.secs as u64, self.nanos)
        } else {
            let before = Duration::new(self.secs.unsigned_abs(), 0);
            let after = Duration::from_nanos(u64::from(self.nanos));
            UNIX_EPOCH
                .checked_sub(before)
                .and_then(|base| base.checked_add(after))
                .unwrap_or(UNIX_EPOCH)
        }
    }
}

/// Where a queued local file should be uploaded on Proton Drive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Target {
    New {
        parent: String,
        name: String,
    },
    Revision {
        node: String,
        base_revision: String,
        name: String,
        parent: String,
    },
    Move {
        node: String,
        base_revision: String,
        current_parent: String,
        current_name: String,
        target_parent: String,
        target_name: String,
        upload_contents: bool,
    },
}

impl Target {
    pub fn parent(&self) -> &str {
        match self {
            Self::New { parent, .. } | Self::Revision { parent, .. } => parent,
            Self::Move { target_parent, .. } => target_parent,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::New { name, .. } | Self::Revision { name, .. } => name,
            Self::Move { target_name, .. } => target_name,
        }
    }
}

/// Persistent metadata for a single pending upload.
///
/// Stored beside `<id>.data` so pending edits survive restarts and crashes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    pub target: Target,
    pub modified: Option<Timestamp>,
    pub attempts: u32,
    pub last_error: Option<String>,
}

impl Record {
    pub fn modified_time(&self) -> Option<SystemTime> {
        self.modified.map(Timestamp::to_system_time)
    }

    pub fn set_modified(&mut self, time: SystemTime) {
        self.modified = Some(Timestamp::from_system_time(time));
    }
}

/// Overview of pending and failing uploads on disk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub pending: usize,
    pub failing: usize,
    pub last_error: Option<String>,
}

/// Persistent storage for files waiting to be uploaded to Proton Drive.
///
/// Files live outside the download cache so they are never evicted or deleted
/// on sign-out without explicit confirmation.
///
/// Each queued file is stored as `<id>.data` and `<id>.json`. Records are
/// written to a temporary file, synced to disk, and atomically renamed.
pub struct Queue {
    directory: PathBuf,
    temp_sequence: AtomicU64,
}

impl Queue {
    /// Open the upload queue directory and recover any records left on disk.
    ///
    /// Data files without a record come from a crash before commit and are
    /// removed. Records without a data file cannot be uploaded and are dropped
    /// with a warning.
    pub fn open(directory: PathBuf) -> IoResult<(Self, Vec<Record>)> {
        create_private_dir(&directory)?;
        let mut data_ids = HashSet::new();
        let mut json_ids = HashSet::new();
        for entry in read_dir(&directory)? {
            let entry = entry?;
            let file_name = entry.file_name();
            let name = file_name.to_string_lossy();
            if name.starts_with(TEMP_PREFIX) {
                let _ = remove_file(entry.path());
                continue;
            }
            if let Some(id) = name.strip_suffix(".data") {
                data_ids.insert(id.to_owned());
            } else if let Some(id) = name.strip_suffix(".json") {
                json_ids.insert(id.to_owned());
            }
        }

        let queue = Self {
            directory,
            temp_sequence: AtomicU64::new(1),
        };

        for id in data_ids.difference(&json_ids) {
            let _ = remove_file(queue.data_path(id));
        }

        let mut records = Vec::new();
        for id in &json_ids {
            let record_path = queue.record_path(id);
            if !data_ids.contains(id) {
                warn!(
                    id,
                    "dropping an upload queue record whose data file is missing"
                );
                let _ = remove_file(&record_path);
                continue;
            }
            match read_to_string(&record_path).and_then(|text| {
                from_str::<Record>(&text)
                    .map_err(|error| IoError::new(ErrorKind::InvalidData, error))
            }) {
                Ok(record) => records.push(record),
                Err(error) => {
                    warn!(id, %error, "dropping an unreadable upload queue record");
                    let _ = remove_file(&record_path);
                    let _ = remove_file(queue.data_path(id));
                }
            }
        }
        records.sort_by(|left, right| left.id.cmp(&right.id));
        Ok((queue, records))
    }

    pub fn new_id(&self) -> IoResult<String> {
        let mut bytes = [0_u8; 16];
        fill(&mut bytes).map_err(|error| IoError::other(error.to_string()))?;
        Ok(encode(bytes))
    }

    pub fn data_path(&self, id: &str) -> PathBuf {
        self.directory.join(format!("{id}.data"))
    }

    pub fn record_path(&self, id: &str) -> PathBuf {
        self.directory.join(format!("{id}.json"))
    }

    pub fn create_data_file(&self, id: &str) -> IoResult<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.data_path(id))
    }

    pub fn open_data_file(&self, id: &str) -> IoResult<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.data_path(id))
    }

    /// Persist a queue record atomically via write, sync, and rename.
    pub fn save_record(&self, record: &Record) -> IoResult<()> {
        let sequence = self.temp_sequence.fetch_add(1, Relaxed);
        let temp_path = self
            .directory
            .join(format!("{TEMP_PREFIX}{}-{sequence}.json", record.id));
        let bytes = to_vec(record).map_err(IoError::other)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        rename(&temp_path, self.record_path(&record.id))?;
        Ok(())
    }

    /// Remove both the record and data file for a queue entry.
    pub fn remove(&self, id: &str) -> IoResult<()> {
        remove_if_present(&self.record_path(id))?;
        remove_if_present(&self.data_path(id))?;
        Ok(())
    }

    /// Remove only the record after its data file has been moved into the cache.
    pub fn remove_record(&self, id: &str) -> IoResult<()> {
        remove_if_present(&self.record_path(id))
    }
}

fn remove_if_present(path: &Path) -> IoResult<()> {
    match remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Inspect the upload queue on disk without modifying it.
pub fn pending_summary(directory: &Path) -> IoResult<Summary> {
    let entries = match read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Summary::default()),
        Err(error) => return Err(error),
    };
    let mut summary = Summary::default();
    let mut worst_attempts = 0;
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if name.starts_with(TEMP_PREFIX) {
            continue;
        }
        let Some(id) = name.strip_suffix(".json") else {
            continue;
        };
        if !directory.join(format!("{id}.data")).is_file() {
            continue;
        }
        let Ok(text) = read_to_string(entry.path()) else {
            continue;
        };
        let Ok(record) = from_str::<Record>(&text) else {
            continue;
        };
        summary.pending += 1;
        if record.attempts > 0 {
            summary.failing += 1;
            if record.attempts >= worst_attempts
                && let Some(error) = record.last_error
            {
                worst_attempts = record.attempts;
                summary.last_error = Some(error);
            }
        }
    }
    Ok(summary)
}

/// Delete all pending uploads on disk.
///
/// Only called when the user explicitly overrides the logout guard.
pub fn discard_pending(directory: &Path) -> IoResult<()> {
    match remove_dir_all(directory) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Copy `source` into `destination`, using a copy-on-write reflink where supported.
///
/// Editing an existing cached file needs an independent writable copy without
/// modifying the read-only cached revision.
///
/// Falls back to a positional read loop so the shared `source` file descriptor's
/// offset is never mutated.
pub fn clone_or_copy(source: &File, destination: &File) -> IoResult<()> {
    // SAFETY: Both descriptors are valid open regular files owned by the caller.
    let cloned = unsafe { ioctl(destination.as_raw_fd(), FICLONE, source.as_raw_fd()) };
    if cloned == 0 {
        return Ok(());
    }
    let mut buffer = vec![0_u8; COPY_CHUNK];
    let mut offset = 0_u64;
    loop {
        let count = match source.read_at(&mut buffer, offset) {
            Ok(0) => return Ok(()),
            Ok(count) => count,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        let mut written = 0;
        while written < count {
            match destination.write_at(&buffer[written..count], offset + written as u64) {
                Ok(0) => return Err(IoError::new(ErrorKind::WriteZero, "short copy")),
                Ok(n) => written += n,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        offset += count as u64;
    }
}

/// How long to wait before retrying a failed upload.
///
/// Waits start at `base` on the first failure, double on each subsequent
/// failure, and cap at `max`.
pub fn retry_delay(base: Duration, max: Duration, attempts: u32) -> Duration {
    if attempts == 0 {
        return Duration::ZERO;
    }
    let shift = (attempts - 1).min(30);
    let factor = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
    base.saturating_mul(factor).min(max)
}

/// Build a conflict copy name with a local timestamp, keeping it within 255 bytes.
///
/// Preserves the file extension when one exists, treats leading-dot names
/// without another dot as extensionless, and truncates cleanly on UTF-8
/// character boundaries when the original name is near the filesystem limit.
pub fn conflict_name(original: &str, when: DateTime<Local>) -> String {
    let suffix = format!(" (conflict {})", when.format("%Y-%m-%d %H.%M"));
    let (stem, extension) = split_extension(original);
    if suffix.len() + extension.len() < MAX_NAME_BYTES {
        let max_stem = MAX_NAME_BYTES - suffix.len() - extension.len();
        let trimmed = truncate_utf8(stem, max_stem);
        format!("{trimmed}{suffix}{extension}")
    } else {
        let max_stem = MAX_NAME_BYTES.saturating_sub(suffix.len());
        let trimmed = truncate_utf8(original, max_stem);
        format!("{trimmed}{suffix}")
    }
}

fn split_extension(name: &str) -> (&str, &str) {
    let Some(dot) = name.rfind('.') else {
        return (name, "");
    };
    if dot == 0 || dot + 1 == name.len() {
        return (name, "");
    }
    (&name[..dot], &name[dot..])
}

fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// Format the desktop notification title and body for a repeatedly failing upload.
pub fn notification_text(name: &str, error: &str) -> (String, String) {
    (
        format!("Cloud Chamber cannot upload {name}"),
        error.to_owned(),
    )
}

/// Show a desktop notification using `notify-send`, logging a warning if unavailable.
pub fn notify_upload_failure(name: &str, error: &str) {
    let (summary, body) = notification_text(name, error);
    match Command::new("notify-send")
        .arg(&summary)
        .arg(&body)
        .status()
    {
        Ok(status) if status.success() => {}
        Ok(status) => warn!(%status, name, "notify-send exited with an error"),
        Err(error) => warn!(%error, name, "could not run notify-send for upload failure"),
    }
}

#[cfg(test)]
mod tests;
