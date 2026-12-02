mod worker;

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Error as IoError, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, Weak};
use std::thread::Builder as ThreadBuilder;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::Local;
use drive_sdk::{DriveEvent, EventKind, Node, NodeKind, Revision};
use fuser::{
    BsdFileFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags,
    Generation, INodeNo, InitFlags, KernelConfig, LockOwner, MountOption, Notifier, OpenAccMode,
    OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty,
    ReplyEntry, ReplyOpen, ReplyWrite, ReplyXattr, Request, Session, SessionUnmounter, TimeOrNow,
    WriteFlags,
};
use libc::{O_APPEND, O_EXCL, O_TRUNC};
use rustix::process::{getegid, geteuid};
use tokio::runtime::Handle;
use tokio::select;
use tokio::sync::oneshot::{Receiver, channel};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::{JoinHandle, spawn, spawn_blocking};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::tree::{Changes, LocalAttrs, Tree, folder, is_local_id, local_id};
use crate::uploads::{Queue, Record, Target, Timestamp, clone_or_copy, conflict_name};
use crate::{Cache, Drive, Error};
use worker::run_uploads;

const TTL: Duration = Duration::from_secs(30);
const EVICTION_INTERVAL: Duration = Duration::from_secs(30);
const UNMOUNT_GRACE: Duration = Duration::from_secs(2);
/// Each failed poll doubles the wait, up to this many times.
const MAX_POLL_DOUBLINGS: u32 = 4;

type Directory = Vec<(INodeNo, FileType, String)>;

/// Timing and concurrency settings for a mounted Proton Drive folder.
#[derive(Clone, Debug)]
pub struct MountOptions {
    pub event_interval: Duration,
    pub upload_debounce: Duration,
    pub retry_base: Duration,
    pub retry_max: Duration,
    pub max_concurrent_uploads: usize,
    pub notify_after: u32,
}

impl Default for MountOptions {
    fn default() -> Self {
        Self {
            event_interval: Duration::from_secs(30),
            upload_debounce: Duration::from_secs(3),
            retry_base: Duration::from_secs(5),
            retry_max: Duration::from_secs(600),
            max_concurrent_uploads: 2,
            notify_after: 5,
        }
    }
}

pub(super) struct ActiveUpload {
    pub id: u64,
    pub cancel: CancellationToken,
}

pub(super) struct PendingEntry {
    pub record: Record,
    pub file: Arc<File>,
    pub writers: usize,
    pub version: u64,
    pub content_version: u64,
    pub ready_at: Option<Instant>,
    pub uploading: Option<ActiveUpload>,
    pub notified: bool,
}

pub(super) struct State {
    pub drive: Arc<dyn Drive>,
    pub cache: Arc<Cache>,
    pub queue: Arc<Queue>,
    pub options: MountOptions,
    pub root_id: String,
    pub root_scope: String,
    /// Lock ordering: always acquire `tree`, then `pending`, then `files`.
    pub tree: Mutex<Tree>,
    pub pending: Mutex<HashMap<String, PendingEntry>>,
    loading: Mutex<HashMap<INodeNo, Weak<AsyncMutex<()>>>>,
    copying: Mutex<HashMap<INodeNo, Weak<AsyncMutex<()>>>>,
    files: Mutex<HashMap<FileHandle, OpenFile>>,
    dirs: Mutex<HashMap<FileHandle, Arc<Directory>>>,
    /// Real sizes of downloaded revisions which were listed without one.
    sizes: Mutex<HashMap<String, u64>>,
    /// Direct parent folders recently confirmed active (not trashed) on Proton Drive.
    pub alive_parents: Mutex<HashMap<String, Instant>>,
    pub worker_notify: Notify,
    pub next_job_id: AtomicU64,
    next_handle: AtomicU64,
    uid: u32,
    gid: u32,
}

#[derive(Clone)]
struct OpenFile {
    inode: INodeNo,
    file: Arc<File>,
    attr: FileAttr,
    writable: bool,
    append: bool,
    local: bool,
}

struct DriveFs {
    runtime: Handle,
    state: Arc<State>,
}

/// A mounted folder and its background work.
///
/// Dropping it unmounts the folder and cancels uploads in progress.
pub struct Mount {
    session: Receiver<Result<(), IoError>>,
    unmounter: SessionUnmounter,
    events: JoinHandle<Result<(), Error>>,
    eviction: JoinHandle<()>,
    uploads: JoinHandle<()>,
    shutdown: CancellationToken,
}

impl Mount {
    pub async fn wait(&mut self) -> Result<(), Error> {
        select! {
            result = &mut self.session => {
                result.map_err(IoError::other)??;
                Ok(())
            }
            result = &mut self.events => result.map_err(IoError::other)?,
        }
    }

    /// Unmount the folder and end the background work.
    ///
    /// A program may still hold a file open, and stopping must not wait for it.
    ///
    /// The folder is detached at once and uploads in progress are cancelled so
    /// they can resume from the beginning on the next start.
    pub async fn stop(mut self) -> Result<(), Error> {
        self.shutdown.cancel();
        self.events.abort();
        self.eviction.abort();
        self.unmounter.unmount()?;
        match timeout(UNMOUNT_GRACE, &mut self.uploads).await {
            Ok(_) => {}
            Err(_) => {
                warn!("uploads in progress did not stop in time");
                self.uploads.abort();
            }
        }
        match timeout(UNMOUNT_GRACE, &mut self.session).await {
            Ok(result) => result.map_err(IoError::other)??,
            Err(_) => warn!("files from the mount are still open"),
        }
        Ok(())
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.uploads.abort();
        self.events.abort();
        self.eviction.abort();
        if let Err(error) = self.unmounter.unmount() {
            warn!(%error, "could not unmount cloud-chamber");
        }
    }
}

/// Mount My Files with read and write support and keep it current through Drive events.
///
/// Local writes appear immediately in the mount and are uploaded in the
/// background from a persistent queue stored on disk.
///
/// The upload queue is loaded and the change-feed position is taken before the
/// folder is served, so pending files are visible immediately on restart and no
/// listing can be older than the event cursor.
pub async fn mount(
    mount_point: &Path,
    drive: Arc<dyn Drive>,
    root: Node,
    cache: Arc<Cache>,
    uploads_dir: PathBuf,
    options: MountOptions,
) -> Result<Mount, Error> {
    let (queue, recovered) = spawn_blocking(move || Queue::open(uploads_dir))
        .await
        .map_err(IoError::other)??;
    let scope = root.event_scope.clone();
    let cursor = drive
        .events(&scope, None)
        .await?
        .into_iter()
        .rev()
        .find_map(|event| event.cursor);
    let state = Arc::new(State::new(
        drive,
        root,
        cache.clone(),
        Arc::new(queue),
        recovered,
        options.clone(),
    )?);
    let filesystem = DriveFs {
        runtime: Handle::current(),
        state: state.clone(),
    };
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::FSName("cloud-chamber".into()),
        MountOption::Subtype("cloud-chamber".into()),
    ];
    let mut session = Session::new(filesystem, mount_point, &config)?;
    let notifier = session.notifier();
    let unmounter = session.unmount_callable();
    // A plain thread, so that a file left open cannot delay the runtime's exit.
    let (finished, session_result) = channel();
    ThreadBuilder::new()
        .name("cloud-chamber-fuse".into())
        .spawn(move || {
            let _ = finished.send(session.run());
        })?;
    let shutdown = CancellationToken::new();
    let events = spawn(poll_events(
        state.clone(),
        notifier.clone(),
        scope,
        cursor,
        options.event_interval,
    ));
    let uploads = spawn(run_uploads(state, notifier, shutdown.clone()));
    let eviction = spawn(async move {
        let mut timer = interval(EVICTION_INTERVAL);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            timer.tick().await;
            let cache = cache.clone();
            match spawn_blocking(move || cache.evict()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warn!(%error, "could not shrink the download cache"),
                Err(error) => warn!(%error, "cache cleanup did not finish"),
            }
        }
    });

    Ok(Mount {
        session: session_result,
        unmounter,
        events,
        eviction,
        uploads,
        shutdown,
    })
}

impl State {
    fn new(
        drive: Arc<dyn Drive>,
        root: Node,
        cache: Arc<Cache>,
        queue: Arc<Queue>,
        recovered: Vec<Record>,
        options: MountOptions,
    ) -> Result<Self, IoError> {
        let root_id = root.id.clone();
        let root_scope = root.event_scope.clone();
        let mut tree = Tree::new(root);
        let mut pending = HashMap::new();

        for record in recovered {
            let file = Arc::new(queue.open_data_file(&record.id)?);
            let metadata = file.metadata()?;
            let size = metadata.len();
            let modified = record
                .modified_time()
                .or_else(|| metadata.modified().ok())
                .unwrap_or(UNIX_EPOCH);
            let node_key = match &record.target {
                Target::New { parent, name } => {
                    tree.insert_local(&record.id, parent, name, size, modified);
                    local_id(&record.id)
                }
                Target::Revision { node, .. } => {
                    tree.set_pending_attrs(node, size, modified);
                    node.clone()
                }
                Target::Move {
                    node,
                    base_revision,
                    target_parent,
                    target_name,
                    upload_contents,
                    ..
                } => {
                    tree.insert_pending_move(
                        node,
                        base_revision,
                        target_parent,
                        target_name,
                        LocalAttrs { size, modified },
                    );
                    if *upload_contents {
                        tree.set_pending_attrs(node, size, modified);
                    }
                    node.clone()
                }
            };
            let notified = record.attempts >= options.notify_after;
            pending.insert(
                node_key,
                PendingEntry {
                    record,
                    file,
                    writers: 0,
                    version: 1,
                    content_version: 1,
                    ready_at: Some(Instant::now()),
                    uploading: None,
                    notified,
                },
            );
        }

        Ok(Self {
            drive,
            cache,
            queue,
            options,
            root_id,
            root_scope,
            tree: Mutex::new(tree),
            pending: Mutex::new(pending),
            loading: Mutex::default(),
            copying: Mutex::default(),
            files: Mutex::default(),
            dirs: Mutex::default(),
            sizes: Mutex::default(),
            alive_parents: Mutex::default(),
            worker_notify: Notify::new(),
            next_job_id: AtomicU64::new(1),
            next_handle: AtomicU64::new(1),
            uid: geteuid().as_raw(),
            gid: getegid().as_raw(),
        })
    }

    fn inode_copy_lock(&self, inode: INodeNo) -> Arc<AsyncMutex<()>> {
        let mut copying = self.copying.lock().unwrap();
        copying.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = copying.get(&inode).and_then(Weak::upgrade) {
            lock
        } else {
            let lock = Arc::new(AsyncMutex::new(()));
            copying.insert(inode, Arc::downgrade(&lock));
            lock
        }
    }

    async fn ensure_listing(&self, inode: INodeNo) -> Result<(), Error> {
        let loading = {
            let mut loading = self.loading.lock().unwrap();
            loading.retain(|_, lock| lock.strong_count() > 0);
            if let Some(lock) = loading.get(&inode).and_then(Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(AsyncMutex::new(()));
                loading.insert(inode, Arc::downgrade(&lock));
                lock
            }
        };
        let _loading = loading.lock().await;
        loop {
            let (id, generation) = {
                let tree = self.tree.lock().unwrap();
                if tree.listings.contains_key(&inode) {
                    return Ok(());
                }
                let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
                if !folder(node) {
                    return Err(Error::NotDirectory);
                }
                (node.id.clone(), tree.generation)
            };
            let children = self.drive.folder_children(&id).await?;
            let mut tree = self.tree.lock().unwrap();
            if tree.generation == generation {
                tree.replace_listing(inode, children);
                return Ok(());
            }
        }
    }

    fn known_size(&self, revision: &Revision) -> Option<u64> {
        revision
            .claimed_size
            .or_else(|| self.sizes.lock().unwrap().get(&revision.id).copied())
    }

    /// How long the kernel may reuse a node's attributes.
    ///
    /// A file with pending local edits or listed without a size can change its
    /// reported size at any moment, so the kernel must keep asking.
    fn ttl(&self, tree: &Tree, node: &Node) -> Duration {
        if tree.pending_attrs(&node.id).is_some() {
            return Duration::ZERO;
        }
        match &node.kind {
            NodeKind::File(revision) if self.known_size(revision).is_none() => Duration::ZERO,
            _ => TTL,
        }
    }

    fn attr(&self, tree: &Tree, inode: INodeNo, node: &Node) -> FileAttr {
        let (kind, size, modified, perm, links) = match &node.kind {
            NodeKind::Folder => (FileType::Directory, 0, node.created, 0o755, 2),
            NodeKind::File(revision) => {
                if let Some(local) = tree.pending_attrs(&node.id) {
                    (FileType::RegularFile, local.size, local.modified, 0o644, 1)
                } else {
                    (
                        FileType::RegularFile,
                        self.known_size(revision).unwrap_or(revision.storage_size),
                        revision.modified.unwrap_or(node.created),
                        0o644,
                        1,
                    )
                }
            }
        };
        FileAttr {
            ino: inode,
            size,
            blocks: size.div_ceil(512),
            atime: modified,
            mtime: modified,
            ctime: modified,
            crtime: node.created,
            kind,
            perm,
            nlink: links,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    /// Ensure a writable local copy exists in the upload queue for `inode`.
    ///
    /// When `truncate` is true and no local copy exists yet, an empty local
    /// file is created without downloading the remote revision.
    async fn ensure_local_copy(
        &self,
        inode: INodeNo,
        truncate: bool,
        add_writer: bool,
    ) -> Result<(Arc<File>, FileAttr), Error> {
        let lock = self.inode_copy_lock(inode);
        let _guard = lock.lock().await;

        let existing_truncate = {
            let tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
            if folder(&node) {
                return Err(Error::IsDirectory);
            }
            if let Some(entry) = pending.get_mut(&node.id) {
                if let Some(active) = entry.uploading.take() {
                    active.cancel.cancel();
                }
                if !truncate {
                    if add_writer {
                        entry.writers += 1;
                        entry.ready_at = None;
                    }
                    let file = entry.file.clone();
                    let attr = self.attr(&tree, inode, &node);
                    return Ok((file, attr));
                }
                // Hold a writer count across the blocking truncate so the
                // background worker cannot upload the file mid-truncate.
                entry.writers += 1;
                entry.ready_at = None;
                Some((node.id.clone(), entry.file.clone()))
            } else {
                None
            }
        };

        if let Some((node_id, file)) = existing_truncate {
            let file_for_truncate = file.clone();
            let truncated = spawn_blocking(move || file_for_truncate.set_len(0))
                .await
                .map_err(IoError::other)
                .and_then(|result| result);
            if let Err(error) = truncated {
                let mut pending = self.pending.lock().unwrap();
                if let Some(entry) = pending.get_mut(&node_id) {
                    entry.writers = entry.writers.saturating_sub(1);
                    if entry.writers == 0 {
                        entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                    }
                }
                return Err(error.into());
            }

            let now = SystemTime::now();
            let (attr, record_to_save, notify) = {
                let mut tree = self.tree.lock().unwrap();
                let mut pending = self.pending.lock().unwrap();
                let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
                let mut record_to_save = None;
                let mut notify = false;
                if let Some(entry) = pending.get_mut(&node.id) {
                    entry.record.set_modified(now);
                    entry.record.attempts = 0;
                    entry.record.last_error = None;
                    entry.notified = false;
                    entry.version += 1;
                    entry.content_version += 1;
                    if let Target::Move {
                        upload_contents, ..
                    } = &mut entry.record.target
                    {
                        *upload_contents = true;
                    }
                    if !add_writer {
                        entry.writers = entry.writers.saturating_sub(1);
                        if entry.writers == 0 {
                            entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                            notify = true;
                        }
                    }
                    tree.set_pending_attrs(&node.id, 0, now);
                    record_to_save = Some(entry.record.clone());
                }
                (self.attr(&tree, inode, &node), record_to_save, notify)
            };
            if let Some(record) = record_to_save {
                let queue = self.queue.clone();
                spawn_blocking(move || queue.save_record(&record))
                    .await
                    .map_err(IoError::other)??;
            }
            if notify {
                self.worker_notify.notify_one();
            }
            return Ok((file, attr));
        }

        let node = {
            let tree = self.tree.lock().unwrap();
            let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
            if folder(&node) {
                return Err(Error::IsDirectory);
            }
            node
        };

        let NodeKind::File(revision) = &node.kind else {
            return Err(Error::IsDirectory);
        };
        let parent = node.parent.clone().ok_or(Error::Missing)?;
        let name = node.name.clone().ok_or(Error::Missing)?;
        let cached = if truncate {
            None
        } else {
            Some(self.cache.acquire(self.drive.as_ref(), revision).await?)
        };

        let queue = self.queue.clone();
        let node_id = node.id.clone();
        let base_revision = revision.id.clone();
        let initial_mtime = if truncate {
            SystemTime::now()
        } else {
            revision.modified.unwrap_or(node.created)
        };
        let (record, file, size) = spawn_blocking(move || -> Result<_, IoError> {
            let id = queue.new_id()?;
            let data_file = queue.create_data_file(&id)?;
            if let Some(source) = cached {
                clone_or_copy(&source, &data_file)?;
            }
            let size = data_file.metadata()?.len();
            let record = Record {
                id,
                target: Target::Revision {
                    node: node_id,
                    base_revision,
                    name,
                    parent,
                },
                modified: Some(Timestamp::from_system_time(initial_mtime)),
                attempts: 0,
                last_error: None,
            };
            queue.save_record(&record)?;
            Ok((record, Arc::new(data_file), size))
        })
        .await
        .map_err(IoError::other)??;

        let mut tree = self.tree.lock().unwrap();
        let mut pending = self.pending.lock().unwrap();
        tree.set_pending_attrs(&node.id, size, initial_mtime);
        let ready_at = if add_writer {
            None
        } else {
            Some(Instant::now() + self.options.upload_debounce)
        };
        pending.insert(
            node.id.clone(),
            PendingEntry {
                record,
                file: file.clone(),
                writers: usize::from(add_writer),
                version: 1,
                content_version: 1,
                ready_at,
                uploading: None,
                notified: false,
            },
        );
        let attr = self.attr(&tree, inode, &node);
        drop(pending);
        drop(tree);
        if !add_writer {
            self.worker_notify.notify_one();
        }
        Ok((file, attr))
    }

    async fn open(&self, inode: INodeNo, flags: OpenFlags) -> Result<FileHandle, Error> {
        let writable = flags.acc_mode() != OpenAccMode::O_RDONLY;
        let truncate = (flags.0 & O_TRUNC) != 0;
        let append = (flags.0 & O_APPEND) != 0;

        if writable {
            let (file, attr) = self.ensure_local_copy(inode, truncate, true).await?;
            let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
            self.files.lock().unwrap().insert(
                handle,
                OpenFile {
                    inode,
                    file,
                    attr,
                    writable: true,
                    append,
                    local: true,
                },
            );
            return Ok(handle);
        }

        // Read-only open: reuse pending local copy if one exists.
        let node = {
            let tree = self.tree.lock().unwrap();
            let pending = self.pending.lock().unwrap();
            let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
            if folder(&node) {
                return Err(Error::IsDirectory);
            }
            if let Some(entry) = pending.get(&node.id) {
                let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
                let attr = self.attr(&tree, inode, &node);
                self.files.lock().unwrap().insert(
                    handle,
                    OpenFile {
                        inode,
                        file: entry.file.clone(),
                        attr,
                        writable: false,
                        append: false,
                        local: true,
                    },
                );
                return Ok(handle);
            }
            node
        };

        let NodeKind::File(revision) = &node.kind else {
            return Err(Error::IsDirectory);
        };
        let file = self.cache.acquire(self.drive.as_ref(), revision).await?;
        if revision.claimed_size.is_none() {
            let size = file.metadata()?.len();
            self.sizes.lock().unwrap().insert(revision.id.clone(), size);
        }
        let attr = {
            let tree = self.tree.lock().unwrap();
            self.attr(&tree, inode, &node)
        };
        let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
        self.files.lock().unwrap().insert(
            handle,
            OpenFile {
                inode,
                file,
                attr,
                writable: false,
                append: false,
                local: false,
            },
        );
        Ok(handle)
    }

    async fn create(
        &self,
        parent: INodeNo,
        name: &OsStr,
        flags: OpenFlags,
    ) -> Result<(Duration, FileAttr, FileHandle), Error> {
        let name = validate_name(name)?;
        self.ensure_listing(parent).await?;

        let existing = {
            let tree = self.tree.lock().unwrap();
            let parent_node = tree.nodes.get(&parent).ok_or(Error::Missing)?;
            if !folder(parent_node) {
                return Err(Error::NotDirectory);
            }
            let existing = tree
                .listings
                .get(&parent)
                .and_then(|listing| listing.get(name))
                .copied();
            (parent_node.id.clone(), existing)
        };

        let (parent_id, existing_inode) = existing;
        if let Some(inode) = existing_inode {
            if (flags.0 & O_EXCL) != 0 {
                return Err(Error::Exists);
            }
            let handle = self.open(inode, flags).await?;
            let (ttl, attr) = {
                let tree = self.tree.lock().unwrap();
                let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
                (self.ttl(&tree, node), self.attr(&tree, inode, node))
            };
            return Ok((ttl, attr, handle));
        }

        let writable = flags.acc_mode() != OpenAccMode::O_RDONLY;
        let append = (flags.0 & O_APPEND) != 0;
        let now = SystemTime::now();
        let queue = self.queue.clone();
        let parent_for_record = parent_id.clone();
        let name_for_record = name.to_owned();
        let (record, file) = spawn_blocking(move || -> Result<_, IoError> {
            let id = queue.new_id()?;
            let file = queue.create_data_file(&id)?;
            let record = Record {
                id,
                target: Target::New {
                    parent: parent_for_record,
                    name: name_for_record,
                },
                modified: Some(Timestamp::from_system_time(now)),
                attempts: 0,
                last_error: None,
            };
            queue.save_record(&record)?;
            Ok((record, Arc::new(file)))
        })
        .await
        .map_err(IoError::other)??;

        let queue_id = record.id.clone();
        let node_key = local_id(&queue_id);
        let ready_at = if writable {
            None
        } else {
            Some(Instant::now() + self.options.upload_debounce)
        };
        let (inode, ttl, attr) = {
            let mut tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            let (inode, _) = tree.insert_local(&queue_id, &parent_id, name, 0, now);
            pending.insert(
                node_key,
                PendingEntry {
                    record,
                    file: file.clone(),
                    writers: usize::from(writable),
                    version: 1,
                    content_version: 1,
                    ready_at,
                    uploading: None,
                    notified: false,
                },
            );
            let node = &tree.nodes[&inode];
            (inode, self.ttl(&tree, node), self.attr(&tree, inode, node))
        };

        let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
        self.files.lock().unwrap().insert(
            handle,
            OpenFile {
                inode,
                file,
                attr,
                writable,
                append,
                local: true,
            },
        );
        if !writable {
            self.worker_notify.notify_one();
        }
        Ok((ttl, attr, handle))
    }

    async fn write_bytes(
        &self,
        handle: FileHandle,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<u32, Error> {
        let open_file = self
            .files
            .lock()
            .unwrap()
            .get(&handle)
            .cloned()
            .ok_or(Error::Missing)?;
        if !open_file.writable {
            return Err(Error::InvalidArgument);
        }

        let file = open_file.file.clone();
        let append = open_file.append;
        let len = data.len();
        let new_size = spawn_blocking(move || -> Result<u64, IoError> {
            let target_offset = if append {
                file.metadata()?.len()
            } else {
                offset
            };
            write_all_at(&file, &data, target_offset)?;
            Ok(file.metadata()?.len())
        })
        .await
        .map_err(IoError::other)??;

        let now = SystemTime::now();
        {
            let mut tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            if let Some(node_id) = tree.nodes.get(&open_file.inode).map(|n| n.id.clone()) {
                tree.set_pending_attrs(&node_id, new_size, now);
                if let Some(entry) = pending.get_mut(&node_id) {
                    if let Some(active) = entry.uploading.take() {
                        active.cancel.cancel();
                    }
                    entry.record.set_modified(now);
                    entry.record.attempts = 0;
                    entry.record.last_error = None;
                    entry.notified = false;
                    entry.version += 1;
                    entry.content_version += 1;
                    if let Target::Move {
                        upload_contents, ..
                    } = &mut entry.record.target
                    {
                        *upload_contents = true;
                    }
                }
            }
        }
        Ok(len as u32)
    }

    async fn setattr(
        &self,
        inode: INodeNo,
        size: Option<u64>,
        mtime: Option<TimeOrNow>,
    ) -> Result<(Duration, FileAttr), Error> {
        let is_dir = {
            let tree = self.tree.lock().unwrap();
            let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
            folder(node)
        };
        if is_dir {
            if size.is_some() {
                return Err(Error::IsDirectory);
            }
            let tree = self.tree.lock().unwrap();
            let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
            return Ok((self.ttl(&tree, node), self.attr(&tree, inode, node)));
        }

        let requested_mtime = mtime.map(|value| match value {
            TimeOrNow::SpecificTime(time) => time,
            TimeOrNow::Now => SystemTime::now(),
        });

        // Mode, uid, gid, and atime-only updates are accepted and ignored.
        if size.is_none() && requested_mtime.is_none() {
            let tree = self.tree.lock().unwrap();
            let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
            return Ok((self.ttl(&tree, node), self.attr(&tree, inode, node)));
        }

        if let Some(new_size) = size {
            let (file, _) = self.ensure_local_copy(inode, new_size == 0, false).await?;
            let file_for_truncate = file.clone();
            spawn_blocking(move || file_for_truncate.set_len(new_size))
                .await
                .map_err(IoError::other)??;

            let now = requested_mtime.unwrap_or_else(SystemTime::now);
            let mut record_to_save = None;
            let mut notify = false;
            let result = {
                let mut tree = self.tree.lock().unwrap();
                let mut pending = self.pending.lock().unwrap();
                let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
                tree.set_pending_attrs(&node.id, new_size, now);
                if let Some(entry) = pending.get_mut(&node.id) {
                    if let Some(active) = entry.uploading.take() {
                        active.cancel.cancel();
                    }
                    entry.record.set_modified(now);
                    entry.record.attempts = 0;
                    entry.record.last_error = None;
                    entry.notified = false;
                    entry.version += 1;
                    entry.content_version += 1;
                    if let Target::Move {
                        upload_contents, ..
                    } = &mut entry.record.target
                    {
                        *upload_contents = true;
                    }
                    if entry.writers == 0 {
                        entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                        notify = true;
                    }
                    record_to_save = Some(entry.record.clone());
                }
                (self.ttl(&tree, &node), self.attr(&tree, inode, &node))
            };
            if let Some(record) = record_to_save {
                let queue = self.queue.clone();
                spawn_blocking(move || queue.save_record(&record))
                    .await
                    .map_err(IoError::other)??;
            }
            if notify {
                self.worker_notify.notify_one();
            }
            return Ok(result);
        }

        if let Some(new_mtime) = requested_mtime {
            let mut record_to_save = None;
            let mut notify = false;
            let result = {
                let mut tree = self.tree.lock().unwrap();
                let mut pending = self.pending.lock().unwrap();
                let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
                if let Some(entry) = pending.get_mut(&node.id) {
                    if let Some(active) = entry.uploading.take() {
                        active.cancel.cancel();
                    }
                    let current_size = tree
                        .pending_attrs(&node.id)
                        .map(|attrs| attrs.size)
                        .or_else(|| match &node.kind {
                            NodeKind::File(revision) => {
                                Some(self.known_size(revision).unwrap_or(revision.storage_size))
                            }
                            NodeKind::Folder => None,
                        })
                        .unwrap_or(0);
                    entry.record.set_modified(new_mtime);
                    entry.version += 1;
                    entry.content_version += 1;
                    if let Target::Move {
                        upload_contents, ..
                    } = &mut entry.record.target
                    {
                        *upload_contents = true;
                    }
                    if entry.writers == 0 {
                        entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                        notify = true;
                    }
                    tree.set_pending_attrs(&node.id, current_size, new_mtime);
                    record_to_save = Some(entry.record.clone());
                } else if let Some(stored) = tree.nodes.get_mut(&inode)
                    && let NodeKind::File(revision) = &mut stored.kind
                {
                    revision.modified = Some(new_mtime);
                }
                let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
                (self.ttl(&tree, node), self.attr(&tree, inode, node))
            };
            if let Some(record) = record_to_save {
                let queue = self.queue.clone();
                spawn_blocking(move || queue.save_record(&record))
                    .await
                    .map_err(IoError::other)??;
            }
            if notify {
                self.worker_notify.notify_one();
            }
            return Ok(result);
        }

        let tree = self.tree.lock().unwrap();
        let node = tree.nodes.get(&inode).ok_or(Error::Missing)?;
        Ok((self.ttl(&tree, node), self.attr(&tree, inode, node)))
    }

    async fn sync_handle(&self, handle: FileHandle) -> Result<(), Error> {
        let open_file = self.files.lock().unwrap().get(&handle).cloned();
        let Some(open_file) = open_file else {
            return Ok(());
        };
        if !open_file.writable && !open_file.local {
            return Ok(());
        }
        let file = open_file.file.clone();
        let record_to_save = {
            let tree = self.tree.lock().unwrap();
            let pending = self.pending.lock().unwrap();
            tree.nodes
                .get(&open_file.inode)
                .and_then(|node| pending.get(&node.id))
                .map(|entry| entry.record.clone())
        };
        let queue = self.queue.clone();
        spawn_blocking(move || -> Result<(), IoError> {
            file.sync_all()?;
            if let Some(record) = record_to_save {
                queue.save_record(&record)?;
            }
            Ok(())
        })
        .await
        .map_err(IoError::other)??;
        Ok(())
    }

    async fn finish_writer_release(&self, open_file: OpenFile) {
        let mut record_to_save = None;
        let mut schedule = false;
        {
            let tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            if let Some(node_id) = tree.nodes.get(&open_file.inode).map(|n| n.id.clone())
                && let Some(entry) = pending.get_mut(&node_id)
            {
                entry.writers = entry.writers.saturating_sub(1);
                if entry.writers == 0 {
                    entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                    schedule = true;
                }
                record_to_save = Some(entry.record.clone());
            }
        }
        if let Some(record) = record_to_save {
            let queue = self.queue.clone();
            if let Err(error) = spawn_blocking(move || queue.save_record(&record)).await {
                warn!(%error, "could not save queue record on close");
            }
        }
        if schedule {
            self.worker_notify.notify_one();
        }
    }

    async fn mkdir(&self, parent: INodeNo, name: &OsStr) -> Result<(Duration, FileAttr), Error> {
        let name = validate_name(name)?;
        self.ensure_listing(parent).await?;
        let parent_id = {
            let tree = self.tree.lock().unwrap();
            let parent_node = tree.nodes.get(&parent).ok_or(Error::Missing)?;
            if !folder(parent_node) {
                return Err(Error::NotDirectory);
            }
            if tree
                .listings
                .get(&parent)
                .is_some_and(|listing| listing.contains_key(name))
            {
                return Err(Error::Exists);
            }
            parent_node.id.clone()
        };
        let created = self.drive.create_folder(&parent_id, name).await?;
        let id = created.id.clone();
        let mut tree = self.tree.lock().unwrap();
        tree.upsert(created);
        let inode = tree.inode(&id).ok_or(Error::Missing)?;
        let node = &tree.nodes[&inode];
        Ok((self.ttl(&tree, node), self.attr(&tree, inode, node)))
    }

    async fn unlink(&self, parent: INodeNo, name: &OsStr) -> Result<(), Error> {
        let name = name.to_str().ok_or(Error::Missing)?;
        self.ensure_listing(parent).await?;
        let node = {
            let tree = self.tree.lock().unwrap();
            let inode = tree
                .listings
                .get(&parent)
                .and_then(|listing| listing.get(name))
                .copied()
                .ok_or(Error::Missing)?;
            let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
            if folder(&node) {
                return Err(Error::IsDirectory);
            }
            node
        };

        if !is_local_id(&node.id) {
            self.drive.trash(&node.id).await?;
        }

        let removed_queue_id = {
            let mut tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            let queue_id = pending.remove(&node.id).map(|mut entry| {
                if let Some(active) = entry.uploading.take() {
                    active.cancel.cancel();
                }
                entry.record.id
            });
            tree.remove(&node.id);
            queue_id
        };
        if let Some(id) = removed_queue_id {
            let queue = self.queue.clone();
            spawn_blocking(move || queue.remove(&id))
                .await
                .map_err(IoError::other)??;
        }
        Ok(())
    }

    async fn rmdir(&self, parent: INodeNo, name: &OsStr) -> Result<(), Error> {
        let name = name.to_str().ok_or(Error::Missing)?;
        self.ensure_listing(parent).await?;
        let (inode, node) = {
            let tree = self.tree.lock().unwrap();
            let inode = tree
                .listings
                .get(&parent)
                .and_then(|listing| listing.get(name))
                .copied()
                .ok_or(Error::Missing)?;
            let node = tree.nodes.get(&inode).cloned().ok_or(Error::Missing)?;
            if !folder(&node) {
                return Err(Error::NotDirectory);
            }
            (inode, node)
        };

        self.ensure_listing(inode).await?;
        if self.tree.lock().unwrap().has_children(inode) {
            return Err(Error::NotEmpty);
        }

        self.drive.trash(&node.id).await?;
        self.tree.lock().unwrap().remove(&node.id);
        self.alive_parents.lock().unwrap().remove(&node.id);
        Ok(())
    }

    async fn rename(
        &self,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
    ) -> Result<(), Error> {
        if flags.contains(RenameFlags::RENAME_EXCHANGE)
            || !(flags - RenameFlags::RENAME_NOREPLACE).is_empty()
        {
            return Err(Error::InvalidArgument);
        }
        let noreplace = flags.contains(RenameFlags::RENAME_NOREPLACE);
        let name = name.to_str().ok_or(Error::Missing)?;
        let newname = validate_name(newname)?;

        self.ensure_listing(parent).await?;
        if newparent != parent {
            self.ensure_listing(newparent).await?;
        }

        let (src_parent_id, dst_parent_id, src_inode, src_node, dst) = {
            let tree = self.tree.lock().unwrap();
            let src_parent = tree.nodes.get(&parent).ok_or(Error::Missing)?;
            let dst_parent = tree.nodes.get(&newparent).ok_or(Error::Missing)?;
            if !folder(src_parent) || !folder(dst_parent) {
                return Err(Error::NotDirectory);
            }
            let src_inode = tree
                .listings
                .get(&parent)
                .and_then(|listing| listing.get(name))
                .copied()
                .ok_or(Error::Missing)?;
            let src_node = tree.nodes.get(&src_inode).cloned().ok_or(Error::Missing)?;
            let dst = tree
                .listings
                .get(&newparent)
                .and_then(|listing| listing.get(newname))
                .copied()
                .and_then(|inode| tree.nodes.get(&inode).cloned().map(|node| (inode, node)));
            (
                src_parent.id.clone(),
                dst_parent.id.clone(),
                src_inode,
                src_node,
                dst,
            )
        };

        if let Some((dst_inode, ref dst_node)) = dst {
            if noreplace {
                return Err(Error::Exists);
            }
            if dst_inode == src_inode {
                return Ok(());
            }
            if folder(&src_node) && !folder(dst_node) {
                return Err(Error::NotDirectory);
            }
            if !folder(&src_node) && folder(dst_node) {
                return Err(Error::IsDirectory);
            }
            if folder(&src_node) && folder(dst_node) {
                self.ensure_listing(dst_inode).await?;
                if self.tree.lock().unwrap().has_children(dst_inode) {
                    return Err(Error::NotEmpty);
                }
            }
        }

        let src_is_local = is_local_id(&src_node.id);
        match (src_is_local, dst) {
            // Case 1: local-only source onto a free name or another local-only entry.
            (true, None) => {
                let mut record_to_save = None;
                let mut notify = false;
                {
                    let mut tree = self.tree.lock().unwrap();
                    let mut pending = self.pending.lock().unwrap();
                    if let Some(entry) = pending.get_mut(&src_node.id) {
                        if let Some(active) = entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        entry.record.target = Target::New {
                            parent: dst_parent_id.clone(),
                            name: newname.to_owned(),
                        };
                        entry.version += 1;
                        if entry.writers == 0 {
                            entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                            notify = true;
                        }
                        record_to_save = Some(entry.record.clone());
                    }
                    tree.move_entry(&src_node.id, &dst_parent_id, newname);
                }
                if let Some(record) = record_to_save {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.save_record(&record))
                        .await
                        .map_err(IoError::other)??;
                }
                if notify {
                    self.worker_notify.notify_one();
                }
            }
            (true, Some((_, dst_node))) if is_local_id(&dst_node.id) => {
                let mut record_to_save = None;
                let mut drop_dst_id = None;
                let mut notify = false;
                {
                    let mut tree = self.tree.lock().unwrap();
                    let mut pending = self.pending.lock().unwrap();
                    if let Some(mut dst_entry) = pending.remove(&dst_node.id) {
                        if let Some(active) = dst_entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        drop_dst_id = Some(dst_entry.record.id);
                    }
                    tree.remove(&dst_node.id);
                    if let Some(entry) = pending.get_mut(&src_node.id) {
                        if let Some(active) = entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        entry.record.target = Target::New {
                            parent: dst_parent_id.clone(),
                            name: newname.to_owned(),
                        };
                        entry.version += 1;
                        if entry.writers == 0 {
                            entry.ready_at = Some(Instant::now() + self.options.upload_debounce);
                            notify = true;
                        }
                        record_to_save = Some(entry.record.clone());
                    }
                    tree.move_entry(&src_node.id, &dst_parent_id, newname);
                }
                if let Some(id) = drop_dst_id {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.remove(&id))
                        .await
                        .map_err(IoError::other)??;
                }
                if let Some(record) = record_to_save {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.save_record(&record))
                        .await
                        .map_err(IoError::other)??;
                }
                if notify {
                    self.worker_notify.notify_one();
                }
            }
            // Case 3: editor save — local-only source renamed over an existing remote file.
            // Becomes a pending Revision of the target so version history and sharing stay intact.
            (true, Some((dst_inode, dst_node))) => {
                let NodeKind::File(dst_revision) = &dst_node.kind else {
                    return Err(Error::IsDirectory);
                };
                let mut record_to_save = None;
                let mut drop_old_dst_id = None;
                let mut notify = false;
                {
                    let mut tree = self.tree.lock().unwrap();
                    let mut pending = self.pending.lock().unwrap();
                    let mut files = self.files.lock().unwrap();

                    let (base_revision, pending_move) = match pending.remove(&dst_node.id) {
                        Some(mut existing_dst) => {
                            if let Some(active) = existing_dst.uploading.take() {
                                active.cancel.cancel();
                            }
                            drop_old_dst_id = Some(existing_dst.record.id);
                            match existing_dst.record.target {
                                Target::Revision { base_revision, .. } => (base_revision, None),
                                Target::Move {
                                    base_revision,
                                    current_parent,
                                    current_name,
                                    ..
                                } => (base_revision, Some((current_parent, current_name))),
                                Target::New { .. } => (dst_revision.id.clone(), None),
                            }
                        }
                        None => (dst_revision.id.clone(), None),
                    };

                    if let Some(mut src_entry) = pending.remove(&src_node.id) {
                        if let Some(active) = src_entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        let size = tree
                            .pending_attrs(&src_node.id)
                            .map(|attrs| attrs.size)
                            .unwrap_or(0);
                        let modified = src_entry
                            .record
                            .modified_time()
                            .unwrap_or_else(SystemTime::now);
                        src_entry.record.target = match pending_move {
                            Some((current_parent, current_name)) => Target::Move {
                                node: dst_node.id.clone(),
                                base_revision,
                                current_parent,
                                current_name,
                                target_parent: dst_parent_id.clone(),
                                target_name: newname.to_owned(),
                                upload_contents: true,
                            },
                            None => Target::Revision {
                                node: dst_node.id.clone(),
                                base_revision,
                                name: newname.to_owned(),
                                parent: dst_parent_id.clone(),
                            },
                        };
                        src_entry.record.attempts = 0;
                        src_entry.record.last_error = None;
                        src_entry.notified = false;
                        src_entry.version += 1;
                        src_entry.content_version += 1;
                        if src_entry.writers == 0 {
                            src_entry.ready_at =
                                Some(Instant::now() + self.options.upload_debounce);
                            notify = true;
                        }
                        record_to_save = Some(src_entry.record.clone());
                        pending.insert(dst_node.id.clone(), src_entry);
                        tree.remove(&src_node.id);
                        tree.set_pending_attrs(&dst_node.id, size, modified);
                        for open_file in files.values_mut() {
                            if open_file.inode == src_inode {
                                open_file.inode = dst_inode;
                            }
                        }
                    }
                }
                if let Some(record) = record_to_save {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.save_record(&record))
                        .await
                        .map_err(IoError::other)??;
                }
                if let Some(id) = drop_old_dst_id {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.remove(&id))
                        .await
                        .map_err(IoError::other)??;
                }
                if notify {
                    self.worker_notify.notify_one();
                }
            }
            // Case 2: remote source onto a free target name.
            (false, None) => {
                let (remote_parent, remote_name) =
                    self.remote_move_source(&src_node.id, &src_parent_id, name);
                self.drive
                    .move_node(
                        &src_node.id,
                        &remote_parent,
                        &remote_name,
                        &dst_parent_id,
                        newname,
                    )
                    .await?;
                self.finish_remote_move(&src_node.id, &dst_parent_id, newname)
                    .await?;
            }
            // Case 4a: remote source overwriting a local-only target.
            (false, Some((_, dst_node))) if is_local_id(&dst_node.id) => {
                let (remote_parent, remote_name) =
                    self.remote_move_source(&src_node.id, &src_parent_id, name);
                self.drive
                    .move_node(
                        &src_node.id,
                        &remote_parent,
                        &remote_name,
                        &dst_parent_id,
                        newname,
                    )
                    .await?;
                let drop_dst_id = {
                    let mut tree = self.tree.lock().unwrap();
                    let mut pending = self.pending.lock().unwrap();
                    let id = pending.remove(&dst_node.id).map(|mut entry| {
                        if let Some(active) = entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        entry.record.id
                    });
                    tree.remove(&dst_node.id);
                    id
                };
                if let Some(id) = drop_dst_id {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.remove(&id))
                        .await
                        .map_err(IoError::other)??;
                }
                self.finish_remote_move(&src_node.id, &dst_parent_id, newname)
                    .await?;
            }
            // Case 4b: remote source overwriting an existing remote entry.
            //
            // Proton Drive has no atomic replace-on-move API, so this takes two
            // server calls: first trash the target, then move the source. If the
            // move fails afterwards, the replaced entry remains recoverable in
            // Proton's trash.
            (false, Some((_, dst_node))) => {
                self.drive.trash(&dst_node.id).await?;
                let drop_dst_id = {
                    let mut tree = self.tree.lock().unwrap();
                    let mut pending = self.pending.lock().unwrap();
                    let id = pending.remove(&dst_node.id).map(|mut entry| {
                        if let Some(active) = entry.uploading.take() {
                            active.cancel.cancel();
                        }
                        entry.record.id
                    });
                    tree.remove(&dst_node.id);
                    id
                };
                if let Some(id) = drop_dst_id {
                    let queue = self.queue.clone();
                    spawn_blocking(move || queue.remove(&id))
                        .await
                        .map_err(IoError::other)??;
                }
                let (remote_parent, remote_name) =
                    self.remote_move_source(&src_node.id, &src_parent_id, name);
                self.drive
                    .move_node(
                        &src_node.id,
                        &remote_parent,
                        &remote_name,
                        &dst_parent_id,
                        newname,
                    )
                    .await?;
                self.finish_remote_move(&src_node.id, &dst_parent_id, newname)
                    .await?;
            }
        }
        Ok(())
    }

    /// Return the current remote `(parent, name)` for a node about to be moved.
    ///
    /// If the node has a pending background rename from an earlier upload race,
    /// cancel that background move and use the node's actual name on Proton.
    fn remote_move_source(
        &self,
        node_id: &str,
        fallback_parent: &str,
        fallback_name: &str,
    ) -> (String, String) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(entry) = pending.get_mut(node_id)
            && let Target::Move {
                current_parent,
                current_name,
                ..
            } = &entry.record.target
        {
            if let Some(active) = entry.uploading.take() {
                active.cancel.cancel();
            }
            return (current_parent.clone(), current_name.clone());
        }
        (fallback_parent.to_owned(), fallback_name.to_owned())
    }

    async fn finish_remote_move(
        &self,
        node_id: &str,
        dst_parent_id: &str,
        newname: &str,
    ) -> Result<(), Error> {
        let mut record_to_save = None;
        let mut remove_queue_id = None;
        let mut notify = false;
        {
            let mut tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            tree.clear_pending_move(node_id);
            tree.move_entry(node_id, dst_parent_id, newname);
            let remove_move_only =
                matches!(
                    pending.get(node_id).map(|entry| &entry.record.target),
                    Some(Target::Move {
                        upload_contents: false,
                        ..
                    })
                ) && pending.get(node_id).is_some_and(|entry| entry.writers == 0);
            if remove_move_only {
                if let Some(mut entry) = pending.remove(node_id) {
                    if let Some(active) = entry.uploading.take() {
                        active.cancel.cancel();
                    }
                    remove_queue_id = Some(entry.record.id);
                }
            } else if let Some(entry) = pending.get_mut(node_id) {
                match &mut entry.record.target {
                    Target::Revision { name, parent, .. } => {
                        *name = newname.to_owned();
                        *parent = dst_parent_id.to_owned();
                    }
                    Target::Move {
                        node,
                        base_revision,
                        ..
                    } => {
                        let node = node.clone();
                        let base_revision = base_revision.clone();
                        entry.record.target = Target::Revision {
                            node,
                            base_revision,
                            name: newname.to_owned(),
                            parent: dst_parent_id.to_owned(),
                        };
                        entry.version += 1;
                        if entry.writers == 0 {
                            entry.ready_at = Some(Instant::now());
                            notify = true;
                        }
                    }
                    Target::New { .. } => {}
                }
                record_to_save = Some(entry.record.clone());
            }
        }
        if let Some(id) = remove_queue_id {
            let queue = self.queue.clone();
            spawn_blocking(move || queue.remove(&id))
                .await
                .map_err(IoError::other)??;
        } else if let Some(record) = record_to_save {
            let queue = self.queue.clone();
            spawn_blocking(move || queue.save_record(&record))
                .await
                .map_err(IoError::other)??;
        }
        if notify {
            self.worker_notify.notify_one();
        }
        Ok(())
    }

    async fn directory(&self, inode: INodeNo) -> Result<FileHandle, Error> {
        self.ensure_listing(inode).await?;
        let tree = self.tree.lock().unwrap();
        let parent = tree
            .nodes
            .get(&inode)
            .ok_or(Error::Missing)?
            .parent
            .as_deref()
            .and_then(|id| tree.inode(id))
            .unwrap_or(INodeNo::ROOT);
        let listing = tree.listings.get(&inode).ok_or(Error::Missing)?;
        let mut entries = vec![
            (inode, FileType::Directory, ".".into()),
            (parent, FileType::Directory, "..".into()),
        ];
        for (name, inode) in listing {
            if let Some(node) = tree.nodes.get(inode) {
                entries.push((*inode, self.attr(&tree, *inode, node).kind, name.clone()));
            }
        }
        let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
        self.dirs.lock().unwrap().insert(handle, Arc::new(entries));
        Ok(handle)
    }

    async fn lookup(&self, parent: INodeNo, name: &OsStr) -> Result<(Duration, FileAttr), Error> {
        let name = name.to_str().ok_or(Error::Missing)?;
        self.ensure_listing(parent).await?;
        let tree = self.tree.lock().unwrap();
        let inode = tree
            .listings
            .get(&parent)
            .and_then(|listing| listing.get(name))
            .ok_or(Error::Missing)?;
        let node = tree.nodes.get(inode).ok_or(Error::Missing)?;
        Ok((self.ttl(&tree, node), self.attr(&tree, *inode, node)))
    }

    async fn apply_event(&self, kind: EventKind) -> Result<Changes, Error> {
        match kind {
            EventKind::Updated {
                id,
                parent,
                trashed: false,
            } => {
                let interested = {
                    let mut tree = self.tree.lock().unwrap();
                    let pending = self.pending.lock().unwrap();
                    // A listing which started before the event must not
                    // publish a snapshot from before this update.
                    tree.generation += 1;
                    tree.interested(&id, parent.as_deref())
                        || pending.contains_key(&id)
                        || pending
                            .values()
                            .any(|entry| entry.record.target.parent() == id)
                };
                if !interested {
                    return Ok(Changes::default());
                }
                let node = self.drive.node(&id).await?;
                match node {
                    Some(node) if !node.trashed => Ok(self.tree.lock().unwrap().upsert(node)),
                    Some(_) | None => self.handle_remote_removal(&id).await,
                }
            }
            EventKind::Updated {
                id, trashed: true, ..
            }
            | EventKind::Deleted { id } => self.handle_remote_removal(&id).await,
            EventKind::ContinuityLost => Ok(self.tree.lock().unwrap().clear()),
            EventKind::ScopeAccessLost => Err(Error::ScopeAccessLost),
            EventKind::CursorAdvanced | EventKind::Other => Ok(Changes::default()),
        }
    }

    /// Remove a remotely trashed or deleted entry while preserving any pending local edits.
    ///
    /// Local edits to a removed file or new files inside a removed folder are
    /// turned into local conflict copies so they stay visible and are never
    /// uploaded into Proton's trash.
    async fn handle_remote_removal(&self, id: &str) -> Result<Changes, Error> {
        let mut records_to_save = Vec::new();
        let mut notify = false;
        let changes = {
            let mut tree = self.tree.lock().unwrap();
            let mut pending = self.pending.lock().unwrap();
            let mut files = self.files.lock().unwrap();

            let saved_sizes: HashMap<String, u64> = pending
                .keys()
                .filter_map(|key| {
                    tree.pending_attrs(key)
                        .map(|attrs| (key.clone(), attrs.size))
                })
                .collect();

            let (mut changes, removed_nodes) = tree.remove_subtree(id);
            let mut removed_set: HashSet<String> = removed_nodes
                .iter()
                .map(|(node_id, _)| node_id.clone())
                .collect();
            removed_set.insert(id.to_owned());
            {
                let mut alive = self.alive_parents.lock().unwrap();
                for removed_id in &removed_set {
                    alive.remove(removed_id);
                }
            }
            let removed_inodes: HashMap<String, INodeNo> = removed_nodes.into_iter().collect();

            let affected_keys: Vec<String> = pending
                .iter()
                .filter_map(|(key, entry)| {
                    if removed_set.contains(key)
                        || removed_set.contains(entry.record.target.parent())
                    {
                        Some(key.clone())
                    } else {
                        None
                    }
                })
                .collect();

            for key in affected_keys {
                let Some(mut entry) = pending.remove(&key) else {
                    continue;
                };
                if let Some(active) = entry.uploading.take() {
                    active.cancel.cancel();
                }
                let old_parent = entry.record.target.parent().to_owned();
                let original_name = entry.record.target.name().to_owned();
                let target_parent =
                    if removed_set.contains(&old_parent) || tree.inode(&old_parent).is_none() {
                        self.root_id.clone()
                    } else {
                        old_parent
                    };
                let free_name = unique_local_conflict_name(&tree, &target_parent, &original_name);
                let size = saved_sizes
                    .get(&key)
                    .copied()
                    .or_else(|| entry.file.metadata().ok().map(|meta| meta.len()))
                    .unwrap_or(0);
                let modified = entry.record.modified_time().unwrap_or_else(SystemTime::now);
                let queue_id = entry.record.id.clone();

                warn!(
                    original = %original_name,
                    conflict = %free_name,
                    parent = %target_parent,
                    "entry or parent folder was trashed on Proton Drive while local edits were pending; keeping a conflict copy"
                );

                entry.record.target = Target::New {
                    parent: target_parent.clone(),
                    name: free_name.clone(),
                };
                entry.record.attempts = 0;
                entry.record.last_error = None;
                entry.notified = false;
                entry.version += 1;
                entry.content_version += 1;
                if entry.writers == 0 {
                    entry.ready_at = Some(Instant::now());
                    notify = true;
                }
                let (new_inode, local_changes) =
                    tree.insert_local(&queue_id, &target_parent, &free_name, size, modified);
                changes.extend(local_changes);
                if let Some(&old_inode) = removed_inodes.get(&key) {
                    for open_file in files.values_mut() {
                        if open_file.inode == old_inode {
                            open_file.inode = new_inode;
                        }
                    }
                }
                records_to_save.push(entry.record.clone());
                pending.insert(local_id(&queue_id), entry);
            }

            changes
        };

        for record in records_to_save {
            let queue = self.queue.clone();
            if let Err(error) = spawn_blocking(move || queue.save_record(&record))
                .await
                .map_err(IoError::other)
                .and_then(|result| result)
            {
                warn!(%error, "could not save conflict copy record after remote trash");
            }
        }
        if notify {
            self.worker_notify.notify_one();
        }
        Ok(changes)
    }

    /// Apply a batch of events in order and remember how far it got.
    ///
    /// A failed event must be read again, so the cursor only moves past events
    /// which were applied. Changes made before a failure are still reported.
    ///
    /// A first cursor only marks the present. Folders listed while there was
    /// none may have changed since, so they are forgotten.
    async fn apply_events(
        &self,
        cursor: &mut Option<String>,
        events: Vec<DriveEvent>,
        changes: &mut Changes,
    ) -> Result<(), Error> {
        for event in events {
            let reset = matches!(event.kind, EventKind::ContinuityLost);
            changes.extend(self.apply_event(event.kind).await?);
            if event.cursor.is_some() || reset {
                if cursor.is_none() && event.cursor.is_some() {
                    changes.extend(self.tree.lock().unwrap().clear());
                }
                *cursor = event.cursor;
            }
        }
        Ok(())
    }
}

fn validate_name(name: &OsStr) -> Result<&str, Error> {
    let name = name.to_str().ok_or(Error::InvalidArgument)?;
    if name.is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name.contains(['/', '\0'])
    {
        return Err(Error::InvalidArgument);
    }
    Ok(name)
}

fn unique_local_conflict_name(tree: &Tree, parent_id: &str, original: &str) -> String {
    let base = conflict_name(original, Local::now());
    let name_taken = |candidate: &str| {
        tree.inode(parent_id)
            .and_then(|inode| tree.listings.get(&inode))
            .is_some_and(|listing| listing.contains_key(candidate))
            || tree.nodes.values().any(|node| {
                !node.trashed
                    && node.parent.as_deref() == Some(parent_id)
                    && node.name.as_deref() == Some(candidate)
            })
    };
    if !name_taken(&base) {
        return base;
    }
    let (stem, ext) = match base.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && !ext.is_empty() => (stem, format!(".{ext}")),
        _ => (base.as_str(), String::new()),
    };
    for index in 1..10_000 {
        let candidate = format!("{stem} ({index}){ext}");
        if !name_taken(&candidate) {
            return candidate;
        }
    }
    base
}

async fn poll_events(
    state: Arc<State>,
    notifier: Notifier,
    scope: String,
    mut cursor: Option<String>,
    period: Duration,
) -> Result<(), Error> {
    let mut failures = 0;
    loop {
        let mut changes = Changes::default();
        let result = match state.drive.events(&scope, cursor.as_deref()).await {
            Ok(events) => state.apply_events(&mut cursor, events, &mut changes).await,
            Err(error) => Err(error.into()),
        };
        // The kernel may wait for an unfinished lookup before it accepts a
        // notification, so this must not occupy a runtime worker.
        let sender = notifier.clone();
        spawn_blocking(move || invalidate(&sender, changes))
            .await
            .map_err(IoError::other)?;
        match result {
            Ok(()) => failures = 0,
            Err(Error::ScopeAccessLost) => return Err(Error::ScopeAccessLost),
            Err(error) => {
                warn!(%error, "could not follow the Proton Drive changes");
                failures += 1;
            }
        }
        sleep(poll_delay(period, failures)).await;
    }
}

/// How long to wait before the next poll.
///
/// Proton asks third-party programs to retry with growing waits.
fn poll_delay(period: Duration, failures: u32) -> Duration {
    period.saturating_mul(1 << failures.min(MAX_POLL_DOUBLINGS))
}

pub(super) fn invalidate(notifier: &Notifier, changes: Changes) {
    for (parent, name) in changes.entries {
        if let Err(error) = notifier.inval_entry(parent, OsStr::new(&name))
            && error.kind() != ErrorKind::NotFound
        {
            debug!(%error, "could not invalidate a cached directory entry");
        }
    }
    for inode in changes.inodes {
        if let Err(error) = notifier.inval_inode(inode, 0, 0)
            && error.kind() != ErrorKind::NotFound
        {
            debug!(%error, "could not invalidate a cached inode");
        }
    }
}

impl Filesystem for DriveFs {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> Result<(), IoError> {
        let _ = config.add_capabilities(
            InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP | InitFlags::FUSE_ATOMIC_O_TRUNC,
        );
        Ok(())
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let state = self.state.clone();
        let name = name.to_os_string();
        self.runtime.spawn(async move {
            match state.lookup(parent, &name).await {
                Ok((ttl, attr)) => reply.entry(&ttl, &attr, Generation(0)),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn getattr(&self, _: &Request, inode: INodeNo, file: Option<FileHandle>, reply: ReplyAttr) {
        let tree = self.state.tree.lock().unwrap();
        let files = self.state.files.lock().unwrap();
        let effective_inode = if tree.nodes.contains_key(&inode) {
            inode
        } else if let Some(handle) = file
            && let Some(open_file) = files.get(&handle)
        {
            open_file.inode
        } else {
            inode
        };
        let has_pending = tree
            .nodes
            .get(&effective_inode)
            .is_some_and(|node| tree.pending_attrs(&node.id).is_some());
        if !has_pending
            && let Some(file) = file
            && let Some(open_file) = files.get(&file)
            && !open_file.local
        {
            reply.attr(&TTL, &open_file.attr);
            return;
        }
        match tree.nodes.get(&effective_inode) {
            Some(node) => reply.attr(
                &self.state.ttl(&tree, node),
                &self.state.attr(&tree, effective_inode, node),
            ),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn setattr(
        &self,
        _: &Request,
        ino: INodeNo,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.setattr(ino, size, mtime).await {
                Ok((ttl, attr)) => reply.attr(&ttl, &attr),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn open(&self, _: &Request, inode: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.open(inode, flags).await {
                Ok(handle) => {
                    // Two open handles can represent different revisions of
                    // the same inode. Each must read from its own file.
                    reply.opened(handle, FopenFlags::FOPEN_DIRECT_IO);
                }
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn create(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        _kill_suid_gid: bool,
        _owner: Owner,
        reply: ReplyCreate,
    ) {
        let state = self.state.clone();
        let name = name.to_os_string();
        self.runtime.spawn(async move {
            match state.create(parent, &name, OpenFlags(flags)).await {
                Ok((ttl, attr, handle)) => {
                    reply.created(
                        &ttl,
                        &attr,
                        Generation(0),
                        handle,
                        FopenFlags::FOPEN_DIRECT_IO,
                    );
                }
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn read(
        &self,
        _: &Request,
        _: INodeNo,
        handle: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        // If a local pending copy exists for this inode, all handles of that
        // inode share it. Otherwise read from the handle's cached revision.
        let file = {
            let tree = self.state.tree.lock().unwrap();
            let pending = self.state.pending.lock().unwrap();
            let files = self.state.files.lock().unwrap();
            files.get(&handle).map(|open_file| {
                tree.nodes
                    .get(&open_file.inode)
                    .and_then(|node| pending.get(&node.id))
                    .map(|entry| entry.file.clone())
                    .unwrap_or_else(|| open_file.file.clone())
            })
        };
        let Some(file) = file else {
            reply.error(Errno::EBADF);
            return;
        };
        self.runtime
            .spawn_blocking(move || match read_file(&file, offset, size) {
                Ok(bytes) => reply.data(&bytes),
                Err(error) => reply.error(Error::Io(error).errno()),
            });
    }

    fn write(
        &self,
        _: &Request,
        _: INodeNo,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
        _: WriteFlags,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let state = self.state.clone();
        let data = data.to_vec();
        self.runtime.spawn(async move {
            match state.write_bytes(handle, offset, data).await {
                Ok(written) => reply.written(written),
                Err(Error::Missing) => reply.error(Errno::EBADF),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn flush(&self, _: &Request, _: INodeNo, handle: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        let needs_sync = self
            .state
            .files
            .lock()
            .unwrap()
            .get(&handle)
            .is_some_and(|open_file| open_file.writable || open_file.local);
        if !needs_sync {
            reply.ok();
            return;
        }
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.sync_handle(handle).await {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn fsync(&self, _: &Request, _: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        let needs_sync = self
            .state
            .files
            .lock()
            .unwrap()
            .get(&handle)
            .is_some_and(|open_file| open_file.writable || open_file.local);
        if !needs_sync {
            reply.ok();
            return;
        }
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.sync_handle(handle).await {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn release(
        &self,
        _: &Request,
        _: INodeNo,
        handle: FileHandle,
        _: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        let open_file = self.state.files.lock().unwrap().remove(&handle);
        let Some(open_file) = open_file else {
            reply.ok();
            return;
        };
        if !open_file.writable {
            reply.ok();
            return;
        }
        let state = self.state.clone();
        self.runtime.spawn(async move {
            state.finish_writer_release(open_file).await;
            reply.ok();
        });
    }

    fn mkdir(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        _: u32,
        _: u32,
        _: Owner,
        reply: ReplyEntry,
    ) {
        let state = self.state.clone();
        let name = name.to_os_string();
        self.runtime.spawn(async move {
            match state.mkdir(parent, &name).await {
                Ok((ttl, attr)) => reply.entry(&ttl, &attr, Generation(0)),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn unlink(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let state = self.state.clone();
        let name = name.to_os_string();
        self.runtime.spawn(async move {
            match state.unlink(parent, &name).await {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn rmdir(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let state = self.state.clone();
        let name = name.to_os_string();
        self.runtime.spawn(async move {
            match state.rmdir(parent, &name).await {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn rename(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let state = self.state.clone();
        let name = name.to_os_string();
        let newname = newname.to_os_string();
        self.runtime.spawn(async move {
            match state
                .rename(parent, &name, newparent, &newname, flags)
                .await
            {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn symlink(&self, _: &Request, _: INodeNo, _: &OsStr, _: &Path, _: Owner, reply: ReplyEntry) {
        reply.error(Errno::ENOTSUP);
    }

    fn link(&self, _: &Request, _: INodeNo, _: INodeNo, _: &OsStr, reply: ReplyEntry) {
        reply.error(Errno::ENOTSUP);
    }

    fn setxattr(
        &self,
        _: &Request,
        _: INodeNo,
        _: &OsStr,
        _: &[u8],
        _: i32,
        _: u32,
        reply: ReplyEmpty,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn getxattr(&self, _: &Request, _: INodeNo, _: &OsStr, _: u32, reply: ReplyXattr) {
        reply.error(Errno::ENOTSUP);
    }

    fn listxattr(&self, _: &Request, _: INodeNo, _: u32, reply: ReplyXattr) {
        reply.error(Errno::ENOTSUP);
    }

    fn removexattr(&self, _: &Request, _: INodeNo, _: &OsStr, reply: ReplyEmpty) {
        reply.error(Errno::ENOTSUP);
    }

    fn opendir(&self, _: &Request, inode: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.directory(inode).await {
                Ok(handle) => reply.opened(handle, FopenFlags::empty()),
                Err(error) => reply.error(error.errno()),
            }
        });
    }

    fn readdir(
        &self,
        _: &Request,
        _: INodeNo,
        handle: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let listing = self.state.dirs.lock().unwrap().get(&handle).cloned();
        let Some(listing) = listing else {
            reply.error(Errno::EBADF);
            return;
        };
        for (index, (inode, kind, name)) in listing.iter().enumerate().skip(offset as usize) {
            if reply.add(*inode, index as u64 + 1, *kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _: &Request,
        _: INodeNo,
        handle: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.state.dirs.lock().unwrap().remove(&handle);
        reply.ok();
    }
}

fn read_file(file: &File, offset: u64, size: u32) -> Result<Vec<u8>, IoError> {
    let mut bytes = vec![0; size as usize];
    let mut total = 0;
    while total < bytes.len() {
        match file.read_at(&mut bytes[total..], offset.saturating_add(total as u64)) {
            Ok(0) => break,
            Ok(count) => total += count,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    bytes.truncate(total);
    Ok(bytes)
}

fn write_all_at(file: &File, bytes: &[u8], mut offset: u64) -> Result<(), IoError> {
    let mut remaining = bytes;
    while !remaining.is_empty() {
        match file.write_at(remaining, offset) {
            Ok(0) => return Err(IoError::new(ErrorKind::WriteZero, "short write")),
            Ok(count) => {
                remaining = &remaining[count..];
                offset = offset.saturating_add(count as u64);
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
