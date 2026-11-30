use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Error as IoError, ErrorKind};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, Weak};
use std::thread::Builder as ThreadBuilder;
use std::time::Duration;

use drive_sdk::{DriveEvent, EventKind, Node, NodeKind, Revision};
use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    InitFlags, KernelConfig, LockOwner, MountOption, Notifier, OpenAccMode, OpenFlags, ReplyAttr,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, Request, Session,
    SessionUnmounter,
};
use rustix::process::{getegid, geteuid};
use tokio::runtime::Handle;
use tokio::select;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::oneshot::{Receiver, channel};
use tokio::task::{JoinHandle, spawn, spawn_blocking};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tracing::{debug, warn};

use crate::tree::{Changes, Tree, folder};
use crate::{Cache, Drive, Error};

const TTL: Duration = Duration::from_secs(30);
const EVICTION_INTERVAL: Duration = Duration::from_secs(30);
const UNMOUNT_GRACE: Duration = Duration::from_secs(2);
/// Each failed poll doubles the wait, up to this many times.
const MAX_POLL_DOUBLINGS: u32 = 4;

type Directory = Vec<(INodeNo, FileType, String)>;

struct State {
    drive: Arc<dyn Drive>,
    cache: Arc<Cache>,
    tree: Mutex<Tree>,
    loading: Mutex<HashMap<INodeNo, Weak<AsyncMutex<()>>>>,
    files: Mutex<HashMap<FileHandle, OpenFile>>,
    dirs: Mutex<HashMap<FileHandle, Arc<Directory>>>,
    /// Real sizes of downloaded revisions which were listed without one.
    sizes: Mutex<HashMap<String, u64>>,
    next_handle: AtomicU64,
    uid: u32,
    gid: u32,
}

#[derive(Clone)]
struct OpenFile {
    file: Arc<File>,
    attr: FileAttr,
}

struct ReadOnly {
    runtime: Handle,
    state: Arc<State>,
}

/// A mounted folder and its background work.
///
/// Dropping it unmounts the folder.
pub struct Mount {
    session: Receiver<Result<(), IoError>>,
    unmounter: SessionUnmounter,
    events: JoinHandle<Result<(), Error>>,
    eviction: JoinHandle<()>,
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
    /// The folder is detached at once. The kernel connection then gets a short
    /// time to finish; anything still open fails when the process exits.
    pub async fn stop(mut self) -> Result<(), Error> {
        self.events.abort();
        self.eviction.abort();
        self.unmounter.unmount()?;
        match timeout(UNMOUNT_GRACE, &mut self.session).await {
            Ok(result) => result.map_err(IoError::other)??,
            Err(_) => warn!("files from the mount are still open"),
        }
        Ok(())
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        self.events.abort();
        self.eviction.abort();
        if let Err(error) = self.unmounter.unmount() {
            warn!(%error, "could not unmount drive-mount");
        }
    }
}

/// Mount a read-only view of My Files and keep it current through Drive events.
///
/// The folder behaves like any other, and changes made elsewhere appear in it.
///
/// The position in the change feed is taken before the folder is served, so no
/// listing can be older than it.
pub async fn mount(
    mount_point: &Path,
    drive: Arc<dyn Drive>,
    root: Node,
    cache: Arc<Cache>,
    event_interval: Duration,
) -> Result<Mount, Error> {
    let scope = root.event_scope.clone();
    let cursor = drive
        .events(&scope, None)
        .await?
        .into_iter()
        .rev()
        .find_map(|event| event.cursor);
    let state = Arc::new(State::new(drive, root, cache.clone()));
    let filesystem = ReadOnly {
        runtime: Handle::current(),
        state: state.clone(),
    };
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::RO,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::FSName("drive-mount".into()),
        MountOption::Subtype("drive-mount".into()),
    ];
    let mut session = Session::new(filesystem, mount_point, &config)?;
    let notifier = session.notifier();
    let unmounter = session.unmount_callable();
    // A plain thread, so that a file left open cannot delay the runtime's exit.
    let (finished, session_result) = channel();
    ThreadBuilder::new()
        .name("drive-mount-fuse".into())
        .spawn(move || {
            let _ = finished.send(session.run());
        })?;
    let events = spawn(poll_events(state, notifier, scope, cursor, event_interval));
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
    })
}

impl State {
    fn new(drive: Arc<dyn Drive>, root: Node, cache: Arc<Cache>) -> Self {
        Self {
            drive,
            cache,
            tree: Mutex::new(Tree::new(root)),
            loading: Mutex::default(),
            files: Mutex::default(),
            dirs: Mutex::default(),
            sizes: Mutex::default(),
            next_handle: AtomicU64::new(1),
            uid: geteuid().as_raw(),
            gid: getegid().as_raw(),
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
    /// A file listed without a size shows the larger size it has on Proton until
    /// it is downloaded, so the kernel has to keep asking.
    fn ttl(&self, node: &Node) -> Duration {
        match &node.kind {
            NodeKind::File(revision) if self.known_size(revision).is_none() => Duration::ZERO,
            _ => TTL,
        }
    }

    fn attr(&self, inode: INodeNo, node: &Node) -> FileAttr {
        let (kind, size, modified, perm, links) = match &node.kind {
            NodeKind::Folder => (FileType::Directory, 0, node.created, 0o555, 2),
            NodeKind::File(revision) => (
                FileType::RegularFile,
                self.known_size(revision).unwrap_or(revision.storage_size),
                revision.modified.unwrap_or(node.created),
                0o444,
                1,
            ),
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

    async fn open(&self, inode: INodeNo) -> Result<FileHandle, Error> {
        let node = self
            .tree
            .lock()
            .unwrap()
            .nodes
            .get(&inode)
            .cloned()
            .ok_or(Error::Missing)?;
        let NodeKind::File(revision) = &node.kind else {
            return Err(Error::IsDirectory);
        };
        let file = self.cache.acquire(self.drive.as_ref(), revision).await?;
        if revision.claimed_size.is_none() {
            let size = file.metadata()?.len();
            self.sizes.lock().unwrap().insert(revision.id.clone(), size);
        }
        let handle = FileHandle(self.next_handle.fetch_add(1, Relaxed));
        self.files.lock().unwrap().insert(
            handle,
            OpenFile {
                file,
                attr: self.attr(inode, &node),
            },
        );
        Ok(handle)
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
                entries.push((*inode, self.attr(*inode, node).kind, name.clone()));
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
        Ok((self.ttl(node), self.attr(*inode, node)))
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
                    // A listing which started before the event must not
                    // publish a snapshot from before this update.
                    tree.generation += 1;
                    tree.interested(&id, parent.as_deref())
                };
                if !interested {
                    return Ok(Changes::default());
                }
                let node = self.drive.node(&id).await?;
                let mut tree = self.tree.lock().unwrap();
                Ok(match node {
                    Some(node) => tree.upsert(node),
                    None => tree.remove(&id),
                })
            }
            EventKind::Updated {
                id, trashed: true, ..
            }
            | EventKind::Deleted { id } => Ok(self.tree.lock().unwrap().remove(&id)),
            EventKind::ContinuityLost => Ok(self.tree.lock().unwrap().clear()),
            EventKind::ScopeAccessLost => Err(Error::ScopeAccessLost),
            EventKind::CursorAdvanced | EventKind::Other => Ok(Changes::default()),
        }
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

fn invalidate(notifier: &Notifier, changes: Changes) {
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

impl Filesystem for ReadOnly {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> Result<(), IoError> {
        let _ = config.add_capabilities(InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP);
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
        if let Some(file) = file
            && let Some(file) = self.state.files.lock().unwrap().get(&file)
        {
            reply.attr(&TTL, &file.attr);
            return;
        }
        let tree = self.state.tree.lock().unwrap();
        match tree.nodes.get(&inode) {
            Some(node) => reply.attr(&self.state.ttl(node), &self.state.attr(inode, node)),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn open(&self, _: &Request, inode: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        if flags.acc_mode() != OpenAccMode::O_RDONLY {
            reply.error(Errno::EROFS);
            return;
        }
        let state = self.state.clone();
        self.runtime.spawn(async move {
            match state.open(inode).await {
                Ok(handle) => {
                    // Two open handles can represent different revisions of
                    // the same inode. Each must read from its own cached file.
                    reply.opened(handle, FopenFlags::FOPEN_DIRECT_IO);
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
        let file = self.state.files.lock().unwrap().get(&handle).cloned();
        let Some(file) = file else {
            reply.error(Errno::EBADF);
            return;
        };
        self.runtime
            .spawn_blocking(move || match read_file(&file.file, offset, size) {
                Ok(bytes) => reply.data(&bytes),
                Err(error) => reply.error(Error::Io(error).errno()),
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
        self.state.files.lock().unwrap().remove(&handle);
        reply.ok();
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

#[cfg(test)]
mod tests;
