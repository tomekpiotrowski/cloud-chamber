use std::collections::BTreeMap;
use std::fs::write;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use drive_sdk::{DriveEvent, Error as DriveError, EventKind, Node, NodeKind, Revision, Uploaded};
use fuser::{FileAttr, FileType, INodeNo, OpenFlags};
use lets_expect::lets_expect;
use libc::O_RDONLY;
use tempfile::{TempDir, tempdir};

use super::{MountOptions, State, TTL, poll_delay};
use crate::tree::Changes;
use crate::uploads::Queue;
use crate::{Cache, Drive, Error};

#[derive(Default)]
struct StubDrive {
    nodes: Mutex<BTreeMap<String, Node>>,
    offline: AtomicBool,
}

#[async_trait]
impl Drive for StubDrive {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, DriveError> {
        Ok(self
            .nodes
            .lock()
            .unwrap()
            .values()
            .filter(|node| node.parent.as_deref() == Some(folder))
            .cloned()
            .collect())
    }

    async fn node(&self, id: &str) -> Result<Option<Node>, DriveError> {
        if self.offline.load(Relaxed) {
            return Err(DriveError::Cancelled);
        }
        Ok(self.nodes.lock().unwrap().get(id).cloned())
    }

    async fn events(&self, _: &str, _: Option<&str>) -> Result<Vec<DriveEvent>, DriveError> {
        Ok(Vec::new())
    }

    async fn download(&self, revision: &str, path: &Path) -> Result<(), DriveError> {
        write(path, revision).map_err(|_| DriveError::InvalidPath)
    }

    async fn upload_file(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: u64,
        _: Option<SystemTime>,
        _: &Path,
    ) -> Result<Uploaded, DriveError> {
        Err(DriveError::Cancelled)
    }

    async fn upload_revision(
        &self,
        _: &str,
        _: u64,
        _: Option<SystemTime>,
        _: &Path,
    ) -> Result<Uploaded, DriveError> {
        Err(DriveError::Cancelled)
    }

    async fn create_folder(&self, _: &str, _: &str) -> Result<Node, DriveError> {
        Err(DriveError::Cancelled)
    }

    async fn move_node(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<(), DriveError> {
        Err(DriveError::Cancelled)
    }

    async fn trash(&self, _: &str) -> Result<(), DriveError> {
        Err(DriveError::Cancelled)
    }

    async fn available_name(&self, _: &str, name: &str) -> Result<String, DriveError> {
        Ok(name.into())
    }
}

struct Fixture {
    state: State,
    drive: Arc<StubDrive>,
    _cache: TempDir,
}

fn node(id: &str, parent: &str, name: &str, kind: NodeKind) -> Node {
    Node {
        id: id.into(),
        parent: Some(parent.into()),
        name: Some(name.into()),
        event_scope: "scope".into(),
        created: at(10),
        trashed: false,
        kind,
    }
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

fn file(claimed_size: Option<u64>, modified: Option<SystemTime>) -> Node {
    let revision = Revision {
        id: "revision".into(),
        claimed_size,
        storage_size: 700,
        modified,
    };
    node("file", "root", "file", NodeKind::File(revision))
}

fn child(name: &str) -> Node {
    node("child", "root", name, NodeKind::Folder)
}

/// A drive whose root, listed already, holds one folder called `Before`.
async fn listed() -> Fixture {
    let cache = tempdir().unwrap();
    let drive = Arc::new(StubDrive::default());
    drive
        .nodes
        .lock()
        .unwrap()
        .insert("child".into(), child("Before"));
    let mut root = node("root", "", "My Files", NodeKind::Folder);
    root.parent = None;
    let (queue, recovered) = Queue::open(cache.path().join("uploads")).unwrap();
    let state = State::new(
        drive.clone(),
        root,
        Arc::new(Cache::new(cache.path().join("files"), 100).unwrap()),
        Arc::new(queue),
        recovered,
        MountOptions::default(),
    )
    .unwrap();
    state.ensure_listing(INodeNo::ROOT).await.unwrap();
    Fixture {
        state,
        drive,
        _cache: cache,
    }
}

impl Fixture {
    fn names(&self) -> Vec<String> {
        let tree = self.state.tree.lock().unwrap();
        tree.listings
            .get(&INodeNo::ROOT)
            .map(|listing| listing.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// List one file, and report the inode it got.
    async fn list_file(&self, node: Node) -> INodeNo {
        let id = node.id.clone();
        self.drive.nodes.lock().unwrap().clear();
        self.drive.nodes.lock().unwrap().insert(id.clone(), node);
        self.state
            .apply_event(EventKind::ContinuityLost)
            .await
            .unwrap();
        self.state.ensure_listing(INodeNo::ROOT).await.unwrap();
        self.state.tree.lock().unwrap().inode(&id).unwrap()
    }

    /// The size and lifetime reported for a listed entry.
    fn reported(&self, inode: INodeNo) -> (u64, Duration) {
        let tree = self.state.tree.lock().unwrap();
        let node = &tree.nodes[&inode];
        (
            self.state.attr(&tree, inode, node).size,
            self.state.ttl(&tree, node),
        )
    }

    /// The size reported through an open file.
    async fn opened_size(&self, inode: INodeNo) -> u64 {
        let handle = self.state.open(inode, OpenFlags(O_RDONLY)).await.unwrap();
        self.state.files.lock().unwrap()[&handle].attr.size
    }

    fn rename(&self, name: &str) {
        self.drive
            .nodes
            .lock()
            .unwrap()
            .insert("child".into(), child(name));
    }
}

fn updated(trashed: bool) -> EventKind {
    EventKind::Updated {
        id: "child".into(),
        parent: Some("root".into()),
        trashed,
    }
}

fn event(cursor: Option<&str>, kind: EventKind) -> DriveEvent {
    DriveEvent {
        cursor: cursor.map(str::to_owned),
        kind,
    }
}

/// What happened on Proton since the root was listed.
#[derive(Clone, Copy)]
enum Remote {
    Unchanged,
    Renamed,
    Gone,
    Offline,
}

impl Fixture {
    fn happened(&self, remote: Remote) {
        match remote {
            Remote::Unchanged => {}
            Remote::Renamed => self.rename("After"),
            Remote::Gone => self.drive.nodes.lock().unwrap().clear(),
            Remote::Offline => self.drive.offline.store(true, Relaxed),
        }
    }
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// What applying one event led to.
struct Applied {
    result: Result<usize, Error>,
    names: Vec<String>,
}

async fn applying(kind: EventKind, remote: Remote) -> Applied {
    let fixture = listed().await;
    fixture.happened(remote);
    let result = fixture.state.apply_event(kind).await;
    Applied {
        result: result.map(|changes| changes.entries.len() + changes.inodes.len()),
        names: fixture.names(),
    }
}

/// What applying a batch of events led to.
struct Batch {
    result: Result<(), Error>,
    cursor: Option<String>,
    changed_entries: usize,
    names: Vec<String>,
}

async fn applying_batch(start: Option<&str>, events: Vec<DriveEvent>, remote: Remote) -> Batch {
    let fixture = listed().await;
    fixture.happened(remote);
    let mut cursor = start.map(str::to_owned);
    let mut changes = Changes::default();
    let result = fixture
        .state
        .apply_events(&mut cursor, events, &mut changes)
        .await;
    Batch {
        result,
        cursor,
        changed_entries: changes.entries.len(),
        names: fixture.names(),
    }
}

fn deleted() -> EventKind {
    EventKind::Deleted { id: "child".into() }
}

fn added(id: &str, parent: &str) -> EventKind {
    EventKind::Updated {
        id: id.into(),
        parent: Some(parent.into()),
        trashed: false,
    }
}

async fn attributes(node: Node) -> FileAttr {
    let fixture = listed().await;
    let tree = fixture.state.tree.lock().unwrap();
    fixture.state.attr(&tree, INodeNo(5), &node)
}

async fn lifetime(node: Node) -> Duration {
    let fixture = listed().await;
    let tree = fixture.state.tree.lock().unwrap();
    fixture.state.ttl(&tree, &node)
}

/// The size and lifetime of a listed file, before and after it is opened, with
/// the size seen through the open file.
async fn opening(node: Node) -> ((u64, Duration), u64, (u64, Duration)) {
    let fixture = listed().await;
    let inode = fixture.list_file(node).await;
    let before = fixture.reported(inode);
    let opened = fixture.opened_size(inode).await;
    (before, opened, fixture.reported(inode))
}

lets_expect! { #tokio_test
    expect(applying(kind, remote).await) as applying_an_event {
        let remote = Remote::Unchanged;

        when a_node_was_updated {
            let kind = updated(false);

            when(remote = Remote::Renamed) as it_has_a_new_name {
                to rename_it { have(names) equal(names(&["After"])) }
            }

            when(remote = Remote::Gone) as it_no_longer_exists {
                to remove_it { have(names) equal(names(&[])) }
            }

            when(remote = Remote::Offline) as it_cannot_be_fetched {
                to keep_the_current_listing {
                    have(result) match_pattern!(Err(Error::Drive(_))),
                    have(names) equal(names(&["Before"]))
                }
            }
        }

        when a_node_was_trashed {
            let kind = updated(true);
            let remote = Remote::Offline;

            to remove_it_without_fetching_it {
                have(result) match_pattern!(Ok(_)),
                have(names) equal(names(&[]))
            }
        }

        when a_node_was_deleted {
            let kind = deleted();

            to remove_it { have(names) equal(names(&[])) }
        }

        when something_changed_outside_the_listed_folders {
            let kind = added("other", "unlisted");
            let remote = Remote::Offline;

            to fetch_nothing {
                have(result) match_pattern!(Ok(0)),
                have(names) equal(names(&["Before"]))
            }
        }

        when changes_may_have_been_missed {
            let kind = EventKind::ContinuityLost;

            to forget_the_listing { have(names) equal(names(&[])) }
        }

        when access_was_lost {
            let kind = EventKind::ScopeAccessLost;

            to fail { have(result) match_pattern!(Err(Error::ScopeAccessLost)) }
        }

        when only_the_cursor_advanced {
            let kind = EventKind::CursorAdvanced;

            to change_nothing {
                have(result) match_pattern!(Ok(0)),
                have(names) equal(names(&["Before"]))
            }
        }

        when the_event_does_not_concern_the_tree {
            let kind = EventKind::Other;

            to change_nothing {
                have(result) match_pattern!(Ok(0)),
                have(names) equal(names(&["Before"]))
            }
        }
    }

    expect(applying_batch(start, events, remote).await) as applying_a_batch {
        let start = Some("1");
        let remote = Remote::Unchanged;

        when no_position_was_known {
            let start = None;
            let events = vec![event(Some("1"), EventKind::CursorAdvanced)];

            to forget_earlier_listings {
                have(cursor.as_deref()) equal(Some("1")),
                have(changed_entries) equal(1),
                have(names) equal(names(&[]))
            }
        }

        when a_later_cursor_arrives {
            let events = vec![event(Some("2"), EventKind::CursorAdvanced)];

            to move_on_and_keep_listings {
                have(cursor.as_deref()) equal(Some("2")),
                have(names) equal(names(&["Before"]))
            }
        }

        when an_event_has_no_cursor {
            let events = vec![event(None, EventKind::Other)];

            to keep_the_position { have(cursor.as_deref()) equal(Some("1")) }
        }

        when continuity_is_lost_without_a_cursor {
            let events = vec![event(None, EventKind::ContinuityLost)];

            to start_over { have(cursor.as_deref()) equal(None) }
        }

        when an_event_fails {
            let remote = Remote::Offline;
            let events = vec![
                event(Some("2"), deleted()),
                event(Some("3"), added("new", "root")),
                event(Some("4"), EventKind::CursorAdvanced),
            ];

            to stop_there_and_report_earlier_changes {
                have(result) match_pattern!(Err(Error::Drive(_))),
                have(cursor.as_deref()) equal(Some("2")),
                have(changed_entries) equal(1)
            }
        }
    }

    story losing_continuity_forgets_listings_until_they_are_opened_again {
        let fixture = listed().await;
        fixture.rename("After");
        fixture.state.apply_event(EventKind::ContinuityLost).await.unwrap();
        expect(fixture.names().is_empty()) to be_true

        fixture.state.ensure_listing(INodeNo::ROOT).await.unwrap();
        expect(fixture.names()) to equal(vec!["After".to_owned()])
    }

    expect(attributes(node).await) as the_attributes {
        when(node = child("folder")) as of_a_folder {
            to be_those_of_a_writable_folder {
                have(kind) equal(FileType::Directory),
                have(perm) equal(0o755),
                have(size) equal(0),
                have(mtime) equal(at(10))
            }
        }

        when(node = file(Some(600), Some(at(20)))) as of_a_file_with_claims {
            to report_its_claimed_size_and_time {
                have(kind) equal(FileType::RegularFile),
                have(perm) equal(0o644),
                have(size) equal(600),
                have(blocks) equal(2),
                have(mtime) equal(at(20)),
                have(crtime) equal(at(10))
            }
        }

        when(node = file(None, None)) as of_a_file_without_claims {
            to use_the_storage_size_and_creation_time {
                have(size) equal(700),
                have(mtime) equal(at(10))
            }
        }
    }

    expect(lifetime(child("folder")).await) as how_long_the_kernel_keeps_a_folder {
        to equal(TTL)
    }

    expect(opening(node).await) as opening_a_file {
        when(node = file(None, None)) as it_was_listed_without_a_size {
            to report_the_real_size_afterwards { equal(((700, Duration::ZERO), 8, (8, TTL))) }
        }

        when(node = file(Some(8), None)) as it_was_listed_with_a_size {
            to keep_reporting_it { equal(((8, TTL), 8, (8, TTL))) }
        }
    }

    expect(poll_delay(Duration::from_secs(30), failures)) as the_wait_before_the_next_poll {
        when(failures = 0) as the_last_poll_worked to equal(Duration::from_secs(30))
        when(failures = 1) as one_poll_failed to equal(Duration::from_secs(60))
        when(failures = 4) as four_polls_failed to equal(Duration::from_secs(480))
        when(failures = u32::MAX) as very_many_polls_failed to equal(Duration::from_secs(480))
    }
}
