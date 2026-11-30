use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use drive_mount::Drive;
use drive_sdk::{DriveEvent, Error, EventKind, Node, NodeKind, Revision};
use tokio::fs::write;
use tokio::time::sleep;

#[derive(Default)]
pub struct FakeDrive {
    pub nodes: Mutex<BTreeMap<String, Node>>,
    history: Mutex<Vec<DriveEvent>>,
    pub downloads: AtomicUsize,
    pub fail_once: AtomicUsize,
}

impl FakeDrive {
    pub fn put(&self, node: Node) {
        self.nodes.lock().unwrap().insert(node.id.clone(), node);
    }

    pub fn record(&self, kind: EventKind) {
        let mut history = self.history.lock().unwrap();
        let cursor = (history.len() + 1).to_string();
        history.push(DriveEvent {
            cursor: Some(cursor),
            kind,
        });
    }
}

#[async_trait]
impl Drive for FakeDrive {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, Error> {
        Ok(self
            .nodes
            .lock()
            .unwrap()
            .values()
            .filter(|node| node.parent.as_deref() == Some(folder))
            .cloned()
            .collect())
    }

    async fn node(&self, id: &str) -> Result<Option<Node>, Error> {
        Ok(self.nodes.lock().unwrap().get(id).cloned())
    }

    async fn events(&self, _: &str, cursor: Option<&str>) -> Result<Vec<DriveEvent>, Error> {
        let history = self.history.lock().unwrap();
        // Without a position the library only reports where the feed is now.
        let Some(cursor) = cursor else {
            return Ok(vec![DriveEvent {
                cursor: Some(history.len().to_string()),
                kind: EventKind::CursorAdvanced,
            }]);
        };
        let cursor = cursor.parse().unwrap_or_default();
        Ok(history.iter().skip(cursor).cloned().collect())
    }

    async fn download(&self, revision: &str, path: &Path) -> Result<(), Error> {
        self.downloads.fetch_add(1, Relaxed);
        sleep(Duration::from_millis(20)).await;
        if self.fail_once.swap(0, Relaxed) > 0 {
            return Err(Error::Verification("refused by the test".into()));
        }
        write(path, revision.as_bytes())
            .await
            .map_err(|_| Error::InvalidPath)?;
        Ok(())
    }
}

pub fn root() -> Node {
    Node {
        id: "root".into(),
        parent: None,
        name: Some("My Files".into()),
        event_scope: "drive".into(),
        created: UNIX_EPOCH,
        trashed: false,
        kind: NodeKind::Folder,
    }
}

pub fn file(id: &str, name: &str, revision: &str) -> Node {
    Node {
        id: id.into(),
        parent: Some("root".into()),
        name: Some(name.into()),
        event_scope: "drive".into(),
        created: UNIX_EPOCH,
        trashed: false,
        kind: NodeKind::File(revision_data(revision)),
    }
}

pub fn revision_data(id: &str) -> Revision {
    Revision {
        id: id.into(),
        claimed_size: Some(id.len() as u64),
        storage_size: id.len() as u64 + 30,
        modified: None,
    }
}
