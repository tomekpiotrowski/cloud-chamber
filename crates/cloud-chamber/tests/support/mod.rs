#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use cloud_chamber::Drive;
use drive_sdk::{DriveEvent, Error, EventKind, Node, NodeKind, Revision, Uploaded};
use tokio::fs::{read, write};
use tokio::sync::Notify;
use tokio::time::sleep;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadRecord {
    pub parent: String,
    pub name: String,
    pub media_type: String,
    pub contents: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevisionRecord {
    pub node: String,
    pub base_revision: String,
    pub new_revision: String,
    pub contents: Vec<u8>,
}

/// Optional gate to pause an in-flight upload until a test releases it.
pub struct UploadGate {
    pub started: Notify,
    pub release: Notify,
    armed: AtomicBool,
}

impl UploadGate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Notify::new(),
            release: Notify::new(),
            armed: AtomicBool::new(true),
        })
    }

    pub fn disarm(&self) {
        self.armed.store(false, Relaxed);
        self.release.notify_waiters();
    }
}

#[derive(Default)]
pub struct FakeDrive {
    pub nodes: Mutex<BTreeMap<String, Node>>,
    pub contents: Mutex<BTreeMap<String, Vec<u8>>>,
    history: Mutex<Vec<DriveEvent>>,
    next_id: AtomicUsize,
    pub downloads: AtomicUsize,
    pub fail_once: AtomicUsize,
    pub offline: AtomicBool,
    pub fail_name_exists_once: AtomicBool,
    pub fail_revision_conflict_once: AtomicBool,
    pub fail_parent_missing_once: AtomicBool,
    pub fail_move_once: AtomicBool,
    pub allow_upload_on_trashed: AtomicBool,
    pub uploads: Mutex<Vec<UploadRecord>>,
    pub revisions: Mutex<Vec<RevisionRecord>>,
    pub node_lookups: Mutex<Vec<String>>,
    pub unreadable_nodes: Mutex<Vec<String>>,
    pub upload_gate: Mutex<Option<Arc<UploadGate>>>,
    pub node_gate: Mutex<Option<Arc<UploadGate>>>,
    pub stale_node_after_upload: Mutex<Option<Node>>,
    stale_node_once: Mutex<Option<Node>>,
}

impl FakeDrive {
    pub fn put(&self, node: Node) {
        self.nodes.lock().unwrap().insert(node.id.clone(), node);
    }

    pub fn set_upload_gate(&self, gate: Arc<UploadGate>) {
        *self.upload_gate.lock().unwrap() = Some(gate);
    }

    pub fn set_node_gate(&self, gate: Arc<UploadGate>) {
        *self.node_gate.lock().unwrap() = Some(gate);
    }

    pub fn set_stale_node_after_upload(&self, node: Node) {
        *self.stale_node_after_upload.lock().unwrap() = Some(node);
    }

    pub fn trash_remote(&self, id: &str) {
        if let Some(node) = self.nodes.lock().unwrap().get_mut(id) {
            node.trashed = true;
        }
    }

    pub fn put_with_contents(&self, mut node: Node, data: &[u8]) {
        if let NodeKind::File(revision) = &mut node.kind {
            revision.claimed_size = Some(data.len() as u64);
            revision.storage_size = data.len() as u64 + 30;
            self.contents
                .lock()
                .unwrap()
                .insert(revision.id.clone(), data.to_vec());
        }
        self.put(node);
    }

    pub fn record(&self, kind: EventKind) {
        let mut history = self.history.lock().unwrap();
        let cursor = (history.len() + 1).to_string();
        history.push(DriveEvent {
            cursor: Some(cursor),
            kind,
        });
    }

    pub fn bytes_of(&self, node_id: &str) -> Option<Vec<u8>> {
        let node = self.nodes.lock().unwrap().get(node_id)?.clone();
        let NodeKind::File(revision) = node.kind else {
            return None;
        };
        let contents = self.contents.lock().unwrap();
        Some(
            contents
                .get(&revision.id)
                .cloned()
                .unwrap_or_else(|| revision.id.into_bytes()),
        )
    }

    pub fn find_by_name(&self, parent: &str, name: &str) -> Option<Node> {
        self.nodes
            .lock()
            .unwrap()
            .values()
            .find(|node| {
                !node.trashed
                    && node.parent.as_deref() == Some(parent)
                    && node.name.as_deref() == Some(name)
            })
            .cloned()
    }

    fn check_online(&self) -> Result<(), Error> {
        if self.offline.load(Relaxed) {
            return Err(Error::Network("offline in test".into()));
        }
        Ok(())
    }

    fn parent_exists(nodes: &BTreeMap<String, Node>, parent: &str) -> bool {
        if parent == "root" {
            return true;
        }
        nodes
            .get(parent)
            .is_some_and(|node| !node.trashed && matches!(node.kind, NodeKind::Folder))
    }

    fn has_child_named(
        nodes: &BTreeMap<String, Node>,
        parent: &str,
        name: &str,
        ignore_id: Option<&str>,
    ) -> bool {
        nodes.values().any(|node| {
            !node.trashed
                && ignore_id != Some(node.id.as_str())
                && node.parent.as_deref() == Some(parent)
                && node.name.as_deref() == Some(name)
        })
    }

    async fn maybe_pause_upload(&self) {
        let gate = self.upload_gate.lock().unwrap().clone();
        if let Some(gate) = gate
            && gate.armed.swap(false, Relaxed)
        {
            gate.started.notify_waiters();
            gate.release.notified().await;
        }
    }
    async fn maybe_pause_node(&self) {
        let gate = self.node_gate.lock().unwrap().clone();
        if let Some(gate) = gate
            && gate.armed.swap(false, Relaxed)
        {
            gate.started.notify_waiters();
            gate.release.notified().await;
        }
    }
}

#[async_trait]
impl Drive for FakeDrive {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, Error> {
        self.check_online()?;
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
        self.check_online()?;
        self.node_lookups.lock().unwrap().push(id.to_owned());
        self.maybe_pause_node().await;
        if self
            .unreadable_nodes
            .lock()
            .unwrap()
            .iter()
            .any(|item| item == id)
        {
            return Ok(None);
        }
        let stale = {
            let mut slot = self.stale_node_once.lock().unwrap();
            if slot.as_ref().is_some_and(|node| node.id == id) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(node) = stale {
            return Ok(Some(node));
        }
        Ok(self.nodes.lock().unwrap().get(id).cloned())
    }

    async fn events(&self, _: &str, cursor: Option<&str>) -> Result<Vec<DriveEvent>, Error> {
        self.check_online()?;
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
        self.check_online()?;
        self.downloads.fetch_add(1, Relaxed);
        sleep(Duration::from_millis(20)).await;
        if self.fail_once.swap(0, Relaxed) > 0 {
            return Err(Error::Verification("refused by the test".into()));
        }
        let data = self
            .contents
            .lock()
            .unwrap()
            .get(revision)
            .cloned()
            .unwrap_or_else(|| revision.as_bytes().to_vec());
        write(path, data).await.map_err(|_| Error::InvalidPath)?;
        Ok(())
    }

    async fn upload_file(
        &self,
        parent: &str,
        name: &str,
        media_type: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, Error> {
        self.check_online()?;
        if name.is_empty() || name.len() > 255 {
            return Err(Error::InvalidName("invalid name".into()));
        }
        self.maybe_pause_upload().await;
        self.check_online()?;
        if self.fail_parent_missing_once.swap(false, Relaxed) {
            return Err(Error::ParentMissing);
        }
        if self.fail_name_exists_once.swap(false, Relaxed) {
            return Err(Error::NameExists);
        }
        let data = read(path).await.map_err(|_| Error::InvalidPath)?;
        let mut nodes = self.nodes.lock().unwrap();
        if !self.allow_upload_on_trashed.load(Relaxed) && !Self::parent_exists(&nodes, parent) {
            return Err(Error::ParentMissing);
        }
        if Self::has_child_named(&nodes, parent, name, None) {
            return Err(Error::NameExists);
        }
        let seq = self.next_id.fetch_add(1, Relaxed) + 1;
        let node_id = format!("node-{seq}");
        let rev_id = format!("rev-{seq}");
        let node = Node {
            id: node_id.clone(),
            parent: Some(parent.into()),
            name: Some(name.into()),
            event_scope: "drive".into(),
            created: modified.unwrap_or(UNIX_EPOCH),
            trashed: false,
            kind: NodeKind::File(Revision {
                id: rev_id.clone(),
                claimed_size: Some(size),
                storage_size: size + 30,
                modified,
            }),
        };
        nodes.insert(node_id.clone(), node);
        drop(nodes);
        self.contents
            .lock()
            .unwrap()
            .insert(rev_id.clone(), data.clone());
        self.uploads.lock().unwrap().push(UploadRecord {
            parent: parent.into(),
            name: name.into(),
            media_type: media_type.into(),
            contents: data,
        });
        Ok(Uploaded {
            node: node_id,
            revision: rev_id,
        })
    }

    async fn upload_revision(
        &self,
        current_revision: &str,
        size: u64,
        modified: Option<SystemTime>,
        path: &Path,
    ) -> Result<Uploaded, Error> {
        self.check_online()?;
        self.maybe_pause_upload().await;
        self.check_online()?;
        if self.fail_revision_conflict_once.swap(false, Relaxed) {
            return Err(Error::RevisionConflict);
        }
        let data = read(path).await.map_err(|_| Error::InvalidPath)?;
        let mut nodes = self.nodes.lock().unwrap();
        let allow_trashed = self.allow_upload_on_trashed.load(Relaxed);
        let target_id = nodes
            .values()
            .find(|node| {
                (allow_trashed || !node.trashed)
                    && matches!(&node.kind, NodeKind::File(rev) if rev.id == current_revision)
            })
            .map(|node| node.id.clone());
        let Some(node_id) = target_id else {
            return Err(Error::RevisionConflict);
        };
        let seq = self.next_id.fetch_add(1, Relaxed) + 1;
        let rev_id = format!("rev-{seq}");
        let node = nodes.get_mut(&node_id).unwrap();
        node.kind = NodeKind::File(Revision {
            id: rev_id.clone(),
            claimed_size: Some(size),
            storage_size: size + 30,
            modified,
        });
        drop(nodes);
        self.contents
            .lock()
            .unwrap()
            .insert(rev_id.clone(), data.clone());
        self.revisions.lock().unwrap().push(RevisionRecord {
            node: node_id.clone(),
            base_revision: current_revision.into(),
            new_revision: rev_id.clone(),
            contents: data,
        });
        if let Some(stale) = self.stale_node_after_upload.lock().unwrap().take() {
            *self.stale_node_once.lock().unwrap() = Some(stale);
        }
        Ok(Uploaded {
            node: node_id,
            revision: rev_id,
        })
    }

    async fn create_folder(&self, parent: &str, name: &str) -> Result<Node, Error> {
        self.check_online()?;
        if name.is_empty() || name.len() > 255 {
            return Err(Error::InvalidName("invalid name".into()));
        }
        let mut nodes = self.nodes.lock().unwrap();
        if !Self::parent_exists(&nodes, parent) {
            return Err(Error::ParentMissing);
        }
        if Self::has_child_named(&nodes, parent, name, None) {
            return Err(Error::NameExists);
        }
        let seq = self.next_id.fetch_add(1, Relaxed) + 1;
        let node = Node {
            id: format!("folder-{seq}"),
            parent: Some(parent.into()),
            name: Some(name.into()),
            event_scope: "drive".into(),
            created: SystemTime::now(),
            trashed: false,
            kind: NodeKind::Folder,
        };
        nodes.insert(node.id.clone(), node.clone());
        Ok(node)
    }

    async fn move_node(
        &self,
        node_id: &str,
        _current_parent: &str,
        _current_name: &str,
        target_parent: &str,
        target_name: &str,
    ) -> Result<(), Error> {
        self.check_online()?;
        if self.fail_move_once.swap(false, Relaxed) {
            return Err(Error::Network("move failed in test".into()));
        }
        if target_name.is_empty() || target_name.len() > 255 {
            return Err(Error::InvalidName("invalid name".into()));
        }
        let mut nodes = self.nodes.lock().unwrap();
        if !Self::parent_exists(&nodes, target_parent) {
            return Err(Error::ParentMissing);
        }
        if Self::has_child_named(&nodes, target_parent, target_name, Some(node_id)) {
            return Err(Error::NameExists);
        }
        let Some(node) = nodes.get_mut(node_id) else {
            return Err(Error::ParentMissing);
        };
        if node.trashed {
            return Err(Error::ParentMissing);
        }
        node.parent = Some(target_parent.into());
        node.name = Some(target_name.into());
        Ok(())
    }

    async fn trash(&self, node_id: &str) -> Result<(), Error> {
        self.check_online()?;
        let mut nodes = self.nodes.lock().unwrap();
        let Some(node) = nodes.get_mut(node_id) else {
            return Err(Error::ParentMissing);
        };
        node.trashed = true;
        Ok(())
    }

    async fn available_name(&self, parent: &str, name: &str) -> Result<String, Error> {
        self.check_online()?;
        let nodes = self.nodes.lock().unwrap();
        if !Self::parent_exists(&nodes, parent) {
            return Err(Error::ParentMissing);
        }
        if !Self::has_child_named(&nodes, parent, name, None) {
            return Ok(name.into());
        }
        let (stem, ext) = match name.rsplit_once('.') {
            Some((stem, ext)) if !stem.is_empty() && !ext.is_empty() => (stem, format!(".{ext}")),
            _ => (name, String::new()),
        };
        for index in 1..10_000 {
            let candidate = format!("{stem} ({index}){ext}");
            if !Self::has_child_named(&nodes, parent, &candidate, None) {
                return Ok(candidate);
            }
        }
        Err(Error::UnexpectedReply)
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

pub fn folder(id: &str, parent: &str, name: &str) -> Node {
    Node {
        id: id.into(),
        parent: Some(parent.into()),
        name: Some(name.into()),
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
