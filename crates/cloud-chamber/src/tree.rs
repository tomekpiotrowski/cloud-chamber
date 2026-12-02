use std::collections::{BTreeMap, HashMap};
use std::time::SystemTime;

use drive_sdk::{Node, NodeKind, Revision};
use fuser::INodeNo;
use tracing::debug;

pub(crate) type Listing = BTreeMap<String, INodeNo>;

const LOCAL_PREFIX: &str = "local:";

/// Build the synthetic node identifier for a local-only queued file.
pub(crate) fn local_id(queue_id: &str) -> String {
    format!("{LOCAL_PREFIX}{queue_id}")
}

/// Whether a node identifier belongs to a file that exists only in the upload queue.
pub(crate) fn is_local_id(id: &str) -> bool {
    id.starts_with(LOCAL_PREFIX)
}

/// Local size and modification time overriding a node's remote attributes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LocalAttrs {
    pub size: u64,
    pub modified: SystemTime,
}

/// Destination parent and name overriding a node's remote location while a
/// background rename is still queued.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingMove {
    pub parent: String,
    pub name: String,
}

/// The folders and files seen so far, with their inode numbers.
///
/// The kernel refers to entries by number, which must survive renames, moves,
/// and binding a local queued file to its uploaded Proton node.
pub(crate) struct Tree {
    pub generation: u64,
    next_inode: u64,
    pub nodes: HashMap<INodeNo, Node>,
    inodes: HashMap<String, INodeNo>,
    pub listings: HashMap<INodeNo, Listing>,
    pub pending: HashMap<String, LocalAttrs>,
    pub pending_moves: HashMap<String, PendingMove>,
}

#[derive(Default)]
pub(crate) struct Changes {
    pub entries: Vec<(INodeNo, String)>,
    pub inodes: Vec<INodeNo>,
}

impl Changes {
    pub fn extend(&mut self, other: Self) {
        self.entries.extend(other.entries);
        self.inodes.extend(other.inodes);
    }
}

impl Tree {
    pub fn new(root: Node) -> Self {
        let inodes = HashMap::from([(root.id.clone(), INodeNo::ROOT)]);
        let nodes = HashMap::from([(INodeNo::ROOT, root)]);
        Self {
            generation: 0,
            next_inode: 2,
            nodes,
            inodes,
            listings: HashMap::new(),
            pending: HashMap::new(),
            pending_moves: HashMap::new(),
        }
    }

    pub fn inode(&self, id: &str) -> Option<INodeNo> {
        self.inodes.get(id).copied()
    }

    pub fn pending_attrs(&self, id: &str) -> Option<LocalAttrs> {
        self.pending.get(id).copied()
    }

    pub fn set_pending_attrs(&mut self, id: &str, size: u64, modified: SystemTime) {
        self.pending
            .insert(id.to_owned(), LocalAttrs { size, modified });
    }

    pub fn clear_pending_attrs(&mut self, id: &str) {
        self.pending.remove(id);
    }

    pub fn set_pending_move(&mut self, id: &str, parent: &str, name: &str) {
        self.pending_moves.insert(
            id.to_owned(),
            PendingMove {
                parent: parent.to_owned(),
                name: name.to_owned(),
            },
        );
    }

    pub fn clear_pending_move(&mut self, id: &str) {
        self.pending_moves.remove(id);
    }

    fn apply_pending_move(&self, node: &mut Node) {
        if let Some(target) = self.pending_moves.get(&node.id) {
            node.parent = Some(target.parent.clone());
            node.name = Some(target.name.clone());
        }
    }

    /// Register a recovered `Target::Move` node at its intended destination.
    ///
    /// Keeps the renamed file visible under its target folder and name after a
    /// restart even before the background move finishes or while offline.
    pub fn insert_pending_move(
        &mut self,
        node_id: &str,
        base_revision: &str,
        parent_id: &str,
        name: &str,
        attrs: LocalAttrs,
    ) {
        self.set_pending_move(node_id, parent_id, name);
        let node = Node {
            id: node_id.to_owned(),
            parent: Some(parent_id.to_owned()),
            name: Some(name.to_owned()),
            event_scope: String::new(),
            created: attrs.modified,
            trashed: false,
            kind: NodeKind::File(Revision {
                id: base_revision.to_owned(),
                claimed_size: Some(attrs.size),
                storage_size: attrs.size,
                modified: Some(attrs.modified),
            }),
        };
        let inode = self.remember(node);
        if let Some(parent_inode) = self.inode(parent_id)
            && let Some(listing) = self.listings.get_mut(&parent_inode)
        {
            listing.insert(name.to_owned(), inode);
        }
    }

    fn remember(&mut self, node: Node) -> INodeNo {
        let inode = *self.inodes.entry(node.id.clone()).or_insert_with(|| {
            let inode = INodeNo(self.next_inode);
            self.next_inode += 1;
            inode
        });
        self.nodes.insert(inode, node);
        inode
    }

    /// Insert a local-only queued file into the tree and its parent listing if loaded.
    ///
    /// Local entries receive an inode immediately so the kernel can read, write,
    /// and stat them before they reach Proton Drive.
    pub fn insert_local(
        &mut self,
        queue_id: &str,
        parent_id: &str,
        name: &str,
        size: u64,
        modified: SystemTime,
    ) -> (INodeNo, Changes) {
        let id = local_id(queue_id);
        let node = Node {
            id: id.clone(),
            parent: Some(parent_id.to_owned()),
            name: Some(name.to_owned()),
            event_scope: String::new(),
            created: modified,
            trashed: false,
            kind: NodeKind::File(Revision {
                id: id.clone(),
                claimed_size: Some(size),
                storage_size: size,
                modified: Some(modified),
            }),
        };
        let inode = self.remember(node);
        self.set_pending_attrs(&id, size, modified);
        self.generation += 1;
        let mut changes = Changes {
            entries: Vec::new(),
            inodes: vec![inode],
        };
        if let Some(parent_inode) = self.inode(parent_id)
            && let Some(listing) = self.listings.get_mut(&parent_inode)
        {
            listing.insert(name.to_owned(), inode);
            changes.entries.push((parent_inode, name.to_owned()));
        }
        (inode, changes)
    }

    /// Bind a local queued entry to its newly uploaded Proton node, preserving its inode.
    ///
    /// If Proton's event feed already delivered the uploaded node under another
    /// inode before this call ran, the duplicate inode is folded back into the
    /// local entry's inode.
    pub fn bind(&mut self, local_node_id: &str, node: Node) -> Changes {
        self.pending.remove(local_node_id);
        self.pending.remove(&node.id);
        let Some(inode) = self.inodes.remove(local_node_id) else {
            return self.upsert(node);
        };
        let mut changes = Changes::default();
        if let Some(existing_inode) = self.inodes.remove(&node.id)
            && existing_inode != inode
        {
            if let Some(existing) = self.nodes.remove(&existing_inode)
                && let Some((parent, name)) = self.location(&existing)
                && let Some(listing) = self.listings.get_mut(&parent)
                && listing.get(&name) == Some(&existing_inode)
            {
                listing.remove(&name);
                changes.entries.push((parent, name));
            }
            changes.inodes.push(existing_inode);
        }
        let old = self
            .nodes
            .get(&inode)
            .and_then(|old_node| self.location(old_node));
        let new = self.location(&node);
        self.inodes.insert(node.id.clone(), inode);
        self.nodes.insert(inode, node);
        self.generation += 1;
        changes.inodes.push(inode);

        if let Some((parent, name)) = old
            && let Some(listing) = self.listings.get_mut(&parent)
            && listing.get(&name) == Some(&inode)
        {
            listing.remove(&name);
            changes.entries.push((parent, name));
        }
        if let Some((parent, name)) = new
            && let Some(listing) = self.listings.get_mut(&parent)
        {
            listing.insert(name.clone(), inode);
            if !changes.entries.contains(&(parent, name.clone())) {
                changes.entries.push((parent, name));
            }
        }
        changes
    }

    /// Move or rename an entry in the tree without changing its inode.
    pub fn move_entry(&mut self, id: &str, target_parent: &str, target_name: &str) -> Changes {
        let Some(inode) = self.inode(id) else {
            return Changes::default();
        };
        let Some(mut node) = self.nodes.get(&inode).cloned() else {
            return Changes::default();
        };
        node.parent = Some(target_parent.to_owned());
        node.name = Some(target_name.to_owned());
        self.upsert(node)
    }

    pub fn replace_listing(&mut self, parent: INodeNo, children: Vec<Node>) {
        let mut listing = Listing::new();
        let parent_id = self.nodes[&parent].id.clone();
        for mut node in children {
            let has_pending_move = self.pending_moves.contains_key(&node.id);
            if !node.trashed {
                self.apply_pending_move(&mut node);
            }
            if node.parent.as_deref() == Some(&parent_id)
                && let Some(name) = visible_name(&node)
            {
                let name = name.to_owned();
                let inode = self.remember(node);
                listing.insert(name, inode);
            } else if has_pending_move && !node.trashed && visible_name(&node).is_some() {
                // Refresh metadata for a node queued to move elsewhere without
                // reintroducing it into its old folder's listing.
                self.remember(node);
            }
        }
        // Keep local-only entries and pending move destinations in this folder
        // so a listing refresh never hides files waiting to upload or move.
        let pinned: Vec<(String, INodeNo)> = self
            .nodes
            .iter()
            .filter_map(|(&inode, node)| {
                if (is_local_id(&node.id) || self.pending_moves.contains_key(&node.id))
                    && node.parent.as_deref() == Some(parent_id.as_str())
                    && let Some(name) = visible_name(node)
                {
                    Some((name.to_owned(), inode))
                } else {
                    None
                }
            })
            .collect();
        for (name, inode) in pinned {
            listing.insert(name, inode);
        }
        self.listings.insert(parent, listing);
    }

    pub fn has_children(&self, folder_inode: INodeNo) -> bool {
        if self
            .listings
            .get(&folder_inode)
            .is_some_and(|listing| !listing.is_empty())
        {
            return true;
        }
        let Some(folder_node) = self.nodes.get(&folder_inode) else {
            return false;
        };
        self.nodes.values().any(|node| {
            (is_local_id(&node.id) || self.pending_moves.contains_key(&node.id))
                && node.parent.as_deref() == Some(folder_node.id.as_str())
        })
    }

    pub fn interested(&self, id: &str, parent: Option<&str>) -> bool {
        self.inode(id)
            .is_some_and(|inode| self.nodes.contains_key(&inode))
            || parent
                .and_then(|id| self.inode(id))
                .is_some_and(|inode| self.listings.contains_key(&inode))
    }

    fn location(&self, node: &Node) -> Option<(INodeNo, String)> {
        let parent = self.inode(node.parent.as_deref()?)?;
        Some((parent, visible_name(node)?.to_owned()))
    }

    pub fn upsert(&mut self, mut node: Node) -> Changes {
        if node.trashed {
            return self.remove(&node.id);
        }
        self.apply_pending_move(&mut node);
        if visible_name(&node).is_none() {
            return self.remove(&node.id);
        }
        let mut changes = Changes::default();
        let old = self
            .inode(&node.id)
            .and_then(|inode| self.nodes.get(&inode))
            .and_then(|node| self.location(node));
        let new = self.location(&node);
        let inode = self.remember(node);
        self.generation += 1;
        changes.inodes.push(inode);

        if let Some((parent, name)) = old
            && let Some(listing) = self.listings.get_mut(&parent)
            && listing.get(&name) == Some(&inode)
        {
            listing.remove(&name);
            changes.entries.push((parent, name));
        }
        if let Some((parent, name)) = new
            && let Some(listing) = self.listings.get_mut(&parent)
        {
            // Do not overwrite a local-only entry in the same slot with a remote one.
            let occupied_by_local = listing
                .get(&name)
                .and_then(|existing| self.nodes.get(existing))
                .is_some_and(|existing| {
                    is_local_id(&existing.id) && existing.id != self.nodes[&inode].id
                });
            if !occupied_by_local {
                listing.insert(name.clone(), inode);
            }
            if !changes.entries.contains(&(parent, name.clone())) {
                changes.entries.push((parent, name));
            }
        }
        changes
    }

    pub fn remove(&mut self, id: &str) -> Changes {
        self.remove_subtree(id).0
    }

    /// Remove `id` and any descendants from the tree, returning both kernel
    /// invalidations and every `(node_id, inode)` pair removed.
    pub fn remove_subtree(&mut self, id: &str) -> (Changes, Vec<(String, INodeNo)>) {
        self.generation += 1;
        let mut changes = Changes::default();
        let mut removed = Vec::new();
        if let Some(inode) = self.inode(id)
            && inode != INodeNo::ROOT
        {
            let mut entries = vec![inode];
            while let Some(inode) = entries.pop() {
                let Some(node) = self.nodes.remove(&inode) else {
                    continue;
                };
                self.pending.remove(&node.id);
                self.pending_moves.remove(&node.id);
                if is_local_id(&node.id) {
                    self.inodes.remove(&node.id);
                }
                removed.push((node.id.clone(), inode));
                changes.inodes.push(inode);
                if let Some((parent, name)) = self.location(&node) {
                    if let Some(listing) = self.listings.get_mut(&parent)
                        && listing.get(&name) == Some(&inode)
                    {
                        listing.remove(&name);
                    }
                    changes.entries.push((parent, name));
                }
                if let Some(children) = self.listings.remove(&inode) {
                    entries.extend(children.into_values());
                }
                // Also remove local-only and pending-move entries inside this
                // folder even if the folder had not been listed yet.
                let pinned_children: Vec<INodeNo> = self
                    .nodes
                    .iter()
                    .filter_map(|(&child_inode, child)| {
                        if (is_local_id(&child.id) || self.pending_moves.contains_key(&child.id))
                            && child.parent.as_deref() == Some(node.id.as_str())
                        {
                            Some(child_inode)
                        } else {
                            None
                        }
                    })
                    .collect();
                entries.extend(pinned_children);
            }
        }
        (changes, removed)
    }

    /// Forget every folder listing, so that each is read again when opened.
    ///
    /// Changes may have been missed.
    ///
    /// The entries themselves stay, because the kernel may be about to open one
    /// or use one as a working folder.
    pub fn clear(&mut self) -> Changes {
        self.generation += 1;
        let inodes = self.nodes.keys().copied().collect();
        let entries = self
            .listings
            .drain()
            .flat_map(|(parent, children)| children.into_keys().map(move |name| (parent, name)))
            .collect();
        Changes { inodes, entries }
    }
}

pub(crate) fn visible_name(node: &Node) -> Option<&str> {
    match node.name.as_deref() {
        Some(name)
            if !node.trashed
                && !name.is_empty()
                && name.len() <= 255
                && !matches!(name, "." | "..")
                && !name.contains(['/', '\0']) =>
        {
            Some(name)
        }
        _ => {
            debug!(id = %node.id, trashed = node.trashed, "skipping an unavailable Drive entry");
            None
        }
    }
}

pub(crate) fn folder(node: &Node) -> bool {
    matches!(node.kind, NodeKind::Folder)
}

#[cfg(test)]
mod tests;
