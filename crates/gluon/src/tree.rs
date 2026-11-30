use std::collections::{BTreeMap, HashMap};

use drive_sdk::{Node, NodeKind};
use fuser::INodeNo;
use tracing::debug;

pub(crate) type Listing = BTreeMap<String, INodeNo>;

/// The folders and files seen so far, with their inode numbers.
///
/// The kernel refers to entries by number, which must survive renames and moves.
pub(crate) struct Tree {
    pub generation: u64,
    next_inode: u64,
    pub nodes: HashMap<INodeNo, Node>,
    inodes: HashMap<String, INodeNo>,
    pub listings: HashMap<INodeNo, Listing>,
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
        }
    }

    pub fn inode(&self, id: &str) -> Option<INodeNo> {
        self.inodes.get(id).copied()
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

    pub fn replace_listing(&mut self, parent: INodeNo, children: Vec<Node>) {
        let mut listing = Listing::new();
        let parent_id = self.nodes[&parent].id.clone();
        for node in children {
            if node.parent.as_deref() == Some(&parent_id)
                && let Some(name) = visible_name(&node)
            {
                let name = name.to_owned();
                let inode = self.remember(node);
                listing.insert(name, inode);
            }
        }
        self.listings.insert(parent, listing);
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

    pub fn upsert(&mut self, node: Node) -> Changes {
        if node.trashed || visible_name(&node).is_none() {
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
            listing.insert(name.clone(), inode);
            if !changes.entries.contains(&(parent, name.clone())) {
                changes.entries.push((parent, name));
            }
        }
        changes
    }

    pub fn remove(&mut self, id: &str) -> Changes {
        self.generation += 1;
        let mut changes = Changes::default();
        if let Some(inode) = self.inode(id)
            && inode != INodeNo::ROOT
        {
            let mut entries = vec![inode];
            while let Some(inode) = entries.pop() {
                let Some(node) = self.nodes.remove(&inode) else {
                    continue;
                };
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
            }
        }
        changes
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
