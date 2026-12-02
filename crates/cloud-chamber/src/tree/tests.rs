use std::time::{Duration, SystemTime, UNIX_EPOCH};

use drive_sdk::Revision;
use lets_expect::lets_expect;

use super::{INodeNo, LocalAttrs, Node, NodeKind, Tree, local_id, visible_name};

fn at(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

fn folder(id: &str, parent: Option<&str>, name: &str) -> Node {
    Node {
        id: id.to_owned(),
        parent: parent.map(str::to_owned),
        name: Some(name.to_owned()),
        event_scope: "scope".into(),
        created: UNIX_EPOCH,
        trashed: false,
        kind: NodeKind::Folder,
    }
}

fn file(id: &str, parent: &str, name: &str, rev: &str, size: u64) -> Node {
    Node {
        id: id.to_owned(),
        parent: Some(parent.to_owned()),
        name: Some(name.to_owned()),
        event_scope: "scope".into(),
        created: UNIX_EPOCH,
        trashed: false,
        kind: NodeKind::File(Revision {
            id: rev.to_owned(),
            claimed_size: Some(size),
            storage_size: size + 20,
            modified: Some(at(10)),
        }),
    }
}

fn root() -> Node {
    folder("root", None, "My Files")
}

/// A tree which has listed the root, holding one folder called `From`.
fn listed() -> Tree {
    let mut tree = Tree::new(root());
    tree.replace_listing(INodeNo::ROOT, vec![folder("from", Some("root"), "From")]);
    tree
}

/// What moving a listed entry between two listed folders did.
struct Move {
    left_behind: usize,
    kept_its_inode: bool,
    changed_entries: usize,
}

fn moving_and_renaming() -> Move {
    let mut tree = Tree::new(root());
    let from = folder("from", Some("root"), "From");
    let to = folder("to", Some("root"), "To");
    tree.replace_listing(INodeNo::ROOT, vec![from, to]);
    let from = tree.inode("from").unwrap();
    let to = tree.inode("to").unwrap();
    tree.replace_listing(from, vec![folder("child", Some("from"), "Before")]);
    tree.replace_listing(to, Vec::new());
    let inode = tree.inode("child").unwrap();
    let changes = tree.upsert(folder("child", Some("to"), "After"));
    Move {
        left_behind: tree.listings[&from].len(),
        kept_its_inode: tree.listings[&to]["After"] == inode && tree.inode("child") == Some(inode),
        changed_entries: changes.entries.len(),
    }
}

/// What trashing a listed folder with a listed child did.
struct Trashing {
    root_entries: usize,
    remembered: usize,
    removed_both: bool,
}

fn trashing_a_listed_folder() -> Trashing {
    let mut tree = listed();
    let parent = tree.inode("from").unwrap();
    tree.replace_listing(parent, vec![folder("child", Some("from"), "Child")]);
    let child = tree.inode("child").unwrap();
    let mut trashed = folder("from", Some("root"), "From");
    trashed.trashed = true;
    let changes = tree.upsert(trashed);
    Trashing {
        root_entries: tree.listings[&INodeNo::ROOT].len(),
        remembered: tree.nodes.len(),
        removed_both: changes.inodes == vec![parent, child],
    }
}

fn entry(name: Option<String>, trashed: bool) -> Node {
    Node {
        name,
        trashed,
        ..folder("child", Some("root"), "")
    }
}

fn named(name: &str) -> Option<String> {
    Some(name.to_owned())
}

lets_expect! {
    expect(moving_and_renaming()) as moving_and_renaming_an_entry {
        to keep_its_inode {
            have(left_behind) equal(0),
            have(kept_its_inode) be_true,
            have(changed_entries) equal(2)
        }
    }

    expect(listed().interested(id, parent)) as whether_a_change_matters {
        when(id = "child", parent = Some("from")) as it_is_inside_an_unlisted_folder to be_false
        when(id = "child", parent = Some("root")) as it_is_inside_a_listed_folder to be_true
        when(id = "from", parent = Some("root")) as it_concerns_a_known_entry to be_true
        when(id = "foreign", parent = None) as it_is_unrelated to be_false
    }

    story losing_event_continuity_forgets_listings_and_keeps_entries {
        let mut tree = listed();
        let inode = tree.inode("from").unwrap();
        let changes = tree.clear();

        expect(tree.listings.is_empty()) to be_true
        expect(tree.nodes.contains_key(&inode)) to be_true
        expect(changes.entries.len()) to equal(1)

        tree.replace_listing(INodeNo::ROOT, vec![folder("from", Some("root"), "From")]);
        expect(tree.inode("from")) to equal(Some(inode))
    }

    story binding_a_local_entry_keeps_its_inode {
        let mut tree = listed();
        let (inode, _) = tree.insert_local("q1", "root", "draft.txt", 12, at(50));
        expect(tree.listings[&INodeNo::ROOT].get("draft.txt")) to equal(Some(&inode))
        expect(tree.inode(&local_id("q1"))) to equal(Some(inode))

        let uploaded = file("real-1", "root", "draft.txt", "rev-1", 12);
        tree.bind(&local_id("q1"), uploaded);

        expect(tree.inode(&local_id("q1"))) to be_none
        expect(tree.inode("real-1")) to equal(Some(inode))
        expect(tree.listings[&INodeNo::ROOT].get("draft.txt")) to equal(Some(&inode))
        expect(tree.pending_attrs("real-1")) to be_none
    }

    story binding_after_an_event_already_delivered_the_node_merges_inodes {
        let mut tree = listed();
        let (local_inode, _) = tree.insert_local("q1", "root", "draft.txt", 12, at(50));
        let uploaded = file("real-1", "root", "draft.txt", "rev-1", 12);
        tree.upsert(uploaded.clone());
        tree.bind(&local_id("q1"), uploaded);

        expect(tree.inode("real-1")) to equal(Some(local_inode))
        expect(tree.listings[&INodeNo::ROOT].get("draft.txt")) to equal(Some(&local_inode))
    }

    story rereading_a_listing_keeps_local_entries {
        let mut tree = listed();
        let (local_inode, _) = tree.insert_local("q1", "root", "pending.txt", 7, at(60));
        tree.replace_listing(
            INodeNo::ROOT,
            vec![file("remote-1", "root", "remote.txt", "rev-1", 5)],
        );

        expect(tree.listings[&INodeNo::ROOT].get("pending.txt")) to equal(Some(&local_inode))
        expect(tree.listings[&INodeNo::ROOT].contains_key("remote.txt")) to be_true
    }

    story event_on_a_file_with_a_pending_version_keeps_local_attributes {
        let mut tree = Tree::new(root());
        tree.replace_listing(
            INodeNo::ROOT,
            vec![file("doc", "root", "doc.txt", "rev-1", 5)],
        );
        tree.set_pending_attrs("doc", 99, at(100));

        // Remote event arrives updating the base revision and remote size.
        tree.upsert(file("doc", "root", "doc.txt", "rev-2", 42));

        let inode = tree.inode("doc").unwrap();
        let base = &tree.nodes[&inode];
        expect(matches!(&base.kind, NodeKind::File(rev) if rev.id == "rev-2")) to be_true
        expect(tree.pending_attrs("doc")) to equal(Some(LocalAttrs { size: 99, modified: at(100) }))
    }

    story removing_a_folder_removes_local_entries_inside_it {
        let mut tree = listed();
        let folder_inode = tree.inode("from").unwrap();
        let (local_inode, _) = tree.insert_local("q1", "from", "inside.txt", 3, at(20));
        expect(tree.has_children(folder_inode)) to be_true

        tree.remove("from");

        expect(tree.nodes.contains_key(&folder_inode)) to be_false
        expect(tree.nodes.contains_key(&local_inode)) to be_false
        expect(tree.inode(&local_id("q1"))) to be_none
        expect(tree.pending_attrs(&local_id("q1"))) to be_none
    }

    story pending_move_is_honored_across_folder_rereads_and_recovery {
        let mut tree = Tree::new(root());
        tree.insert_pending_move(
            "n1",
            "rev-1",
            "to",
            "renamed.txt",
            LocalAttrs {
                size: 12,
                modified: at(40),
            },
        );
        tree.replace_listing(
            INodeNo::ROOT,
            vec![
                folder("from", Some("root"), "from"),
                folder("to", Some("root"), "to"),
            ],
        );
        let from_inode = tree.inode("from").unwrap();
        let to_inode = tree.inode("to").unwrap();
        let moved_inode = tree.inode("n1").unwrap();

        // Proton still reports n1 inside `from` under its old name.
        tree.replace_listing(from_inode, vec![file("n1", "from", "old.txt", "rev-1", 12)]);
        tree.replace_listing(to_inode, Vec::new());

        expect(tree.listings[&from_inode].contains_key("old.txt")) to be_false
        expect(tree.listings[&to_inode].get("renamed.txt")) to equal(Some(&moved_inode))
        expect(tree.has_children(to_inode)) to be_true
    }

    expect(visible_name(&node)) as the_name_shown {
        let node = entry(name, trashed);
        let trashed = false;

        when(name = named("name")) as it_is_usable to equal(Some("name"))
        when(name = named(&"a".repeat(255))) as it_is_as_long_as_allowed to be_some
        when(name = None) as it_could_not_be_decrypted to be_none
        when(name = named("")) as it_is_empty to be_none
        when(name = named(".")) as it_is_the_current_folder to be_none
        when(name = named("..")) as it_is_the_parent_folder to be_none
        when(name = named("name/subname")) as it_holds_a_slash to be_none
        when(name = named("name\0")) as it_holds_a_null_byte to be_none
        when(name = named(&"a".repeat(256))) as it_is_too_long to be_none
        when(name = named("name"), trashed = true) as it_is_trashed to be_none
    }

    expect(trashing_a_listed_folder()) as trashing_a_listed_folder {
        to remove_it_and_its_children {
            have(root_entries) equal(0),
            have(remembered) equal(1),
            have(removed_both) be_true
        }
    }
}
