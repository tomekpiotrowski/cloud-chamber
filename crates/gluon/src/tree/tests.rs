use std::time::UNIX_EPOCH;

use lets_expect::lets_expect;

use super::{INodeNo, Node, NodeKind, Tree, visible_name};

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
