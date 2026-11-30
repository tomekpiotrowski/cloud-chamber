use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lets_expect::lets_expect;
use prost_types::Timestamp;

use super::{EventKind, Node, NodeKind, Revision, convert_event, convert_node};
use crate::proto::drive_event::Event;
use crate::proto::node::Node as SdkNodeKind;
use crate::proto::string_result::Result as NameResult;
use crate::proto::{
    AlbumNode, DriveError, DriveEvent, EventsContinuityLostEvent, EventsCursorAdvancedEvent,
    EventsScopeAccessLostEvent, FileNode, FileRevision, FolderNode, Node as SdkNode,
    NodeDeletedEvent, NodeUpdatedEvent, SharedWithMeUpdatedEvent, StringResult,
};

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

fn timestamp(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

fn name(result: NameResult) -> StringResult {
    StringResult {
        result: Some(result),
    }
}

fn folder() -> FolderNode {
    FolderNode {
        uid: Some("folder".into()),
        parent_uid: Some("root".into()),
        tree_event_scope_id: Some("scope".into()),
        name: Some(name(NameResult::Value("Folder".into()))),
        creation_time: Some(timestamp(10)),
        ..FolderNode::default()
    }
}

fn trashed_folder() -> FolderNode {
    FolderNode {
        trash_time: Some(timestamp(30)),
        ..folder()
    }
}

fn undecryptable_folder() -> FolderNode {
    FolderNode {
        name: Some(name(NameResult::Error(DriveError::default()))),
        ..folder()
    }
}

fn folder_without_id() -> FolderNode {
    FolderNode {
        uid: None,
        ..folder()
    }
}

/// A file whose revision claims this size and modification time.
fn file(claimed_size: Option<i64>, modified: Option<&str>) -> FileNode {
    FileNode {
        uid: Some("file".into()),
        name: Some(name(NameResult::Value("File".into()))),
        creation_time: Some(timestamp(10)),
        active_revision: Some(FileRevision {
            uid: Some("revision".into()),
            storage_size: Some(130),
            claimed_size,
            claimed_modification_time: modified.map(str::to_owned),
            ..FileRevision::default()
        }),
        ..FileNode::default()
    }
}

fn file_of_type(media_type: Option<&str>) -> FileNode {
    FileNode {
        media_type: media_type.map(str::to_owned),
        ..file(None, None)
    }
}

fn file_without_revision() -> FileNode {
    FileNode {
        active_revision: None,
        ..file(None, None)
    }
}

fn converted(node: SdkNodeKind) -> Option<Node> {
    convert_node(SdkNode { node: Some(node) })
}

fn expected_revision(claimed_size: Option<u64>, modified: Option<SystemTime>) -> NodeKind {
    NodeKind::File(Revision {
        id: "revision".into(),
        claimed_size,
        storage_size: 130,
        modified,
    })
}

fn feed(id: &str, event: Option<Event>) -> DriveEvent {
    DriveEvent {
        id: Some(id.into()),
        event,
    }
}

fn updated() -> Event {
    Event::NodeUpdated(NodeUpdatedEvent {
        node_uid: Some("node".into()),
        parent_node_uid: Some("parent".into()),
        is_trashed: Some(true),
        ..NodeUpdatedEvent::default()
    })
}

fn deleted() -> Event {
    Event::NodeDeleted(NodeDeletedEvent {
        node_uid: Some("node".into()),
        ..NodeDeletedEvent::default()
    })
}

fn expected_update() -> EventKind {
    EventKind::Updated {
        id: "node".into(),
        parent: Some("parent".into()),
        trashed: true,
    }
}

fn expected_deletion() -> EventKind {
    EventKind::Deleted { id: "node".into() }
}

lets_expect! {
    expect(converted(node).expect("the node was skipped")) as a_converted_node {
        when it_is_a_folder {
            let node = SdkNodeKind::Folder(folder());

            to keep_its_details {
                have(id.as_str()) equal("folder"),
                have(parent.as_deref()) equal(Some("root")),
                have(name.as_deref()) equal(Some("Folder")),
                have(event_scope.as_str()) equal("scope"),
                have(created) equal(at(10)),
                have(trashed) be_false,
                have(kind.clone()) equal(NodeKind::Folder)
            }
        }

        when it_is_trashed {
            let node = SdkNodeKind::Folder(trashed_folder());

            to be_marked_as_trashed { have(trashed) be_true }
        }

        when its_name_cannot_be_decrypted {
            let node = SdkNodeKind::Folder(undecryptable_folder());

            to have_no_name { have(name.clone()) equal(None) }
        }

        when it_is_a_file {
            let node = SdkNodeKind::File(file(size, modified));

            when its_revision_claims_a_size_and_time {
                let size = Some(100);
                let modified = Some("1970-01-01T01:00:20+01:00");

                to keep_them {
                    have(kind.clone()) equal(expected_revision(Some(100), Some(at(20))))
                }
            }

            when its_claims_are_missing {
                let size = None;
                let modified = None;

                to have_none { have(kind.clone()) equal(expected_revision(None, None)) }
            }

            when its_claims_are_invalid {
                let size = Some(-1);
                let modified = Some("yesterday");

                to ignore_them { have(kind.clone()) equal(expected_revision(None, None)) }
            }
        }
    }

    expect(converted(node)) as a_node_which_cannot_be_shown {
        when a_file_has_no_revision {
            let node = SdkNodeKind::File(file_without_revision());

            to be_none
        }

        when it_has_no_id {
            let node = SdkNodeKind::Folder(folder_without_id());

            to be_none
        }

        when it_is_an_album {
            let node = SdkNodeKind::Album(AlbumNode::default());

            to be_none
        }
    }

    expect(convert_node(SdkNode { node: None })) as an_empty_node {
        to be_none
    }

    expect(converted(SdkNodeKind::File(file_of_type(media_type))).is_some()) as whether_a_file_is_shown {
        when(media_type = None) as its_type_is_unknown to be_true
        when(media_type = Some("application/pdf")) as it_is_an_ordinary_file to be_true
        when(media_type = Some("application/vnd.proton.doc")) as it_is_a_proton_document to be_false
        when(media_type = Some("application/vnd.proton.sheet")) as it_is_a_proton_sheet to be_false
    }

    expect(convert_event(feed("cursor", event)).kind) as an_event {
        when(event = Some(updated())) as a_node_was_updated to equal(expected_update())
        when(event = Some(deleted())) as a_node_was_deleted to equal(expected_deletion())

        when continuity_was_lost {
            let event = Some(Event::ContinuityLost(EventsContinuityLostEvent {}));

            to equal(EventKind::ContinuityLost)
        }

        when access_to_the_scope_was_lost {
            let event = Some(Event::ScopeAccessLost(EventsScopeAccessLostEvent {}));

            to equal(EventKind::ScopeAccessLost)
        }

        when only_the_cursor_advanced {
            let event = Some(Event::CursorAdvanced(EventsCursorAdvancedEvent {}));

            to equal(EventKind::CursorAdvanced)
        }

        when something_shared_changed {
            let event = Some(Event::SharedWithMeUpdated(SharedWithMeUpdatedEvent {}));

            to equal(EventKind::Other)
        }

        when it_is_empty {
            let event = None;

            to equal(EventKind::Other)
        }
    }

    expect(convert_event(feed(id, None)).cursor) as the_cursor_of_an_event {
        when(id = "cursor") as it_has_an_id to equal(Some("cursor".to_owned()))
        when(id = "") as its_id_is_empty to equal(None)
    }
}
