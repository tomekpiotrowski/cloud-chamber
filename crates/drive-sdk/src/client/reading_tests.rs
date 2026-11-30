use std::fs::read_to_string;
use std::path::Path;
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use lets_expect::lets_expect;

use super::{INCOMPLETE_ENTRY, Node, NodeKind, download_error, is_unreadable, readable_nodes};
use crate::Error;

/// A library which fails any request that includes a node it cannot read.
struct Library {
    unsupported: Vec<String>,
    offline: Vec<String>,
    requests: Mutex<Vec<usize>>,
}

impl Library {
    async fn fetch(&self, ids: Vec<String>) -> Result<Vec<Node>, Error> {
        self.requests.lock().unwrap().push(ids.len());
        if ids.iter().any(|id| self.unsupported.contains(id)) {
            return Err(failure("NotSupportedException", "reason"));
        }
        if ids.iter().any(|id| self.offline.contains(id)) {
            return Err(Error::Cancelled);
        }
        Ok(ids.into_iter().map(node).collect())
    }
}

/// What reading a number of nodes led to.
struct Reading {
    result: Result<Vec<String>, Error>,
    requests: Vec<usize>,
}

impl Reading {
    fn found(&self) -> Vec<String> {
        self.result.as_ref().expect("reading failed").clone()
    }
}

async fn reading(count: usize, unsupported: &[usize], offline: &[usize]) -> Reading {
    let library = Library {
        unsupported: texts(unsupported),
        offline: texts(offline),
        requests: Mutex::default(),
    };
    let result = readable_nodes(&numbered(count), |batch| library.fetch(batch)).await;
    Reading {
        result: result.map(|nodes| nodes.into_iter().map(|node| node.id).collect()),
        requests: library.requests.into_inner().unwrap(),
    }
}

fn node(id: String) -> Node {
    Node {
        id,
        parent: None,
        name: None,
        event_scope: String::new(),
        created: UNIX_EPOCH,
        trashed: false,
        kind: NodeKind::Folder,
    }
}

fn failure(kind: &str, message: &str) -> Error {
    Error::Library {
        kind: kind.into(),
        message: message.into(),
        code: None,
    }
}

fn texts(numbers: &[usize]) -> Vec<String> {
    numbers.iter().map(usize::to_string).collect()
}

fn numbered(count: usize) -> Vec<String> {
    (0..count).map(|number| number.to_string()).collect()
}

fn numbered_without(count: usize, unwanted: &[usize]) -> Vec<String> {
    let unwanted = texts(unwanted);
    numbered(count)
        .into_iter()
        .filter(|id| !unwanted.contains(id))
        .collect()
}

/// The listed texts which the pinned library source no longer contains.
fn missing_from_the_library_source() -> Vec<&'static str> {
    let nodes = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../vendor/sdk/client/cs/src/Proton.Drive.Sdk/Nodes");
    let source: String = ["DtoToMetadataConverter.cs", "NodeProvider.cs"]
        .into_iter()
        .map(|file| read_to_string(nodes.join(file)).expect("run scripts/build-sdk.sh"))
        .collect();
    INCOMPLETE_ENTRY
        .into_iter()
        .filter(|text| !source.contains(text))
        .collect()
}

fn verification_message(error: Error) -> Option<String> {
    match error {
        Error::Verification(message) => Some(message),
        _ => None,
    }
}

lets_expect! { #tokio_test
    expect(reading(count, unsupported, offline).await) as reading_nodes {
        let count = 120;
        let unsupported: &[usize] = &[];
        let offline: &[usize] = &[];

        to read_them_in_batches_and_keep_their_order {
            have(found()) equal(numbered(120)),
            have(requests) equal(vec![50, 50, 20])
        }

        when(count = 0) as there_are_none {
            to ask_for_nothing {
                have(found()) equal(Vec::<String>::new()),
                have(requests) equal(Vec::<usize>::new())
            }
        }

        when(count = 8, unsupported: &[usize] = &[3]) as one_cannot_be_read {
            to leave_it_out { have(found()) equal(numbered_without(8, &[3])) }
        }

        when(unsupported: &[usize] = &[0, 49, 50, 77, 119]) as several_batches_hold_unreadable_ones {
            to leave_them_out { have(found()) equal(numbered_without(120, &[0, 49, 50, 77, 119])) }
        }

        when(count = 100, unsupported: &[usize] = &[60]) as one_batch_holds_an_unreadable_one {
            to split_only_that_batch {
                have(requests[..2].to_vec()) equal(vec![50, 50]),
                have(requests.len() < 16) be_true
            }
        }

        when(count = 3, unsupported: &[usize] = &[0, 1, 2]) as none_can_be_read {
            to find_nothing { have(found()) equal(Vec::<String>::new()) }
        }

        when(count = 100, offline: &[usize] = &[60]) as a_request_fails {
            to report_it_instead_of_shortening_the_listing {
                have(result) match_pattern!(Err(Error::Cancelled))
            }
        }

        when(count = 8, unsupported: &[usize] = &[1], offline: &[usize] = &[5]) as a_request_fails_while_splitting {
            to report_it { have(result) match_pattern!(Err(Error::Cancelled)) }
        }
    }

    expect(is_unreadable(&failure(kind, message))) as whether_an_entry_is_to_blame {
        let kind = "InvalidOperationException";

        when(message = "reason") as the_failure_is_unrelated to be_false
        when(message = "Node is a folder, but folder properties are missing") as folder_details_are_missing to be_true
        when(message = "Node is an album, but album properties are missing") as album_details_are_missing to be_true
        when(message = "Node is a file, but file properties are missing") as file_details_are_missing to be_true
        when(message = "Node is a non-draft file, but active revision properties are missing") as the_revision_is_missing to be_true
        when(message = "Folder node does not have a key: volume~link") as a_folder_key_is_missing to be_true
        when(message = "No share available to access node") as the_share_is_missing to be_true
        when(message = "No album node passphrase decryption key found") as an_album_key_is_missing to be_true
        when(message = "Cyclic parent structure detected while resolving node volume~link") as the_parents_form_a_loop to be_true

        when the_entry_is_of_an_unsupported_kind {
            let kind = "NotSupportedException";
            let message = "Draft nodes are not supported";

            to be_true
        }

        when another_kind_of_failure_uses_a_listed_text {
            let kind = "HttpRequestException";
            let message = "No share available to access node";

            to be_false
        }
    }

    expect(is_unreadable(&Error::Cancelled)) as whether_a_cancellation_blames_an_entry {
        to be_false
    }

    expect(missing_from_the_library_source()) as listed_texts_missing_from_the_pinned_source {
        to equal(Vec::<&str>::new())
    }

    expect(verification_message(download_error(failure(kind, "reason")))) as a_failed_download {
        when(kind = "DataIntegrityException") as its_integrity_check_fails to equal(Some("reason".to_owned()))
        when(kind = "FileContentsDecryptionException") as it_cannot_be_decrypted to equal(Some("reason".to_owned()))
        when(kind = "HttpRequestException") as the_request_fails to equal(None)
    }

    expect(download_error(Error::Cancelled)) as a_cancelled_download {
        to match_pattern!(Error::Cancelled)
    }
}
