use std::future::{pending, ready};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use account::Error as AccountError;
use async_trait::async_trait;
use drive_mount::{Drive, Error as MountError};
use drive_sdk::{DriveEvent, Error as DriveError, Node, NodeKind, Revision};
use lets_expect::lets_expect;
use tokio::sync::Notify;

use super::{AUTH_REQUIRED, Error, cache_size, list, unescape_path, unless_expired};

fn node(id: &str, parent: &str, name: Option<&str>, kind: NodeKind) -> Node {
    Node {
        id: id.into(),
        parent: Some(parent.into()),
        name: name.map(str::to_owned),
        event_scope: "scope".into(),
        created: UNIX_EPOCH,
        trashed: false,
        kind,
    }
}

fn file(id: &str, parent: &str, name: &str) -> Node {
    let revision = Revision {
        id: id.into(),
        claimed_size: None,
        storage_size: 1,
        modified: None,
    };
    node(id, parent, Some(name), NodeKind::File(revision))
}

/// A drive with the folder `b` and the file `a.txt` in its root.
///
/// Given `expires`, reading `b` fails the way it does when the session has
/// just expired.
#[derive(Default)]
struct Folders {
    expires: Option<Arc<Notify>>,
}

#[async_trait]
impl Drive for Folders {
    async fn folder_children(&self, folder: &str) -> Result<Vec<Node>, DriveError> {
        if folder == "root" {
            let mut trashed = node("gone", "root", Some("gone"), NodeKind::Folder);
            trashed.trashed = true;
            return Ok(vec![
                node("b", "root", Some("b"), NodeKind::Folder),
                file("a", "root", "a.txt"),
                node("unnamed", "root", None, NodeKind::Folder),
                trashed,
            ]);
        }
        if let Some(expires) = &self.expires {
            expires.notify_one();
            return Err(DriveError::Cancelled);
        }
        Ok(vec![file("inner", folder, "inner.txt")])
    }

    async fn node(&self, _: &str) -> Result<Option<Node>, DriveError> {
        Ok(None)
    }

    async fn events(&self, _: &str, _: Option<&str>) -> Result<Vec<DriveEvent>, DriveError> {
        Ok(Vec::new())
    }

    async fn download(&self, _: &str, _: &Path) -> Result<(), DriveError> {
        Err(DriveError::Cancelled)
    }
}

fn root() -> Node {
    node("root", "", Some("My Files"), NodeKind::Folder)
}

async fn listing(path: &str) -> Result<Vec<String>, Error> {
    list(&Folders::default(), root(), Path::new(path)).await
}

async fn listing_as_the_session_expires() -> Result<Vec<String>, Error> {
    let expired = Arc::new(Notify::new());
    let drive = Folders {
        expires: Some(expired.clone()),
    };
    unless_expired(expired.notified(), list(&drive, root(), Path::new("b"))).await
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn failed() -> Result<(), DriveError> {
    Err(DriveError::Cancelled)
}

/// Run an operation which has already finished, in a session which stays valid.
async fn in_a_valid_session(result: Result<(), DriveError>) -> Result<(), Error> {
    unless_expired(pending(), ready(result)).await
}

/// Wait for an operation which never finishes, in a session which has expired.
async fn in_an_expired_session() -> Result<(), Error> {
    unless_expired(ready(()), pending::<Result<(), DriveError>>()).await
}

fn code(error: Error) -> String {
    format!("{:?}", error.exit_code())
}

fn sign_in_needed() -> String {
    format!("{:?}", ExitCode::from(AUTH_REQUIRED))
}

fn ordinary_failure() -> String {
    format!("{:?}", ExitCode::FAILURE)
}

fn expired_drive() -> DriveError {
    DriveError::Account(AccountError::SessionExpired)
}

lets_expect! { #tokio_test
    expect(cache_size(value)) as a_cache_size {
        when(value = "0") as it_is_zero to equal(Ok(0))
        when(value = "12B") as it_is_in_bytes to equal(Ok(12))
        when(value = "2k") as it_is_in_kibibytes to equal(Ok(2048))
        when(value = "3MiB") as it_is_in_mebibytes to equal(Ok(3 * 1024 * 1024))
        when(value = "5G") as it_is_in_gibibytes to equal(Ok(5 * 1024 * 1024 * 1024))
        when(value = "1TiB") as it_is_in_tebibytes to equal(Ok(1024 * 1024 * 1024 * 1024))
        when(value = "") as it_is_empty to be_err
        when(value = "G") as it_has_no_number to be_err
        when(value = "-1") as it_is_negative to be_err
        when(value = "1.5G") as it_is_a_fraction to be_err
        when(value = "5X") as its_unit_is_unknown to be_err
        when(value = "5 G") as it_holds_a_space to be_err
        when(value = "18446744073709551615T") as it_is_too_large to be_err
    }

    expect(unescape_path(text.as_bytes())) as a_mount_path {
        when(text = "/home/me/Drive") as it_is_plain to equal(PathBuf::from("/home/me/Drive"))
        when(text = r"/home/my\040drive") as it_holds_a_space to equal(PathBuf::from("/home/my drive"))
        when(text = r"/home/a\134x") as it_holds_a_backslash to equal(PathBuf::from(r"/home/a\x"))
        when(text = r"/a\") as a_backslash_ends_it to equal(PathBuf::from(r"/a\"))
        when(text = r"/a\04") as the_escape_is_short to equal(PathBuf::from(r"/a\04"))
        when(text = r"/a\089") as the_digits_are_not_octal to equal(PathBuf::from(r"/a\089"))
        when(text = r"/a\777") as the_value_is_not_a_byte to equal(PathBuf::from(r"/a\777"))
    }

    expect(listing(path).await) as listing_a_folder {
        when(path = "/") as it_is_the_root {
            to show_usable_names_in_order { be_ok_and equal(names(&["a.txt", "b"])) }
        }

        when(path = ".") as it_is_the_current_folder {
            to show_the_root { be_ok_and equal(names(&["a.txt", "b"])) }
        }

        when(path = "/b/") as it_is_inside_the_root {
            to show_its_contents { be_ok_and equal(names(&["inner.txt"])) }
        }

        when(path = "/missing") as it_does_not_exist to match_pattern!(Err(Error::MissingFolder))
        when(path = "/a.txt") as it_is_a_file to match_pattern!(Err(Error::MissingFolder))
        when(path = "/gone") as it_is_trashed to match_pattern!(Err(Error::MissingFolder))
        when(path = "../b") as it_leads_outside to match_pattern!(Err(Error::MissingFolder))
    }

    expect(listing_as_the_session_expires().await) as listing_while_the_session_expires {
        to ask_for_a_new_sign_in { match_pattern!(Err(Error::Account(AccountError::SessionExpired))) }
    }

    expect(in_a_valid_session(result).await) as an_operation_in_a_valid_session {
        when(result = Ok(())) as it_works to be_ok

        when(result = failed()) as it_fails {
            to keep_its_error { match_pattern!(Err(Error::Drive(DriveError::Cancelled))) }
        }
    }

    expect(in_an_expired_session().await) as an_operation_in_an_expired_session {
        to ask_for_a_new_sign_in { match_pattern!(Err(Error::Account(AccountError::SessionExpired))) }
    }

    expect(code(error)) as the_exit_code {
        when(error = Error::NoSession) as no_session_is_saved to equal(sign_in_needed())

        when the_session_has_expired {
            let error = Error::from(AccountError::SessionExpired);

            to equal(sign_in_needed())
        }

        when the_drive_finds_the_session_expired {
            let error = Error::from(expired_drive());

            to equal(sign_in_needed())
        }

        when the_mount_finds_the_session_expired {
            let error = Error::from(MountError::from(expired_drive()));

            to equal(sign_in_needed())
        }

        when(error = Error::SessionBusy) as the_session_is_in_use to equal(ordinary_failure())

        when proton_wants_a_human {
            let error = Error::from(AccountError::HumanVerification);

            to equal(ordinary_failure())
        }
    }
}
