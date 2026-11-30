use std::env::var_os;
use std::fs::{read, read_to_string};
use std::path::{Component, Path};

use account::{SessionManager, SessionStore, http_client};
use drive_sdk::{DriveClient, NodeKind};
use hex::encode;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tokio::test;

#[test]
#[ignore = "uses the saved Proton session and the drive-mount-test folder"]
async fn proton_downloads_match_known_hashes() {
    let checksums = var_os("DRIVE_MOUNT_TEST_CHECKSUMS")
        .expect("set DRIVE_MOUNT_TEST_CHECKSUMS to a local sha256sum file");
    let checksums = read_to_string(checksums).unwrap();
    assert!(
        !checksums.trim().is_empty(),
        "include at least one test file"
    );

    let store = SessionStore;
    let session = store.load().unwrap().expect("run drive-mount login first");
    let session = SessionManager::new(http_client().unwrap(), session, Some(store));
    let temp = tempdir().unwrap();
    let client = DriveClient::connect(session, &temp.path().join("metadata.sqlite"))
        .await
        .unwrap();
    let root = client.my_files_folder().await.unwrap();
    let test_folder = client
        .folder_children(&root.id)
        .await
        .unwrap()
        .into_iter()
        .find(|node| {
            !node.trashed
                && node.name.as_deref() == Some("drive-mount-test")
                && matches!(node.kind, NodeKind::Folder)
        })
        .expect("create the drive-mount-test folder under My Files");
    let files = client.folder_children(&test_folder.id).await.unwrap();

    for line in checksums.lines().filter(|line| !line.trim().is_empty()) {
        let (expected, name) = line.split_once("  ").expect("use sha256sum output");
        let path = Path::new(name);
        let mut parts = path.components();
        assert!(matches!(parts.next(), Some(Component::Normal(_))) && parts.next().is_none());

        let node = files
            .iter()
            .find(|node| !node.trashed && node.name.as_deref() == Some(name))
            .unwrap_or_else(|| panic!("missing test file {name}"));
        let NodeKind::File(revision) = &node.kind else {
            panic!("expected a regular file for {name}");
        };
        let destination = temp.path().join(name);
        client
            .download_to_file(&revision.id, &destination)
            .await
            .unwrap();
        assert_eq!(
            encode(Sha256::digest(read(destination).unwrap())),
            expected,
            "{name}"
        );
    }
}
