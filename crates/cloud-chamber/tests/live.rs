use std::env::var_os;
use std::fs::{create_dir, read, read_to_string, remove_dir, rename, write};
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use account::{SessionManager, SessionStore, http_client};
use cloud_chamber::{Cache, MountOptions, mount, pending_summary};
use drive_sdk::{DriveClient, NodeKind};
use hex::encode;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tokio::task::spawn_blocking;
use tokio::test;
use tokio::time::{sleep, timeout};

#[test]
#[ignore = "uses the saved Proton session and the cloud-chamber-test folder"]
async fn proton_downloads_match_known_hashes() {
    let checksums = var_os("CLOUD_CHAMBER_TEST_CHECKSUMS")
        .expect("set CLOUD_CHAMBER_TEST_CHECKSUMS to a local sha256sum file");
    let checksums = read_to_string(checksums).unwrap();
    assert!(
        !checksums.trim().is_empty(),
        "include at least one test file"
    );

    let store = SessionStore;
    let session = store
        .load()
        .unwrap()
        .expect("run cloud-chamber login first");
    let session = SessionManager::new(http_client().unwrap(), session, Some(store));
    let temp = tempdir().unwrap();
    let client = DriveClient::connect(session, &temp.path().join("metadata.sqlite"), None)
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
                && node.name.as_deref() == Some("cloud-chamber-test")
                && matches!(node.kind, NodeKind::Folder)
        })
        .expect("create the cloud-chamber-test folder under My Files");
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

#[test]
#[ignore = "uses the saved Proton session and the cloud-chamber-test folder"]
async fn proton_writes_round_trip() {
    let store = SessionStore;
    let session = store
        .load()
        .unwrap()
        .expect("run cloud-chamber login first");
    let session = SessionManager::new(http_client().unwrap(), session, Some(store));
    let temp = tempdir().unwrap();
    let client = DriveClient::connect(session, &temp.path().join("metadata.sqlite"), None)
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
                && node.name.as_deref() == Some("cloud-chamber-test")
                && matches!(node.kind, NodeKind::Folder)
        })
        .expect("create the cloud-chamber-test folder under My Files");

    let mount_point = temp.path().join("mount");
    create_dir(&mount_point).unwrap();
    let uploads_dir = temp.path().join("uploads");
    let cache = Arc::new(Cache::new(temp.path().join("files"), 100 * 1024 * 1024).unwrap());
    let options = MountOptions {
        upload_debounce: Duration::from_secs(1),
        ..MountOptions::default()
    };
    let mounted = mount(
        &mount_point,
        Arc::new(client.clone()),
        root.clone(),
        cache,
        uploads_dir.clone(),
        options,
    )
    .await
    .unwrap();

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let run_name = format!("write-check-{stamp}");
    let run_dir = mount_point.join("cloud-chamber-test").join(&run_name);

    let first_bytes = b"initial live write check".to_vec();
    let edited_bytes = b"edited live write check via rename".to_vec();
    let expected_hash = encode(Sha256::digest(&edited_bytes));

    let run_dir_clone = run_dir.clone();
    let first_clone = first_bytes.clone();
    spawn_blocking(move || {
        create_dir(&run_dir_clone).unwrap();
        write(run_dir_clone.join("draft.txt"), &first_clone).unwrap();
    })
    .await
    .unwrap();

    wait_until_drained(&uploads_dir).await;

    let run_dir_clone = run_dir.clone();
    let edited_clone = edited_bytes.clone();
    spawn_blocking(move || {
        let tmp = run_dir_clone.join(".draft.txt.tmp");
        write(&tmp, &edited_clone).unwrap();
        rename(&tmp, run_dir_clone.join("draft.txt")).unwrap();
    })
    .await
    .unwrap();

    wait_until_drained(&uploads_dir).await;

    let run_dir_clone = run_dir.clone();
    spawn_blocking(move || {
        rename(
            run_dir_clone.join("draft.txt"),
            run_dir_clone.join("final.txt"),
        )
        .unwrap();
        let sub = run_dir_clone.join("sub");
        create_dir(&sub).unwrap();
        remove_dir(&sub).unwrap();
    })
    .await
    .unwrap();

    mounted.stop().await.unwrap();

    // Verify by downloading again from Proton Drive, then trash the test folder.
    let check_folder = client
        .folder_children(&test_folder.id)
        .await
        .unwrap()
        .into_iter()
        .find(|node| {
            !node.trashed
                && node.name.as_deref() == Some(run_name.as_str())
                && matches!(node.kind, NodeKind::Folder)
        })
        .expect("missing write-check folder on Proton Drive");

    let children = client.folder_children(&check_folder.id).await.unwrap();
    let active_children: Vec<_> = children.into_iter().filter(|node| !node.trashed).collect();
    assert_eq!(active_children.len(), 1);
    let final_node = &active_children[0];
    assert_eq!(final_node.name.as_deref(), Some("final.txt"));
    let NodeKind::File(revision) = &final_node.kind else {
        panic!("expected a regular file for final.txt");
    };

    let redownloaded = temp.path().join("redownloaded.txt");
    client
        .download_to_file(&revision.id, &redownloaded)
        .await
        .unwrap();
    assert_eq!(
        encode(Sha256::digest(read(redownloaded).unwrap())),
        expected_hash
    );

    client.trash(&check_folder.id).await.unwrap();
}

async fn wait_until_drained(uploads_dir: &Path) {
    let dir = uploads_dir.to_path_buf();
    timeout(Duration::from_secs(60), async {
        loop {
            let dir = dir.clone();
            let pending = spawn_blocking(move || pending_summary(&dir).unwrap().pending)
                .await
                .unwrap();
            if pending == 0 {
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("uploads did not finish in time");
}
