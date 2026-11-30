mod support;

use std::fs::{File, create_dir, metadata, read, read_dir, write};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use drive_mount::{Cache, mount};
use drive_sdk::{EventKind, NodeKind};
use lets_expect::lets_expect;
use tempfile::tempdir;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

use support::{FakeDrive, file, revision_data, root};

async fn wait_for(check: impl Fn() -> bool + Send + Sync + 'static) {
    let check = Arc::new(check);
    timeout(Duration::from_secs(5), async {
        loop {
            let check = check.clone();
            if spawn_blocking(move || check()).await.unwrap() {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the mounted directory did not reflect a Drive change");
}

/// The size of a file listed without one: as listed, through an open file,
/// listed again, and as read.
async fn sizes_of_a_file_listed_without_one() -> (u64, u64, u64, usize) {
    let temp = tempdir().unwrap();
    let directory = temp.path().join("mount");
    create_dir(&directory).unwrap();
    let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
    let drive = Arc::new(FakeDrive::default());
    let mut node = file("one", "unsized.txt", "contents");
    let mut revision = revision_data("contents");
    revision.claimed_size = None;
    node.kind = NodeKind::File(revision);
    drive.put(node);
    let mounted = mount(&directory, drive, root(), cache, Duration::from_secs(30))
        .await
        .unwrap();
    let path = directory.join("unsized.txt");
    let sizes = spawn_blocking(move || {
        let listed = metadata(&path).unwrap().len();
        let open = File::open(&path).unwrap();
        (
            listed,
            open.metadata().unwrap().len(),
            metadata(&path).unwrap().len(),
            read(&path).unwrap().len(),
        )
    })
    .await
    .unwrap();
    mounted.stop().await.unwrap();
    sizes
}

/// Whether the mount stopped in time while a file was open, and whether the file
/// can still be found.
async fn stopping_with_an_open_file() -> (bool, bool) {
    let temp = tempdir().unwrap();
    let directory = temp.path().join("mount");
    create_dir(&directory).unwrap();
    let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
    let drive = Arc::new(FakeDrive::default());
    drive.put(file("one", "held.txt", "first"));
    let mounted = mount(&directory, drive, root(), cache, Duration::from_secs(30))
        .await
        .unwrap();
    let path = directory.join("held.txt");
    let _held = spawn_blocking(move || File::open(path).unwrap())
        .await
        .unwrap();
    let stopped = timeout(Duration::from_secs(10), mounted.stop()).await;
    (
        matches!(stopped, Ok(Ok(()))),
        metadata(directory.join("held.txt")).is_ok(),
    )
}

lets_expect! { #tokio_test
    story mounts_my_files_and_applies_events {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put(file("one", "old.txt", "first"));
        let mut skipped = file("skip", "hidden.txt", "skipped");
        skipped.name = None;
        drive.put(skipped);
        let mut trashed = file("trash", "trash.txt", "trash");
        trashed.trashed = true;
        drive.put(trashed);
        let mounted = mount(&directory, drive.clone(), root(), cache, Duration::from_millis(50)).await.unwrap();

        let path = directory.clone();
        let (listing, mode, size, inode, bytes, old) = spawn_blocking(move || {
            let names: Vec<_> = read_dir(&path).unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect();
            let stat = metadata(path.join("old.txt")).unwrap();
            let bytes = read(path.join("old.txt")).unwrap();
            let old = File::open(path.join("old.txt")).unwrap();
            (names, stat.mode() & 0o777, stat.len(), stat.ino(), bytes, old)
        }).await.unwrap();

        expect(listing) to equal(vec!["old.txt".to_string()])
        expect(mode) to equal(0o444)
        expect(size) to equal(5)
        let first_contents = b"first".to_vec();
        expect(bytes) to equal(first_contents.clone())
        expect(drive.downloads.load(Relaxed)) to equal(1)

        let path = directory.join("new-file");
        let failure = spawn_blocking(move || write(path, "refused")).await.unwrap().unwrap_err();
        expect(failure.kind()) to equal(ErrorKind::ReadOnlyFilesystem)

        drive.put(file("one", "new.txt", "second"));
        drive.record(EventKind::Updated { id: "one".into(), parent: Some("root".into()), trashed: false });
        let path = directory.clone();
        wait_for(move || path.join("new.txt").exists() && !path.join("old.txt").exists()).await;

        let path = directory.join("new.txt");
        let (renamed_inode, current, previous) = spawn_blocking(move || {
            let mut old = old;
            let mut previous = Vec::new();
            old.read_to_end(&mut previous).unwrap();
            (metadata(&path).unwrap().ino(), read(path).unwrap(), previous)
        }).await.unwrap();
        expect(renamed_inode) to equal(inode)
        let second_contents = b"second".to_vec();
        expect(current) to equal(second_contents)
        expect(previous) to equal(first_contents)

        drive.nodes.lock().unwrap().remove("one");
        drive.record(EventKind::Deleted { id: "one".into() });
        let path = directory.join("new.txt");
        wait_for(move || !path.exists()).await;
        expect(mounted.stop().await) to be_ok
        expect(metadata(directory.join("new.txt")).is_err()) to be_true
    }

    expect(sizes_of_a_file_listed_without_one().await) as a_file_listed_without_a_size {
        to show_its_real_size_once_opened { equal((38, 8, 8, 8)) }
    }

    expect(stopping_with_an_open_file().await) as stopping_while_a_file_is_open {
        to unmount_without_waiting_for_it { equal((true, false)) }
    }
}
