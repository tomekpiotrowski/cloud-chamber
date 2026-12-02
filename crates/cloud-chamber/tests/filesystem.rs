mod support;

use std::ffi::CString;
use std::fs::{
    File, OpenOptions, Permissions, create_dir, hard_link, metadata, read, read_dir, remove_dir,
    remove_file, rename, set_permissions, write,
};
use std::io::{Error as IoError, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, chown, symlink};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use cloud_chamber::{Cache, MountOptions, mount, pending_summary};
use drive_sdk::{EventKind, NodeKind};
use lets_expect::lets_expect;
use libc::{
    AT_FDCWD, EEXIST, EINVAL, EIO, EISDIR, ENOTDIR, ENOTEMPTY, ENOTSUP, RENAME_EXCHANGE,
    RENAME_NOREPLACE, SYS_renameat2, syscall,
};
use tempfile::tempdir;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

use support::{FakeDrive, UploadGate, file, folder, revision_data, root};

fn bytes(text: &str) -> Vec<u8> {
    text.as_bytes().to_vec()
}

fn fast_options() -> MountOptions {
    MountOptions {
        event_interval: Duration::from_millis(50),
        upload_debounce: Duration::from_millis(80),
        retry_base: Duration::from_millis(60),
        retry_max: Duration::from_millis(200),
        max_concurrent_uploads: 2,
        notify_after: 5,
    }
}

fn slow_upload_options() -> MountOptions {
    MountOptions {
        event_interval: Duration::from_secs(30),
        upload_debounce: Duration::from_secs(30),
        retry_base: Duration::from_secs(30),
        retry_max: Duration::from_secs(30),
        max_concurrent_uploads: 2,
        notify_after: 5,
    }
}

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
    .expect("the mounted directory did not reach the expected state in time");
}

fn renameat2(old: &Path, new: &Path, flags: u32) -> Result<(), IoError> {
    let old = CString::new(old.as_os_str().as_bytes()).unwrap();
    let new = CString::new(new.as_os_str().as_bytes()).unwrap();
    // SAFETY: Valid NUL-terminated paths passed to Linux renameat2.
    let rc = unsafe {
        syscall(
            SYS_renameat2,
            AT_FDCWD,
            old.as_ptr(),
            AT_FDCWD,
            new.as_ptr(),
            flags,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(IoError::last_os_error())
    }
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
    let mounted = mount(
        &directory,
        drive,
        root(),
        cache,
        temp.path().join("uploads"),
        MountOptions::default(),
    )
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
    let mounted = mount(
        &directory,
        drive,
        root(),
        cache,
        temp.path().join("uploads"),
        MountOptions::default(),
    )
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
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            temp.path().join("uploads"),
            fast_options(),
        )
        .await
        .unwrap();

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
        expect(mode) to equal(0o644)
        expect(size) to equal(5)
        let first_contents = b"first".to_vec();
        expect(bytes) to equal(first_contents.clone())
        expect(drive.downloads.load(Relaxed)) to equal(1)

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

    story create_write_close_uploads_and_keeps_inode {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("hello.txt");
        let (inode_before, pending_read) = spawn_blocking(move || {
            write(&path, b"hello proton").unwrap();
            let ino = metadata(&path).unwrap().ino();
            let contents = read(&path).unwrap();
            (ino, contents)
        })
        .await
        .unwrap();
        expect(pending_read) to equal(bytes("hello proton"))

        let drive_check = drive.clone();
        wait_for(move || drive_check.uploads.lock().unwrap().len() == 1).await;

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let path = directory.join("hello.txt");
        let (inode_after, cached_read) = spawn_blocking(move || {
            (metadata(&path).unwrap().ino(), read(&path).unwrap())
        })
        .await
        .unwrap();
        expect(inode_after) to equal(inode_before)
        expect(cached_read) to equal(bytes("hello proton"))
        // Reading back after upload reused the cached copy without downloading.
        expect(drive.downloads.load(Relaxed)) to equal(0)
        let uploaded = drive.uploads.lock().unwrap()[0].clone();
        expect(uploaded.name) to equal("hello.txt".to_owned())
        expect(uploaded.media_type) to equal("text/plain".to_owned())
        expect(uploaded.contents) to equal(bytes("hello proton"))

        mounted.stop().await.unwrap();
    }

    story read_while_pending_truncate_and_o_trunc_without_download {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("f1", "existing.txt", "rev-0"), b"original contents");
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            temp.path().join("uploads"),
            fast_options(),
        )
        .await
        .unwrap();

        // O_TRUNC overwrite must not trigger a download of rev-0.
        let path = directory.join("existing.txt");
        let (after_overwrite, after_truncate) = spawn_blocking(move || {
            {
                let mut f = OpenOptions::new()
                    .write(true)
                    .truncate(true)
                    .open(&path)
                    .unwrap();
                f.write_all(b"brand new data").unwrap();
            }
            let first = read(&path).unwrap();
            {
                let f = OpenOptions::new().write(true).open(&path).unwrap();
                f.set_len(5).unwrap();
            }
            let second = read(&path).unwrap();
            (first, second)
        })
        .await
        .unwrap();

        expect(after_overwrite) to equal(bytes("brand new data"))
        expect(after_truncate) to equal(bytes("brand"))
        expect(drive.downloads.load(Relaxed)) to equal(0)

        let drive_check = drive.clone();
        wait_for(move || drive_check.revisions.lock().unwrap().len() == 1).await;
        expect(drive.revisions.lock().unwrap()[0].contents.clone()) to equal(bytes("brand"))

        mounted.stop().await.unwrap();
    }

    story editor_save_creates_new_revision_without_uploading_temp_file {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("doc-1", "notes.md", "rev-1"), b"v1");
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let dir_clone = directory.clone();
        let (inode_before, inode_after, contents_after) = spawn_blocking(move || {
            let orig = dir_clone.join("notes.md");
            let tmp = dir_clone.join(".notes.md.tmp");
            let ino_before = metadata(&orig).unwrap().ino();
            write(&tmp, b"v2 from editor").unwrap();
            rename(&tmp, &orig).unwrap();
            let ino_after = metadata(&orig).unwrap().ino();
            let contents = read(&orig).unwrap();
            (ino_before, ino_after, contents)
        })
        .await
        .unwrap();

        expect(inode_after) to equal(inode_before)
        expect(contents_after) to equal(bytes("v2 from editor"))

        let drive_check = drive.clone();
        wait_for(move || drive_check.revisions.lock().unwrap().len() == 1).await;
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        // Temporary name was never uploaded; one new revision was uploaded on doc-1.
        expect(drive.uploads.lock().unwrap().is_empty()) to be_true
        let rev = drive.revisions.lock().unwrap()[0].clone();
        expect(rev.node) to equal("doc-1".to_owned())
        expect(rev.base_revision) to equal("rev-1".to_owned())
        expect(rev.contents) to equal(bytes("v2 from editor"))

        mounted.stop().await.unwrap();
    }

    story revision_conflict_uploads_conflict_copy_and_keeps_original {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("doc-1", "report.txt", "rev-1"), b"initial");
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Open for writing locally (holds writer open so upload cannot start yet).
        let path = directory.join("report.txt");
        let handle = spawn_blocking(move || {
            let mut f = OpenOptions::new().write(true).truncate(true).open(&path).unwrap();
            f.write_all(b"local version").unwrap();
            f
        })
        .await
        .unwrap();

        // Meanwhile another device updates Proton Drive to rev-2.
        drive.put_with_contents(file("doc-1", "report.txt", "rev-2"), b"remote version");

        // Close local writer to trigger upload -> RevisionConflict -> conflict copy.
        spawn_blocking(move || {
            let mut handle = handle;
            handle.flush().unwrap();
            drop(handle);
        })
        .await
        .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        // Original on server is untouched; conflict copy holds local version.
        expect(drive.bytes_of("doc-1")) to equal(Some(bytes("remote version")))
        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].name.starts_with("report (conflict ")) to be_true
        expect(uploads[0].name.ends_with(").txt")) to be_true
        expect(uploads[0].contents.clone()) to equal(bytes("local version"))

        // Both files are visible and readable in the mount.
        let dir_clone = directory.clone();
        let conflict_name = uploads[0].name.clone();
        let (orig_bytes, conflict_bytes) = spawn_blocking(move || {
            (
                read(dir_clone.join("report.txt")).unwrap(),
                read(dir_clone.join(&conflict_name)).unwrap(),
            )
        })
        .await
        .unwrap();
        expect(orig_bytes) to equal(bytes("remote version"))
        expect(conflict_bytes) to equal(bytes("local version"))

        mounted.stop().await.unwrap();
    }

    story new_file_name_collision_uploads_conflict_copy {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Create locally while keeping writer open.
        let path = directory.join("taken.txt");
        let handle = spawn_blocking(move || {
            let mut f = File::create(&path).unwrap();
            f.write_all(b"my local file").unwrap();
            f
        })
        .await
        .unwrap();

        // Someone else creates "taken.txt" on Proton before our upload runs.
        drive.put_with_contents(file("remote-taken", "taken.txt", "rev-remote"), b"from web");
        spawn_blocking(move || drop(handle)).await.unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].name.starts_with("taken (conflict ")) to be_true
        expect(uploads[0].name.ends_with(").txt")) to be_true
        expect(uploads[0].contents.clone()) to equal(bytes("my local file"))

        let dir_clone = directory.clone();
        let conflict_name = uploads[0].name.clone();
        let (remote_bytes, local_bytes) = spawn_blocking(move || {
            (
                read(dir_clone.join("taken.txt")).unwrap(),
                read(dir_clone.join(&conflict_name)).unwrap(),
            )
        })
        .await
        .unwrap();
        expect(remote_bytes) to equal(bytes("from web"))
        expect(local_bytes) to equal(bytes("my local file"))

        mounted.stop().await.unwrap();
    }

    story offline_upload_retries_and_succeeds_when_back_online {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Prime root listing while online, then go offline.
        let dir_clone = directory.clone();
        spawn_blocking(move || {
            let _ = read_dir(&dir_clone).unwrap();
        })
        .await
        .unwrap();
        drive.offline.store(true, Relaxed);

        let path = directory.join("queued.txt");
        spawn_blocking(move || write(&path, b"written offline").unwrap())
            .await
            .unwrap();

        // Wait until at least one failed attempt is recorded on disk.
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().failing >= 1).await;

        // Come back online and verify upload completes.
        drive.offline.store(false, Relaxed);
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        expect(drive.uploads.lock().unwrap().len()) to equal(1)
        expect(drive.uploads.lock().unwrap()[0].contents.clone()) to equal(bytes("written offline"))

        mounted.stop().await.unwrap();
    }

    story folder_operations_rename_chmod_chown_and_unsupported_ops {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("r1", "remote.txt", "rev-1"), b"hello");
        drive.put_with_contents(file("r2", "other.txt", "rev-2"), b"other");
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            slow_upload_options(),
        )
        .await
        .unwrap();

        let dir_clone = directory.clone();
        let results = spawn_blocking(move || {
            let sub = dir_clone.join("sub");
            create_dir(&sub).unwrap();
            let sub_mode = metadata(&sub).unwrap().mode() & 0o777;

            // Create a local file inside sub -> rmdir must return ENOTEMPTY.
            let local_in_sub = sub.join("local.txt");
            write(&local_in_sub, b"local").unwrap();
            let rmdir_nonempty = remove_dir(&sub).unwrap_err().raw_os_error();

            // Unlink local-only file -> succeeds locally, then rmdir works.
            remove_file(&local_in_sub).unwrap();
            remove_dir(&sub).unwrap();

            // Recreate folder, move remote file into it, test RENAME_NOREPLACE and RENAME_EXCHANGE.
            let dest = dir_clone.join("dest");
            create_dir(&dest).unwrap();
            let moved = dest.join("moved.txt");
            rename(dir_clone.join("remote.txt"), &moved).unwrap();

            let noreplace_err =
                renameat2(&dir_clone.join("other.txt"), &moved, RENAME_NOREPLACE)
                    .unwrap_err()
                    .raw_os_error();
            let exchange_err =
                renameat2(&dir_clone.join("other.txt"), &moved, RENAME_EXCHANGE)
                    .unwrap_err()
                    .raw_os_error();
            let dir_over_file = rename(&dest, dir_clone.join("other.txt"))
                .unwrap_err()
                .raw_os_error();
            let file_over_dir = rename(dir_clone.join("other.txt"), &dest)
                .unwrap_err()
                .raw_os_error();

            // chmod and chown succeed (accepted and ignored).
            set_permissions(&moved, Permissions::from_mode(0o700)).unwrap();
            chown(&moved, Some(metadata(&moved).unwrap().uid()), Some(metadata(&moved).unwrap().gid())).unwrap();

            // Symlinks and hard links return ENOTSUP.
            let sym_err = symlink("moved.txt", dest.join("sym"))
                .unwrap_err()
                .raw_os_error();
            let link_err = hard_link(&moved, dest.join("hard"))
                .unwrap_err()
                .raw_os_error();

            // Unlink remote file trashes it on Drive.
            remove_file(&moved).unwrap();

            (
                sub_mode,
                rmdir_nonempty,
                noreplace_err,
                exchange_err,
                dir_over_file,
                file_over_dir,
                sym_err,
                link_err,
            )
        })
        .await
        .unwrap();

        expect(results) to equal((
            0o755,
            Some(ENOTEMPTY),
            Some(EEXIST),
            Some(EINVAL),
            Some(ENOTDIR),
            Some(EISDIR),
            Some(ENOTSUP),
            Some(ENOTSUP),
        ))
        // Remote file was trashed and local file was dropped from queue.
        expect(drive.nodes.lock().unwrap()["r1"].trashed) to be_true
        expect(pending_summary(&uploads_dir).unwrap().pending) to equal(0)

        mounted.stop().await.unwrap();
    }

    story offline_metadata_ops_fail_with_eio_and_leave_tree_unchanged {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("f1", "stay.txt", "rev-1"), b"data");
        drive.put(folder("d1", "root", "empty-dir"));
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            temp.path().join("uploads"),
            slow_upload_options(),
        )
        .await
        .unwrap();

        // Populate listings while online.
        let dir_clone = directory.clone();
        spawn_blocking(move || {
            let _ = read_dir(&dir_clone).unwrap();
            let _ = read_dir(dir_clone.join("empty-dir")).unwrap();
        })
        .await
        .unwrap();

        drive.offline.store(true, Relaxed);

        let dir_clone = directory.clone();
        let (mkdir_err, mv_err, rm_err, rmdir_err, still_there) = spawn_blocking(move || {
            let mkdir_err = create_dir(dir_clone.join("nope")).unwrap_err().raw_os_error();
            let mv_err = rename(dir_clone.join("stay.txt"), dir_clone.join("moved.txt"))
                .unwrap_err()
                .raw_os_error();
            let rm_err = remove_file(dir_clone.join("stay.txt"))
                .unwrap_err()
                .raw_os_error();
            let rmdir_err = remove_dir(dir_clone.join("empty-dir"))
                .unwrap_err()
                .raw_os_error();
            let still_there = dir_clone.join("stay.txt").exists()
                && dir_clone.join("empty-dir").exists()
                && !dir_clone.join("nope").exists();
            (mkdir_err, mv_err, rm_err, rmdir_err, still_there)
        })
        .await
        .unwrap();

        expect(mkdir_err) to equal(Some(EIO))
        expect(mv_err) to equal(Some(EIO))
        expect(rm_err) to equal(Some(EIO))
        expect(rmdir_err) to equal(Some(EIO))
        expect(still_there) to be_true

        mounted.stop().await.unwrap();
    }

    story restart_recovers_pending_file_and_uploads_it {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());

        // First mount with long debounce so file stays pending when we stop.
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache.clone(),
            uploads_dir.clone(),
            slow_upload_options(),
        )
        .await
        .unwrap();
        let path = directory.join("survives.txt");
        spawn_blocking(move || write(&path, b"persisted across restart").unwrap())
            .await
            .unwrap();
        expect(pending_summary(&uploads_dir).unwrap().pending) to equal(1)
        expect(drive.uploads.lock().unwrap().is_empty()) to be_true
        mounted.stop().await.unwrap();

        // Second mount: pending file is listed right away and then uploaded.
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let dir_clone = directory.clone();
        let (listed, bytes_read) = spawn_blocking(move || {
            let names: Vec<_> = read_dir(&dir_clone)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            let bytes = read(dir_clone.join("survives.txt")).unwrap();
            (names, bytes)
        })
        .await
        .unwrap();
        expect(listed) to equal(vec!["survives.txt".to_owned()])
        expect(bytes_read) to equal(bytes("persisted across restart"))

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;
        expect(drive.uploads.lock().unwrap().len()) to equal(1)
        expect(drive.uploads.lock().unwrap()[0].contents.clone()) to equal(bytes("persisted across restart"))

        mounted.stop().await.unwrap();
    }

    story reopening_for_write_during_upload_cancels_and_uploads_newer_contents {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let gate = UploadGate::new();
        drive.set_upload_gate(gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("edited.txt");
        spawn_blocking(move || write(&path, b"first draft").unwrap())
            .await
            .unwrap();

        // Wait until the first upload has actually started and paused at the gate.
        timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("upload did not start");

        // Reopen for writing while the first upload is in flight, write newer contents.
        let path = directory.join("edited.txt");
        spawn_blocking(move || write(&path, b"second draft").unwrap())
            .await
            .unwrap();
        gate.disarm();

        // Wait for queue to drain; only the newer contents should have been uploaded.
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].contents.clone()) to equal(bytes("second draft"))

        mounted.stop().await.unwrap();
    }

    story missing_parent_uploads_conflict_copy_to_my_files {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put(folder("sub-1", "root", "sub"));
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("sub").join("orphan.txt");
        let handle = spawn_blocking(move || {
            let mut f = File::create(&path).unwrap();
            f.write_all(b"saved from deleted folder").unwrap();
            f
        })
        .await
        .unwrap();

        // Folder is deleted elsewhere before upload runs.
        drive.trash_remote("sub-1");
        spawn_blocking(move || drop(handle)).await.unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].parent.clone()) to equal("root".to_owned())
        expect(uploads[0].name.starts_with("orphan (conflict ")) to be_true
        expect(uploads[0].name.ends_with(").txt")) to be_true
        expect(uploads[0].contents.clone()) to equal(bytes("saved from deleted folder"))

        mounted.stop().await.unwrap();
    }

    story renaming_local_file_during_upload_uploads_under_new_name {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let gate = UploadGate::new();
        drive.set_upload_gate(gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let old_path = directory.join("before.txt");
        let inode_before = spawn_blocking(move || {
            write(&old_path, b"moving while uploading").unwrap();
            metadata(&old_path).unwrap().ino()
        })
        .await
        .unwrap();

        timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("upload did not start");

        let dir_clone = directory.clone();
        spawn_blocking(move || {
            rename(dir_clone.join("before.txt"), dir_clone.join("after.txt")).unwrap();
        })
        .await
        .unwrap();
        gate.disarm();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let dir_clone = directory.clone();
        let (inode_after, contents, old_exists) = spawn_blocking(move || {
            (
                metadata(dir_clone.join("after.txt")).unwrap().ino(),
                read(dir_clone.join("after.txt")).unwrap(),
                dir_clone.join("before.txt").exists(),
            )
        })
        .await
        .unwrap();

        expect(inode_after) to equal(inode_before)
        expect(contents) to equal(bytes("moving while uploading"))
        expect(old_exists) to be_false
        expect(drive.find_by_name("root", "before.txt").is_none()) to be_true
        expect(drive.find_by_name("root", "after.txt").is_some()) to be_true

        mounted.stop().await.unwrap();
    }

    story renaming_local_file_while_upload_is_finishing_moves_remote_node {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let node_gate = UploadGate::new();
        drive.set_node_gate(node_gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let old_path = directory.join("original.txt");
        let inode_before = spawn_blocking(move || {
            write(&old_path, b"renamed while finishing").unwrap();
            metadata(&old_path).unwrap().ino()
        })
        .await
        .unwrap();

        // Wait until upload_file already committed on FakeDrive and finish_upload
        // is paused inside drive.node().
        timeout(Duration::from_secs(5), node_gate.started.notified())
            .await
            .expect("finish_upload did not reach drive.node");

        let dir_clone = directory.clone();
        spawn_blocking(move || {
            rename(dir_clone.join("original.txt"), dir_clone.join("renamed.txt")).unwrap();
        })
        .await
        .unwrap();
        node_gate.disarm();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let dir_clone = directory.clone();
        let (inode_after, contents, old_exists) = spawn_blocking(move || {
            (
                metadata(dir_clone.join("renamed.txt")).unwrap().ino(),
                read(dir_clone.join("renamed.txt")).unwrap(),
                dir_clone.join("original.txt").exists(),
            )
        })
        .await
        .unwrap();

        expect(inode_after) to equal(inode_before)
        expect(contents) to equal(bytes("renamed while finishing"))
        expect(old_exists) to be_false
        expect(drive.find_by_name("root", "original.txt").is_none()) to be_true
        expect(drive.find_by_name("root", "renamed.txt").is_some()) to be_true
        // Bytes were uploaded once and served from cache without downloading.
        expect(drive.uploads.lock().unwrap().len()) to equal(1)
        expect(drive.revisions.lock().unwrap().is_empty()) to be_true
        expect(drive.downloads.load(Relaxed)) to equal(0)

        mounted.stop().await.unwrap();
    }

    story deleting_local_file_during_upload_removes_it_everywhere {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let node_gate = UploadGate::new();
        drive.set_node_gate(node_gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("ephemeral.txt");
        spawn_blocking(move || write(&path, b"delete me").unwrap())
            .await
            .unwrap();

        timeout(Duration::from_secs(5), node_gate.started.notified())
            .await
            .expect("finish_upload did not reach drive.node");

        let path = directory.join("ephemeral.txt");
        spawn_blocking(move || remove_file(&path).unwrap())
            .await
            .unwrap();
        node_gate.disarm();

        // Wait until the orphan uploaded node is trashed on FakeDrive.
        let drive_check = drive.clone();
        wait_for(move || drive_check.find_by_name("root", "ephemeral.txt").is_none()).await;

        expect(pending_summary(&uploads_dir).unwrap().pending) to equal(0)
        let path = directory.join("ephemeral.txt");
        let still_exists = spawn_blocking(move || path.exists()).await.unwrap();
        expect(still_exists) to be_false

        mounted.stop().await.unwrap();
    }

    story remote_trash_of_file_with_pending_edit_keeps_conflict_copy {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.allow_upload_on_trashed.store(true, Relaxed);
        drive.put_with_contents(file("f1", "notes.txt", "rev-1"), b"original");

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Edit the file while holding a writer open so the upload waits.
        let path = directory.join("notes.txt");
        let handle = spawn_blocking(move || {
            let mut f = OpenOptions::new().write(true).truncate(true).open(&path).unwrap();
            f.write_all(b"unsaved local edit").unwrap();
            f
        })
        .await
        .unwrap();

        // Another device trashes the file on Proton Drive.
        drive.trash_remote("f1");
        drive.record(EventKind::Updated {
            id: "f1".into(),
            parent: Some("root".into()),
            trashed: true,
        });

        // A conflict copy appears immediately in the mount even before the writer closes.
        let dir_check = directory.clone();
        wait_for(move || {
            read_dir(&dir_check)
                .unwrap()
                .filter_map(Result::ok)
                .any(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name.starts_with("notes (conflict ") && name.ends_with(").txt")
                })
        })
        .await;

        spawn_blocking(move || drop(handle)).await.unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        // No revision was uploaded onto the trashed node; instead a conflict copy was uploaded.
        expect(drive.revisions.lock().unwrap().is_empty()) to be_true
        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].name.starts_with("notes (conflict ")) to be_true
        expect(uploads[0].name.ends_with(").txt")) to be_true
        expect(uploads[0].contents.clone()) to equal(bytes("unsaved local edit"))

        let conflict_path = directory.join(&uploads[0].name);
        let conflict_bytes = spawn_blocking(move || read(&conflict_path).unwrap())
            .await
            .unwrap();
        expect(conflict_bytes) to equal(bytes("unsaved local edit"))

        mounted.stop().await.unwrap();
    }

    story remote_trash_of_folder_with_pending_file_relocates_to_my_files {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.allow_upload_on_trashed.store(true, Relaxed);
        drive.put(folder("d1", "root", "work"));

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Create a local file inside work/ while holding it open.
        let path = directory.join("work").join("draft.txt");
        let handle = spawn_blocking(move || {
            let mut f = File::create(&path).unwrap();
            f.write_all(b"precious draft").unwrap();
            f
        })
        .await
        .unwrap();

        // Another device trashes the folder on Proton Drive.
        drive.trash_remote("d1");
        drive.record(EventKind::Updated {
            id: "d1".into(),
            parent: Some("root".into()),
            trashed: true,
        });

        let dir_check = directory.clone();
        wait_for(move || {
            !dir_check.join("work").exists()
                && read_dir(&dir_check)
                    .unwrap()
                    .filter_map(Result::ok)
                    .any(|entry| {
                        let name = entry.file_name().to_string_lossy().into_owned();
                        name.starts_with("draft (conflict ") && name.ends_with(").txt")
                    })
        })
        .await;

        spawn_blocking(move || drop(handle)).await.unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].parent.clone()) to equal("root".to_owned())
        expect(uploads[0].name.starts_with("draft (conflict ")) to be_true
        expect(uploads[0].name.ends_with(").txt")) to be_true
        expect(uploads[0].contents.clone()) to equal(bytes("precious draft"))

        mounted.stop().await.unwrap();
    }

    story stale_node_metadata_after_upload_keeps_new_revision_and_cache {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let original = file("f1", "stale.txt", "rev-1");
        drive.put_with_contents(original.clone(), b"old contents");

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // Prime the listing before arming the stale node response for the upload.
        let path = directory.join("stale.txt");
        let _ = spawn_blocking(move || metadata(&path).unwrap())
            .await
            .unwrap();

        // Simulate metadata cache returning the old revision right after upload.
        let mut stale = original;
        if let NodeKind::File(revision) = &mut stale.kind {
            revision.claimed_size = Some(12);
        }
        drive.set_stale_node_after_upload(stale);

        let path = directory.join("stale.txt");
        spawn_blocking(move || write(&path, b"first update").unwrap())
            .await
            .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        // Reading back must hit the cached new revision without downloading old contents.
        let path = directory.join("stale.txt");
        let read_back = spawn_blocking(move || read(&path).unwrap())
            .await
            .unwrap();
        expect(read_back) to equal(bytes("first update"))
        expect(drive.downloads.load(Relaxed)) to equal(0)

        // A second edit must build on the new revision rather than conflicting.
        let path = directory.join("stale.txt");
        spawn_blocking(move || write(&path, b"second update").unwrap())
            .await
            .unwrap();

        let drive_check = drive.clone();
        wait_for(move || drive_check.revisions.lock().unwrap().len() == 2).await;
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let revisions = drive.revisions.lock().unwrap().clone();
        expect(revisions[1].base_revision.clone()) to equal(revisions[0].new_revision.clone())
        expect(revisions[1].contents.clone()) to equal(bytes("second update"))
        expect(drive.uploads.lock().unwrap().is_empty()) to be_true

        mounted.stop().await.unwrap();
    }

    story restart_mid_upload_recovers_without_conflict_copy {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        let gate = UploadGate::new();
        drive.set_upload_gate(gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache.clone(),
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("midflight.txt");
        spawn_blocking(move || write(&path, b"interrupted upload").unwrap())
            .await
            .unwrap();

        timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("upload did not start");

        // Stop the mount while the upload is in flight.
        mounted.stop().await.unwrap();
        gate.disarm();
        expect(pending_summary(&uploads_dir).unwrap().pending) to equal(1)
        expect(drive.uploads.lock().unwrap().is_empty()) to be_true

        // Mount again; the file must upload cleanly under its original name.
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(1)
        expect(uploads[0].name.clone()) to equal("midflight.txt".to_owned())
        expect(uploads[0].contents.clone()) to equal(bytes("interrupted upload"))

        mounted.stop().await.unwrap();
    }

    story rename_remote_over_remote_trashes_target_and_keeps_source_on_move_failure {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("r1", "a.txt", "rev-a"), b"from a");
        drive.put_with_contents(file("r2", "b.txt", "rev-b"), b"from b");
        drive.put_with_contents(file("r3", "c.txt", "rev-c"), b"from c");

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            temp.path().join("uploads"),
            slow_upload_options(),
        )
        .await
        .unwrap();

        // Successful replace: target r2 is trashed, r1 takes its name.
        let dir_clone = directory.clone();
        let replaced_bytes = spawn_blocking(move || {
            rename(dir_clone.join("a.txt"), dir_clone.join("b.txt")).unwrap();
            read(dir_clone.join("b.txt")).unwrap()
        })
        .await
        .unwrap();

        expect(replaced_bytes) to equal(bytes("from a"))
        expect(drive.nodes.lock().unwrap()["r2"].trashed) to be_true
        expect(drive.find_by_name("root", "b.txt").map(|n| n.id)) to equal(Some("r1".to_owned()))

        // Move failure after trash: target r3 is in trash (recoverable) and source stays in place.
        drive.fail_move_once.store(true, Relaxed);
        let dir_clone = directory.clone();
        let (move_err, source_still_there, source_bytes) = spawn_blocking(move || {
            let err = rename(dir_clone.join("b.txt"), dir_clone.join("c.txt"))
                .unwrap_err()
                .raw_os_error();
            let exists = dir_clone.join("b.txt").exists();
            let data = read(dir_clone.join("b.txt")).unwrap();
            (err, exists, data)
        })
        .await
        .unwrap();

        expect(move_err) to equal(Some(EIO))
        expect(source_still_there) to be_true
        expect(source_bytes) to equal(bytes("from a"))
        expect(drive.nodes.lock().unwrap()["r3"].trashed) to be_true
        expect(drive.find_by_name("root", "b.txt").map(|n| n.id)) to equal(Some("r1".to_owned()))

        mounted.stop().await.unwrap();
    }

    story editor_save_over_pending_revision_replaces_pending_entry_and_keeps_base_revision {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put_with_contents(file("doc-1", "doc.txt", "rev-1"), b"v1");
        let gate = UploadGate::new();
        drive.set_upload_gate(gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        // First edit puts a pending revision on doc-1 and starts uploading (paused at gate).
        let path = directory.join("doc.txt");
        spawn_blocking(move || write(&path, b"v2 direct edit").unwrap())
            .await
            .unwrap();

        timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("initial revision upload did not start");

        // Now an editor saves via temp file + rename over the already-pending doc.txt.
        let dir_clone = directory.clone();
        let contents_after = spawn_blocking(move || {
            let tmp = dir_clone.join(".doc.txt.tmp");
            let orig = dir_clone.join("doc.txt");
            write(&tmp, b"v3 editor save").unwrap();
            rename(&tmp, &orig).unwrap();
            read(&orig).unwrap()
        })
        .await
        .unwrap();
        expect(contents_after) to equal(bytes("v3 editor save"))
        expect(pending_summary(&uploads_dir).unwrap().pending) to equal(1)

        gate.disarm();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        expect(drive.uploads.lock().unwrap().is_empty()) to be_true
        let revisions = drive.revisions.lock().unwrap().clone();
        expect(revisions.len()) to equal(1)
        expect(revisions[0].node.clone()) to equal("doc-1".to_owned())
        expect(revisions[0].base_revision.clone()) to equal("rev-1".to_owned())
        expect(revisions[0].contents.clone()) to equal(bytes("v3 editor save"))

        mounted.stop().await.unwrap();
    }

    story nested_uploads_check_direct_parent_once_and_ignore_unreadable_parent {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put(folder("d1", "root", "d1"));
        drive.put(folder("d2", "d1", "d2"));
        drive.put(folder("d3", "d2", "d3"));
        drive.put(folder("d4", "d3", "d4"));
        drive.put(folder("u1", "root", "unreadable"));
        drive.unreadable_nodes.lock().unwrap().push("u1".into());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let deep = directory.join("d1").join("d2").join("d3").join("d4");
        spawn_blocking(move || {
            write(deep.join("a.txt"), b"one").unwrap();
            write(deep.join("b.txt"), b"two").unwrap();
            write(deep.join("c.txt"), b"three").unwrap();
        })
        .await
        .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        let lookups = drive.node_lookups.lock().unwrap().clone();
        let d4_lookups = lookups.iter().filter(|id| id.as_str() == "d4").count();
        let ancestor_lookups = lookups
            .iter()
            .filter(|id| matches!(id.as_str(), "d1" | "d2" | "d3"))
            .count();
        expect(ancestor_lookups) to equal(0)
        // Direct parent d4 is checked at most once per concurrent worker slot
        // before upload (alive cache covers subsequent pre-upload checks) plus
        // one uncached confirmation per completed upload (never walked up).
        expect(d4_lookups <= 5) to be_true
        expect(drive.uploads.lock().unwrap().len()) to equal(3)

        // An unreadable parent (`drive.node` returning Ok(None)) must not trash
        // a successful upload or relocate it to My Files.
        let path = directory.join("unreadable").join("keep.txt");
        spawn_blocking(move || write(&path, b"still here").unwrap())
            .await
            .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        expect(drive.find_by_name("u1", "keep.txt").is_some()) to be_true
        expect(drive.find_by_name("root", "keep.txt").is_none()) to be_true
        let uploads = drive.uploads.lock().unwrap().clone();
        expect(uploads.len()) to equal(4)
        expect(uploads[3].parent.clone()) to equal("u1".to_owned())
        expect(uploads[3].name.clone()) to equal("keep.txt".to_owned())

        mounted.stop().await.unwrap();
    }

    story pending_move_survives_restart_and_folder_reread {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.put(folder("from", "root", "from"));
        drive.put(folder("to", "root", "to"));
        let node_gate = UploadGate::new();
        drive.set_node_gate(node_gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache.clone(),
            uploads_dir.clone(),
            MountOptions {
                retry_base: Duration::from_secs(30),
                retry_max: Duration::from_secs(30),
                ..fast_options()
            },
        )
        .await
        .unwrap();

        let dir_clone = directory.clone();
        spawn_blocking(move || {
            let _ = read_dir(dir_clone.join("to")).unwrap();
            write(dir_clone.join("from").join("before.txt"), b"moved data").unwrap();
        })
        .await
        .unwrap();

        // First drive.node() is the direct-parent check for `from`; release it
        // and arm a second gate for finish_upload's drive.node(&uploaded.node).
        timeout(Duration::from_secs(5), node_gate.started.notified())
            .await
            .expect("parent check did not run");
        let finish_gate = UploadGate::new();
        drive.set_node_gate(finish_gate.clone());
        node_gate.disarm();

        timeout(Duration::from_secs(5), finish_gate.started.notified())
            .await
            .expect("finish_upload did not reach drive.node");

        // Block the background move so Target::Move persists on disk across restart.
        drive.fail_move_once.store(true, Relaxed);
        let dir_clone = directory.clone();
        spawn_blocking(move || {
            rename(
                dir_clone.join("from").join("before.txt"),
                dir_clone.join("to").join("after.txt"),
            )
            .unwrap();
        })
        .await
        .unwrap();
        finish_gate.disarm();

        // Wait until the first move attempt fails and is persisted with retry backoff.
        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().failing >= 1).await;
        mounted.stop().await.unwrap();

        // Restart with long retry/move delay while keeping move failing on Proton:
        // reading both folders must show the file at `to/after.txt`, never `from/before.txt`.
        drive.fail_move_once.store(true, Relaxed);
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache.clone(),
            uploads_dir.clone(),
            slow_upload_options(),
        )
        .await
        .unwrap();

        let dir_clone = directory.clone();
        let (from_names, to_names, data) = spawn_blocking(move || {
            let from_names: Vec<_> = read_dir(dir_clone.join("from"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            let to_names: Vec<_> = read_dir(dir_clone.join("to"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            let data = read(dir_clone.join("to").join("after.txt")).unwrap();
            (from_names, to_names, data)
        })
        .await
        .unwrap();

        expect(from_names) to equal(Vec::<String>::new())
        expect(to_names) to equal(vec!["after.txt".to_owned()])
        expect(data) to equal(bytes("moved data"))
        expect(drive.find_by_name("from", "before.txt").is_some()) to be_true
        mounted.stop().await.unwrap();

        // Remount with fast retries and move allowed: background move completes cleanly.
        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;
        expect(drive.find_by_name("from", "before.txt").is_none()) to be_true
        expect(drive.find_by_name("to", "after.txt").is_some()) to be_true

        mounted.stop().await.unwrap();
    }

    story folder_trashed_while_upload_in_flight_relocates_to_my_files {
        let temp = tempdir().unwrap();
        let directory = temp.path().join("mount");
        create_dir(&directory).unwrap();
        let uploads_dir = temp.path().join("uploads");
        let cache = Arc::new(Cache::new(temp.path().join("cache"), 10_000).unwrap());
        let drive = Arc::new(FakeDrive::default());
        drive.allow_upload_on_trashed.store(true, Relaxed);
        drive.put(folder("work-1", "root", "work"));
        let gate = UploadGate::new();
        drive.set_upload_gate(gate.clone());

        let mounted = mount(
            &directory,
            drive.clone(),
            root(),
            cache,
            uploads_dir.clone(),
            fast_options(),
        )
        .await
        .unwrap();

        let path = directory.join("work").join("report.txt");
        spawn_blocking(move || write(&path, b"uploaded while folder trashed").unwrap())
            .await
            .unwrap();

        // Wait until the pre-upload parent check passed and upload_file is in flight.
        timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("upload did not start");

        // Trash the folder on Proton Drive without delivering an event yet.
        drive.trash_remote("work-1");
        gate.disarm();

        let uploads_check = uploads_dir.clone();
        wait_for(move || pending_summary(&uploads_check).unwrap().pending == 0).await;

        // The first upload into the trashed folder was discarded and a conflict
        // copy was uploaded to My Files root instead.
        expect(drive.find_by_name("work-1", "report.txt").is_none()) to be_true
        let root_uploads: Vec<_> = drive
            .uploads
            .lock()
            .unwrap()
            .iter()
            .filter(|upload| upload.parent == "root")
            .cloned()
            .collect();
        expect(root_uploads.len()) to equal(1)
        expect(root_uploads[0].name.starts_with("report (conflict ")) to be_true
        expect(root_uploads[0].name.ends_with(").txt")) to be_true
        expect(root_uploads[0].contents.clone()) to equal(bytes("uploaded while folder trashed"))

        let conflict_path = directory.join(&root_uploads[0].name);
        let conflict_bytes = spawn_blocking(move || read(&conflict_path).unwrap())
            .await
            .unwrap();
        expect(conflict_bytes) to equal(bytes("uploaded while folder trashed"))

        mounted.stop().await.unwrap();
    }

    expect(sizes_of_a_file_listed_without_one().await) as a_file_listed_without_a_size {
        to show_its_real_size_once_opened { equal((38, 8, 8, 8)) }
    }

    expect(stopping_with_an_open_file().await) as stopping_while_a_file_is_open {
        to unmount_without_waiting_for_it { equal((true, false)) }
    }
}
