#[allow(dead_code)]
mod support;

use std::fs::{create_dir_all, read_dir, read_to_string, write};
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use drive_mount::Cache;
use lets_expect::lets_expect;
use tempfile::tempdir;
use tokio::join;
use tokio::time::sleep;

use support::{FakeDrive, revision_data};

/// Whether two opens made at once both worked, and the downloads they took.
async fn opened_twice_at_once() -> (bool, bool, usize) {
    let temp = tempdir().unwrap();
    let cache = Cache::new(temp.path().join("files"), 1024).unwrap();
    let drive = FakeDrive::default();
    let revision = revision_data("contents");
    let (first, second) = join!(
        cache.acquire(&drive, &revision),
        cache.acquire(&drive, &revision)
    );
    (first.is_ok(), second.is_ok(), drive.downloads.load(Relaxed))
}

/// Whether opening a file of another size than listed worked, and what stayed.
async fn opened_with_the_wrong_size() -> (bool, u64) {
    let temp = tempdir().unwrap();
    let path = temp.path().join("files");
    let cache = Cache::new(path.clone(), 1024).unwrap();
    let mut revision = revision_data("contents");
    revision.claimed_size = Some(40);
    let opened = cache.acquire(&FakeDrive::default(), &revision).await;
    (opened.is_ok(), Cache::size(&path).unwrap())
}

/// The bytes kept after cleaning a cache which holds two files of four bytes.
async fn size_after_cleanup(limit: u64, held_open: bool) -> u64 {
    let temp = tempdir().unwrap();
    let path = temp.path().join("files");
    let cache = Cache::new(path.clone(), limit).unwrap();
    let drive = FakeDrive::default();
    let mut open = Vec::new();
    for revision in ["1111", "2222"] {
        let file = cache
            .acquire(&drive, &revision_data(revision))
            .await
            .unwrap();
        if held_open {
            open.push(file);
        }
    }
    cache.evict().unwrap();
    Cache::size(&path).unwrap()
}

/// The contents after reopening a cached file which was cut short, and the
/// downloads made.
async fn reopened_after_damage() -> (String, usize) {
    let temp = tempdir().unwrap();
    let path = temp.path().join("files");
    let cache = Cache::new(path.clone(), 1024).unwrap();
    let drive = FakeDrive::default();
    let revision = revision_data("contents");
    drop(cache.acquire(&drive, &revision).await.unwrap());
    let cached = read_dir(&path).unwrap().next().unwrap().unwrap().path();
    write(&cached, "con").unwrap();
    cache.acquire(&drive, &revision).await.unwrap();
    (
        read_to_string(&cached).unwrap(),
        drive.downloads.load(Relaxed),
    )
}

/// Whether a download left unfinished is still there once the cache is opened.
fn unfinished_download_survives() -> bool {
    let temp = tempdir().unwrap();
    let path = temp.path().join("files");
    let unfinished = path.join(".download-abandoned");
    create_dir_all(&unfinished).unwrap();
    write(unfinished.join("download"), "part").unwrap();
    Cache::new(path, 1024).unwrap();
    unfinished.exists()
}

fn size_of_an_absent_cache() -> u64 {
    let temp = tempdir().unwrap();
    Cache::size(&temp.path().join("absent")).unwrap()
}

lets_expect! { #tokio_test
    expect(opened_twice_at_once().await) as two_opens_at_once {
        to share_a_download { equal((true, true, 1)) }
    }

    story failure_leaves_no_cache_file_and_can_be_retried {
        let temp = tempdir().unwrap();
        let path = temp.path().join("files");
        let cache = Cache::new(path.clone(), 1024).unwrap();
        let drive = FakeDrive::default();
        let revision = revision_data("contents");
        drive.fail_once.store(1, Relaxed);

        expect(cache.acquire(&drive, &revision).await) to be_err
        expect(Cache::size(&path).unwrap()) to equal(0)
        expect(cache.acquire(&drive, &revision).await) to be_ok
        expect(Cache::size(&path).unwrap()) to equal(8)
        expect(drive.downloads.load(Relaxed)) to equal(2)
    }

    expect(opened_with_the_wrong_size().await) as a_file_of_the_wrong_size {
        to be_refused_and_not_kept { equal((false, 0)) }
    }

    expect(size_after_cleanup(limit, held_open).await) as cleaning_the_cache {
        let held_open = false;

        when(limit = 8) as it_is_within_the_limit to equal(8)
        when(limit = 0) as it_is_over_the_limit to equal(0)
        when(limit = 0, held_open = true) as every_file_is_open to equal(8)
    }

    story evicts_the_oldest_closed_files {
        let temp = tempdir().unwrap();
        let path = temp.path().join("files");
        let cache = Cache::new(path.clone(), 8).unwrap();
        let drive = FakeDrive::default();
        let pinned_revision = revision_data("1111");
        let closed_revision = revision_data("2222");
        let recent_revision = revision_data("3333");

        let pin = cache.acquire(&drive, &pinned_revision).await.unwrap();
        let closed = cache.acquire(&drive, &closed_revision).await.unwrap();
        expect(cache.evict()) to be_ok
        expect(Cache::size(&path).unwrap()) to equal(8)
        drop(closed);
        sleep(Duration::from_millis(10)).await;
        let recent = cache.acquire(&drive, &recent_revision).await.unwrap();
        expect(cache.evict()) to be_ok
        expect(Cache::size(&path).unwrap()) to equal(8)

        drop(recent);
        drop(pin);
        expect(cache.acquire(&drive, &recent_revision).await) to be_ok
        expect(drive.downloads.load(Relaxed)) to equal(3)
        expect(cache.acquire(&drive, &closed_revision).await) to be_ok
        expect(drive.downloads.load(Relaxed)) to equal(4)
    }

    story evicts_after_a_file_larger_than_the_cache_is_closed {
        let temp = tempdir().unwrap();
        let path = temp.path().join("files");
        let cache = Cache::new(path.clone(), 0).unwrap();
        let drive = FakeDrive::default();
        let open = cache.acquire(&drive, &revision_data("contents")).await.unwrap();

        expect(cache.evict()) to be_ok
        expect(Cache::size(&path).unwrap()) to equal(8)
        drop(open);
        expect(cache.evict()) to be_ok
        expect(Cache::size(&path).unwrap()) to equal(0)
    }

    expect(reopened_after_damage().await) as a_damaged_cached_file {
        to be_downloaded_again { equal(("contents".to_owned(), 2)) }
    }

    expect(unfinished_download_survives()) as an_unfinished_download {
        to be_false
    }

    expect(size_of_an_absent_cache()) as an_absent_cache {
        to equal(0)
    }
}
