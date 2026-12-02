use std::fs::{File, read, write};
use std::time::{Duration, UNIX_EPOCH};

use chrono::{DateTime, Local, TimeZone};
use lets_expect::lets_expect;
use tempfile::tempdir;

use super::{
    Queue, Record, Summary, Target, Timestamp, clone_or_copy, conflict_name, discard_pending,
    notification_text, pending_summary, retry_delay,
};

fn new_record(id: &str, name: &str) -> Record {
    Record {
        id: id.into(),
        target: Target::New {
            parent: "root".into(),
            name: name.into(),
        },
        modified: Some(Timestamp::from_system_time(
            UNIX_EPOCH + Duration::new(1_700_000_000, 500),
        )),
        attempts: 0,
        last_error: None,
    }
}

fn revision_record(id: &str, name: &str, attempts: u32, error: Option<&str>) -> Record {
    Record {
        id: id.into(),
        target: Target::Revision {
            node: "node-1".into(),
            base_revision: "rev-1".into(),
            name: name.into(),
            parent: "root".into(),
        },
        modified: Some(Timestamp::from_system_time(
            UNIX_EPOCH + Duration::from_secs(42),
        )),
        attempts,
        last_error: error.map(str::to_owned),
    }
}

fn fixed_time() -> DateTime<Local> {
    Local.with_ymd_and_hms(2026, 11, 30, 14, 5, 0).unwrap()
}

fn round_trip_records() -> (Vec<Record>, Summary) {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("uploads");
    let (queue, initial) = Queue::open(dir.clone()).unwrap();
    assert!(initial.is_empty());

    let first = new_record("aaa", "draft.txt");
    let second = revision_record("bbb", "report.pdf", 2, Some("offline"));
    write(queue.data_path(&first.id), b"hello").unwrap();
    queue.save_record(&first).unwrap();
    write(queue.data_path(&second.id), b"world").unwrap();
    queue.save_record(&second).unwrap();

    let summary = pending_summary(&dir).unwrap();
    let (_, loaded) = Queue::open(dir).unwrap();
    (loaded, summary)
}

fn crash_recovery() -> (Vec<String>, bool, bool, bool) {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("uploads");
    let (queue, _) = Queue::open(dir.clone()).unwrap();

    // Valid pair.
    let valid = new_record("good", "ok.txt");
    write(queue.data_path("good"), b"ok").unwrap();
    queue.save_record(&valid).unwrap();

    // Data without record (crash before commit).
    write(queue.data_path("orphan-data"), b"partial").unwrap();

    // Record without data.
    let missing_data = new_record("orphan-record", "lost.txt");
    queue.save_record(&missing_data).unwrap();

    // Leftover temp file.
    let temp_file = dir.join(".tmp-leftover.json");
    write(&temp_file, b"{").unwrap();

    let (_, loaded) = Queue::open(dir.clone()).unwrap();
    (
        loaded.into_iter().map(|record| record.id).collect(),
        queue.data_path("orphan-data").exists(),
        queue.record_path("orphan-record").exists(),
        temp_file.exists(),
    )
}

fn cloned_bytes() -> Vec<u8> {
    let temp = tempdir().unwrap();
    let src_path = temp.path().join("src");
    let dst_path = temp.path().join("dst");
    let data = b"copy me safely".repeat(5_000);
    write(&src_path, &data).unwrap();
    let src = File::open(&src_path).unwrap();
    let dst = File::create(&dst_path).unwrap();
    clone_or_copy(&src, &dst).unwrap();
    drop(dst);
    let copied = read(&dst_path).unwrap();
    assert_eq!(copied, data);
    copied
}

fn discarded_summary() -> Summary {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("uploads");
    let (queue, _) = Queue::open(dir.clone()).unwrap();
    write(queue.data_path("a"), b"x").unwrap();
    queue.save_record(&new_record("a", "a.txt")).unwrap();
    discard_pending(&dir).unwrap();
    pending_summary(&dir).unwrap()
}

lets_expect! {
    expect(round_trip_records()) as saving_and_loading_records {
        to preserve_both_target_types_and_summary {
            equal((
                vec![
                    new_record("aaa", "draft.txt"),
                    revision_record("bbb", "report.pdf", 2, Some("offline")),
                ],
                Summary {
                    pending: 2,
                    failing: 1,
                    last_error: Some("offline".into()),
                },
            ))
        }
    }

    expect(crash_recovery()) as recovering_after_a_crash {
        to keep_valid_entries_and_clean_leftovers {
            equal((vec!["good".to_owned()], false, false, false))
        }
    }

    expect(pending_summary(&tempdir().unwrap().path().join("missing")).unwrap()) as an_absent_queue {
        to report_nothing_pending { equal(Summary::default()) }
    }

    expect(discarded_summary()) as discarding_pending_uploads {
        to clear_the_queue { equal(Summary::default()) }
    }

    expect(retry_delay(Duration::from_secs(5), Duration::from_secs(600), attempts)) as the_retry_wait {
        when(attempts = 0) as nothing_failed to equal(Duration::ZERO)
        when(attempts = 1) as the_first_failure to equal(Duration::from_secs(5))
        when(attempts = 2) as the_second_failure to equal(Duration::from_secs(10))
        when(attempts = 3) as the_third_failure to equal(Duration::from_secs(20))
        when(attempts = 7) as the_seventh_failure to equal(Duration::from_secs(320))
        when(attempts = 8) as the_eighth_failure_hits_the_cap to equal(Duration::from_secs(600))
        when(attempts = u32::MAX) as very_many_failures to equal(Duration::from_secs(600))
    }

    expect(conflict_name(name, fixed_time())) as a_conflict_copy_name {
        when(name = "notes.txt") as it_has_an_extension {
            to insert_before_the_extension { equal("notes (conflict 2026-11-30 14.05).txt".to_owned()) }
        }

        when(name = "archive.tar.gz") as it_has_multiple_dots {
            to insert_before_the_last_extension { equal("archive.tar (conflict 2026-11-30 14.05).gz".to_owned()) }
        }

        when(name = "README") as it_has_no_extension {
            to append_the_suffix { equal("README (conflict 2026-11-30 14.05)".to_owned()) }
        }

        when(name = ".bashrc") as it_is_a_dotfile {
            to keep_the_dotfile_name_intact { equal(".bashrc (conflict 2026-11-30 14.05)".to_owned()) }
        }

        when(name = "trailing.") as it_ends_with_a_dot {
            to append_the_suffix { equal("trailing. (conflict 2026-11-30 14.05)".to_owned()) }
        }
    }

    story conflict_names_near_255_bytes_stay_within_the_limit {
        let long_ascii = format!("{}.txt", "a".repeat(251));
        let renamed = conflict_name(&long_ascii, fixed_time());
        expect(renamed.len() <= 255) to be_true
        expect(renamed.ends_with(" (conflict 2026-11-30 14.05).txt")) to be_true

        let long_utf8 = format!("{}.md", "ą".repeat(126));
        let renamed_utf8 = conflict_name(&long_utf8, fixed_time());
        expect(renamed_utf8.len() <= 255) to be_true
        expect(renamed_utf8.ends_with(" (conflict 2026-11-30 14.05).md")) to be_true

        let huge_ext = format!("a.{}", "b".repeat(250));
        let renamed_huge_ext = conflict_name(&huge_ext, fixed_time());
        expect(renamed_huge_ext.len() <= 255) to be_true
        expect(renamed_huge_ext.ends_with(" (conflict 2026-11-30 14.05)")) to be_true
    }

    expect(cloned_bytes().len()) as cloning_or_copying_a_file {
        to copy_every_byte { equal(14 * 5_000) }
    }

    expect(notification_text("report.pdf", "network down")) as an_upload_failure_notification {
        to name_the_file_and_error {
            equal(("Cloud Chamber cannot upload report.pdf".to_owned(), "network down".to_owned()))
        }
    }
}
