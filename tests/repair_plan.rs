mod support;

use fencegrain::{Engine, Error, Options};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use support::{process_console, successful, Scratch};

fn seed(root: &Scratch) {
    successful(process_console(
        root.path(),
        None,
        "ADVANCE 10\nBEGIN red\nSET item 15 6f6c64\nCOMMIT\n",
    ));
}

fn half_write(root: &Scratch) -> u64 {
    let out = process_console(
        root.path(),
        Some("wal-partial"),
        "BEGIN red\nSET item - 6e6577\nSET companion - 736574\nCOMMIT\n",
    );
    assert_eq!(out.status.code(), Some(81), "{out:?}");
    fs::metadata(root.path().join("wal.fg")).unwrap().len()
}

#[test]
fn review_describes_the_discarded_tail_without_touching_disk() {
    let root = Scratch::new("review");
    seed(&root);
    let physical = half_write(&root);

    let before = file_snapshot(&root);
    let (report, plan) = Engine::repair_plan(root.path()).unwrap();
    assert!(plan.trim_is_half_frame);
    assert!(plan.discard_bytes > 0);
    assert_eq!(plan.observed_bytes, physical);
    assert_eq!(plan.keep_bytes, report.valid_log_bytes);
    assert_eq!(plan.discard_bytes, report.partial_tail_bytes);
    assert_eq!(plan.keep_lsn, report.recovered_lsn);
    assert_eq!(plan.keep_view, report.recovered_view);
    let batch = plan.keep_batch.as_ref().expect("retained batch is reported");
    assert_eq!(batch.generation, 1);
    assert_eq!(batch.time, 10);
    assert_eq!(batch.tenant, "red");
    assert_eq!(batch.mutations, 1);

    // The review operation must not move any byte on disk.
    assert_eq!(file_snapshot(&root), before);
    assert_eq!(fs::metadata(root.path().join("wal.fg")).unwrap().len(), physical);
}

#[test]
fn confirmed_plan_trims_once_and_the_same_stamp_retries() {
    let root = Scratch::new("confirm");
    seed(&root);
    half_write(&root);

    let (_, plan) = Engine::repair_plan(root.path()).unwrap();
    let outcome = Engine::repair(root.path(), plan.stamp).unwrap();
    assert!(outcome.trimmed);
    assert_eq!(
        fs::metadata(root.path().join("wal.fg")).unwrap().len(),
        plan.keep_bytes
    );

    // Confirming the same unchanged half-write again is an idempotent success.
    let again = Engine::repair(root.path(), plan.stamp).unwrap();
    assert!(!again.trimmed);
    assert_eq!(again.plan.keep_view, plan.keep_view);
    assert_eq!(again.plan.keep_lsn, plan.keep_lsn);

    // Reopening succeeds and the retained batch is visible.
    let rows = successful(process_console(root.path(), None, "GET red item\n"));
    assert_eq!(rows, "OK READ 1 10 1 10 15 6f6c64\n");
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&"red".parse().unwrap(), &"item".parse().unwrap()).unwrap().1.is_some());
}

#[test]
fn a_clock_advance_between_review_and_confirm_invalidates_the_plan() {
    let root = Scratch::new("stale");
    seed(&root);
    half_write(&root);
    let (_, plan) = Engine::repair_plan(root.path()).unwrap();

    // Another process advances the durable clock after the plan was reviewed.
    successful(process_console(root.path(), None, "ADVANCE 11\n"));
    let after_write = fs::metadata(root.path().join("wal.fg")).unwrap().len();

    assert!(matches!(
        Engine::repair(root.path(), plan.stamp),
        Err(Error::Conflict(_))
    ));
    // The stale confirm must leave the WAL exactly as the other process wrote it.
    assert_eq!(
        fs::metadata(root.path().join("wal.fg")).unwrap().len(),
        after_write
    );

    // Re-reviewing yields a fresh plan over the advanced coordinates. A normal
    // open by the other process trimmed the half-write, so nothing is left to
    // discard; confirming the fresh plan is still accepted.
    let (_, fresh) = Engine::repair_plan(root.path()).unwrap();
    assert_ne!(fresh.stamp, plan.stamp);
    assert_eq!(fresh.keep_view.moment.ticks(), 11);
    assert_eq!(fresh.discard_bytes, 0);
    assert!(!Engine::repair(root.path(), fresh.stamp).unwrap().trimmed);
}

#[test]
fn complete_corruption_is_reported_separately_and_never_trimmed() {
    let root = Scratch::new("damaged");
    successful(process_console(
        root.path(),
        None,
        "PUT t first - 31\nPUT t second - 32\n",
    ));
    let wal = root.path().join("wal.fg");
    let len = fs::metadata(&wal).unwrap().len();
    // Damage a byte inside the last complete frame's payload checksum region.
    let mut file = OpenOptions::new().read(true).write(true).open(&wal).unwrap();
    let mut byte = [0u8];
    file.seek(SeekFrom::Start(len - 5)).unwrap();
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(len - 5)).unwrap();
    byte[0] ^= 0x80;
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let damaged = fs::read(&wal).unwrap();
    assert!(matches!(
        Engine::repair_plan(root.path()),
        Err(Error::Corrupt { .. })
    ));
    assert!(matches!(
        Engine::repair(root.path(), 0xdead_beef),
        Err(Error::Corrupt { .. })
    ));
    // A complete damaged frame is never treated as a half-write and never cut.
    assert_eq!(fs::read(&wal).unwrap(), damaged);
}

#[test]
fn inspect_alias_matches_the_repair_review() {
    let root = Scratch::new("alias");
    seed(&root);
    half_write(&root);
    let via_inspect = support::binary()
        .arg("inspect")
        .arg(root.path())
        .arg("--repair-plan")
        .output()
        .unwrap();
    assert!(via_inspect.status.success(), "{via_inspect:?}");
    let text = String::from_utf8(via_inspect.stdout).unwrap();
    assert!(text.contains("OK REPAIR PLAN shape=half-frame"));
    assert!(text.contains("BATCH lsn="));
}

fn file_snapshot(root: &Scratch) -> Vec<(String, u64, Vec<u8>)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(root.path()).unwrap() {
        let entry = entry.unwrap();
        let metadata = entry.metadata().unwrap();
        if !metadata.is_file() {
            continue;
        }
        files.push((
            entry.file_name().to_string_lossy().into_owned(),
            metadata.len(),
            fs::read(entry.path()).unwrap(),
        ));
    }
    files.sort();
    files
}
