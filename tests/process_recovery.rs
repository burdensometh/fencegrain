mod support;

use fencegrain::{Engine, Error, Options};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use support::{binary, process_console, successful, Scratch};

#[test]
fn real_wal_faults_and_clock_watermark_are_distinguished() {
    let root = Scratch::new("wal-fault");
    successful(process_console(root.path(), None, "ADVANCE 10\nPUT red item 15 6f6c64\nFLUSH\n"));
    successful(process_console(root.path(), None, "OGET red item 16\n"));
    let bad = process_console(
        root.path(),
        Some("wal-partial"),
        "BEGIN red\nSET item - 6e6577\nSET companion - 736574\nCOMMIT\n",
    );
    assert_eq!(bad.status.code(), Some(81));
    let wal = root.path().join("wal.fg");
    let physical = fs::metadata(&wal).unwrap().len();

    let before = Engine::inspect(root.path()).unwrap();
    assert_eq!(before.recovered_view.generation.number(), 1);
    assert_eq!(before.recovered_view.moment.ticks(), 16);
    assert!(before.partial_tail_bytes > 0);
    assert_eq!(fs::metadata(&wal).unwrap().len(), physical);

    let repaired = successful(process_console(
        root.path(),
        None,
        "STARTUP\nADVANCE 2\nGET red item\nGET red companion\n",
    ));
    assert!(repaired.contains("OK CLOCK 1 16\n"));
    assert_eq!(repaired.matches("OK ABSENT 1 16\n").count(), 2);
    assert_eq!(fs::metadata(&wal).unwrap().len(), before.valid_log_bytes);
    let synced = process_console(
        root.path(),
        Some("wal-synced"),
        "BEGIN red\nSET item - 6e6577\nSET companion - 736574\nCOMMIT\n",
    );
    assert_eq!(synced.status.code(), Some(82));
    let rows = successful(process_console(root.path(), None, "GET red item\nGET red companion\n"));
    assert_eq!(rows, "OK READ 2 16 2 16 - 6e6577\nOK READ 2 16 2 16 - 736574\n");

    let (report, page) = Engine::inspect_timeline(root.path(), before.checkpoint_lsn, 1).unwrap();
    assert_eq!(report.replayed_transactions, 1);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.next, Some(page.events[0].lsn));
}

#[test]
fn actual_sst_and_manifest_failure_points_recover_last_committed_generation() {
    for (fault, exit, publishes) in [
        ("sst-partial", 83, false),
        ("before-manifest", 84, false),
        ("after-manifest", 85, true),
        ("manifest-partial", 86, false),
    ] {
        let root = Scratch::new(fault);
        let seed = "ADVANCE 10\nPUT t first - 31\nFLUSH\nPUT t second - 32\n";
        successful(process_console(root.path(), None, seed));
        let crash = process_console(root.path(), Some(fault), "FLUSH\n");
        assert_eq!(crash.status.code(), Some(exit), "{crash:?}");
        let inspected = Engine::inspect(root.path()).unwrap();
        assert_eq!(inspected.checkpoint_view.generation.number(), if publishes { 2 } else { 1 });
        assert_eq!(inspected.recovered_view.generation.number(), 2);
        assert_eq!(inspected.covered_records > 0, publishes);
        if fault == "sst-partial" || fault == "manifest-partial" {
            assert!(inspected.disk.staging_bytes > 0);
        }

        let reopened = successful(process_console(root.path(), None, "GET t first\nGET t second\n"));
        assert_eq!(reopened, "OK READ 2 10 1 10 - 31\nOK READ 2 10 2 10 - 32\n");
        let after = Engine::inspect(root.path()).unwrap();
        assert!(after.disk.staging_files.is_empty());
        assert!(after.disk.obsolete_files.is_empty());
    }
}

#[test]
fn corrupt_complete_wal_and_referenced_table_fail_without_repairing() {
    let root = Scratch::new("wal-corruption");
    successful(process_console(root.path(), None, "PUT t first - 31\nPUT t second - 32\n"));
    let wal = root.path().join("wal.fg");
    let len = fs::metadata(&wal).unwrap().len();
    flip(&wal, len - 5);
    let before = fs::read(&wal).unwrap();
    assert!(matches!(Engine::inspect(root.path()), Err(Error::Corrupt { .. })));
    assert!(matches!(Engine::open(root.path(), Options::default()), Err(Error::Corrupt { .. })));
    assert_eq!(fs::read(&wal).unwrap(), before);

    let root = Scratch::new("table-corruption");
    successful(process_console(root.path(), None, "PUT t first - 31\nFLUSH\n"));
    let report = Engine::inspect(root.path()).unwrap();
    let table = root.path().join(&report.disk.table_files[0].name);
    let before = fs::metadata(&table).unwrap().len();
    flip(&table, 40);
    let observed = binary().arg("inspect").arg(root.path()).output().unwrap();
    assert_eq!(observed.status.code(), Some(1));
    assert!(String::from_utf8(observed.stderr).unwrap().contains("CORRUPT"));
    assert_eq!(fs::metadata(&table).unwrap().len(), before);
}

fn flip(path: &std::path::Path, offset: u64) {
    let mut file = OpenOptions::new().read(true).write(true).open(path).unwrap();
    let mut byte = [0];
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    byte[0] ^= 0x80;
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}
