mod support;

use fencegrain::{Deadline, Engine, Options};
use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::MetadataExt;
use support::{at, key, process_console, put, successful, tenant, Scratch};

const CHUNK: usize = 128 * 1024;

fn hash_file(path: &std::path::Path) -> u64 {
    let bytes = fs::read(path).unwrap();
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

fn table_files(root: &std::path::Path) -> Vec<(String, u64)> {
    let mut files: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("table-"))
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            let len = entry.metadata().unwrap().len();
            (name, len)
        })
        .collect();
    files.sort();
    files
}

fn all_segment_names(store: &Engine) -> Vec<String> {
    store
        .checkpoint_info()
        .unwrap()
        .runs
        .iter()
        .flat_map(|run| run.segments.iter().map(|segment| segment.file.clone()))
        .collect()
}

/// Three big keys land in three distinct parts of one flushed run.  Only the
/// middle key expires; compaction must leave the two side segment files exactly
/// where they are (same identity, inode and bytes) and write only the work the
/// middle needs.
#[test]
fn middle_expiry_compaction_preserves_both_side_segments() {
    let root = Scratch::new("three-segments");
    let store = Engine::open(
        root.path(),
        Options {
            segment_target_bytes: 64 * 1024,
            ..Options::default()
        },
    )
    .unwrap();
    let org = tenant("acme");

    store.advance(at(10)).unwrap();
    put(&store, &org, "aaa-left", vec![b'L'; CHUNK], Deadline::Never);
    put(
        &store,
        &org,
        "mmm-middle",
        vec![b'M'; CHUNK],
        Deadline::At(at(20)),
    );
    put(&store, &org, "zzz-right", vec![b'R'; CHUNK], Deadline::Never);
    let flushed = store.flush().unwrap();
    assert_eq!(flushed.table_files.len(), 3);
    let info = store.checkpoint_info().unwrap();
    assert_eq!(info.runs.len(), 1);
    assert_eq!(info.runs[0].segments.len(), 3);
    let left = info.runs[0].segments[0].file.clone();
    let middle = info.runs[0].segments[1].file.clone();
    let right = info.runs[0].segments[2].file.clone();
    assert!(left.starts_with("table-") && left.ends_with(".fg"));
    assert_ne!(left, middle);
    assert_ne!(middle, right);

    let side_before = [&left, &right]
        .iter()
        .map(|name| {
            let name = (*name).clone();
            let path = root.path().join(&name);
            let meta = fs::metadata(&path).unwrap();
            (name, meta.ino(), meta.len(), hash_file(&path))
        })
        .collect::<Vec<_>>();
    let before_names: std::collections::BTreeSet<String> =
        table_files(root.path()).into_iter().map(|(n, _)| n).collect();
    let middle_path = root.path().join(&middle);
    let middle_len = fs::metadata(&middle_path).unwrap().len();

    store.advance(at(31)).unwrap();
    let report = store.compact().unwrap();

    // The side files are untouched on disk: same inode, size and content.
    for (name, ino, len, hash) in &side_before {
        let path = root.path().join(name);
        let meta = fs::metadata(&path).unwrap();
        assert_eq!(meta.ino(), *ino, "{name} was replaced instead of reused");
        assert_eq!(meta.len(), *len, "{name} was rewritten");
        assert_eq!(hash_file(&path), *hash, "{name} contents changed");
    }

    let names_after = all_segment_names(&store);
    assert!(names_after.contains(&left), "left segment must stay published");
    assert!(names_after.contains(&right), "right segment must stay published");
    assert!(!names_after.contains(&middle), "expired middle segment is reclaimed");

    let after_files = table_files(root.path());
    let new_bytes: u64 = after_files
        .iter()
        .filter(|(name, _)| !before_names.contains(name))
        .map(|(_, len)| len)
        .sum();
    // Fully expired, unpinned middle leaves no replacement rows: compaction must
    // not rewrite the ~128 KiB side segments (or anything sizable).
    assert!(new_bytes < 4096, "unexpectedly wrote {new_bytes} new table bytes");
    assert_eq!(report.segments_reused, 2);
    assert_eq!(report.segments_rewritten, 1);
    assert_eq!(report.segments_written, 0);
    assert_eq!(report.bytes_written, 0);
    assert!(report.reclaimed_bytes() >= middle_len);

    assert_eq!(
        store.get(&org, &key("aaa-left")).unwrap().1.unwrap().value.as_ref(),
        vec![b'L'; CHUNK].as_slice(),
    );
    assert_eq!(
        store.get(&org, &key("zzz-right")).unwrap().1.unwrap().value.as_ref(),
        vec![b'R'; CHUNK].as_slice(),
    );
    assert!(store.get(&org, &key("mmm-middle")).unwrap().1.is_none());
    drop(store);

    // Reopen: the mixed manifest (reused sides + compacted middle slot) loads
    // and the expiry decision survives.
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(
        reopened
            .get(&org, &key("aaa-left"))
            .unwrap()
            .1
            .unwrap()
            .value
            .as_ref(),
        vec![b'L'; CHUNK].as_slice(),
    );
    assert_eq!(
        reopened
            .get(&org, &key("zzz-right"))
            .unwrap()
            .1
            .unwrap()
            .value
            .as_ref(),
        vec![b'R'; CHUNK].as_slice(),
    );
    assert!(reopened.get(&org, &key("mmm-middle")).unwrap().1.is_none());
    let names = all_segment_names(&reopened);
    assert!(names.contains(&left) && names.contains(&right));
    assert!(!names.contains(&middle));
}

/// Snapshots opened at different cuts must keep seeing their own versions after
/// a segment-preserving compaction, even when the compaction rewrites the
/// unprotected tail of the middle key's history.
#[test]
fn snapshots_at_different_cuts_survive_segment_compaction() {
    let root = Scratch::new("pin-cuts");
    let store = Engine::open(
        root.path(),
        Options {
            segment_target_bytes: 64 * 1024,
            ..Options::default()
        },
    )
    .unwrap();
    let org = tenant("acme");

    store.advance(at(10)).unwrap();
    put(&store, &org, "left", vec![b'L'; CHUNK], Deadline::Never);
    put(&store, &org, "mid", vec![1; CHUNK], Deadline::At(at(20)));
    store.flush().unwrap(); // run 1: left | mid#1

    let (pin_early, early_view) = store.snapshot(org.clone()).unwrap();
    assert_eq!((early_view.generation.number(), early_view.moment.ticks()), (2, 10));

    put(&store, &org, "mid", vec![2; CHUNK], Deadline::At(at(30)));
    put(&store, &org, "right", vec![b'R'; CHUNK], Deadline::Never);
    store.flush().unwrap(); // run 2: mid#2 | right

    let (pin_late, late_view) = store.snapshot_at_observation(org.clone(), at(15)).unwrap();
    assert_eq!(late_view.moment, at(15));

    // Two more unprotected revisions that only exist in the newest run.
    put(&store, &org, "mid", vec![3; CHUNK], Deadline::At(at(18)));
    put(&store, &org, "mid", vec![4; CHUNK], Deadline::At(at(19)));
    store.flush().unwrap(); // run 3: mid#3 | mid#4

    let before_names: std::collections::BTreeSet<String> =
        table_files(root.path()).into_iter().map(|(n, _)| n).collect();
    let info_before = store.checkpoint_info().unwrap();
    let left_file = info_before
        .runs
        .iter()
        .flat_map(|run| run.segments.iter())
        .find(|segment| segment.first_key.1.as_str() == "left")
        .unwrap()
        .file
        .clone();
    let right_file = info_before
        .runs
        .iter()
        .flat_map(|run| run.segments.iter())
        .find(|segment| segment.last_key.1.as_str() == "right")
        .unwrap()
        .file
        .clone();
    let mut side_before = Vec::new();
    for name in [&left_file, &right_file] {
        let path = root.path().join(name);
        let meta = fs::metadata(&path).unwrap();
        side_before.push((name.clone(), meta.ino(), hash_file(&path)));
    }

    store.advance(at(31)).unwrap();
    let report = store.compact().unwrap();

    // Both old snapshots still read exactly the values their cuts could see.
    assert_eq!(
        store.snapshot_get(pin_early, &key("mid")).unwrap().1.unwrap().value.as_ref(),
        vec![1; CHUNK].as_slice(),
    );
    assert_eq!(
        store.snapshot_get(pin_late, &key("mid")).unwrap().1.unwrap().value.as_ref(),
        vec![2; CHUNK].as_slice(),
    );
    // Current cut sees the middle key as expired; the bulk revisions are gone.
    assert!(store.get(&org, &key("mid")).unwrap().1.is_none());
    assert_eq!(
        store.get(&org, &key("left")).unwrap().1.unwrap().value.as_ref(),
        vec![b'L'; CHUNK].as_slice(),
    );
    assert_eq!(
        store.get(&org, &key("right")).unwrap().1.unwrap().value.as_ref(),
        vec![b'R'; CHUNK].as_slice(),
    );

    // The long-lived side files were not rewritten.
    for (name, ino, hash) in &side_before {
        let path = root.path().join(name);
        let meta = fs::metadata(&path).unwrap();
        assert_eq!(meta.ino(), *ino, "{name} inode changed");
        assert_eq!(hash_file(&path), *hash, "{name} content changed");
    }

    // Actual new table writes are only the tiny shadow replacement.
    let after_files = table_files(root.path());
    let new_bytes: u64 = after_files
        .iter()
        .filter(|(name, _)| !before_names.contains(name))
        .map(|(_, len)| len)
        .sum();
    assert!(new_bytes < 8192, "expected only a tiny replacement, wrote {new_bytes}");
    assert_eq!(report.bytes_written, new_bytes);
    assert!(report.bytes_written < 8192);
    assert!(report.segments_reused >= 4);

    drop(store);
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&org, &key("mid")).unwrap().1.is_none());
    assert_eq!(
        reopened.get(&org, &key("left")).unwrap().1.unwrap().value.len(),
        CHUNK,
    );
    assert_eq!(
        reopened.get(&org, &key("right")).unwrap().1.unwrap().value.len(),
        CHUNK,
    );
}

/// After a segment-preserving compaction the mixed manifest (old reused
/// segments plus newer runs) must still accept appended flushes and further
/// compactions, and survive reopen with every side plus the new tail readable.
#[test]
fn flush_and_recompact_after_segment_compaction_extend_mixed_manifest() {
    let root = Scratch::new("extend-mixed");
    let store = Engine::open(
        root.path(),
        Options {
            segment_target_bytes: 64 * 1024,
            ..Options::default()
        },
    )
    .unwrap();
    let org = tenant("acme");
    store.advance(at(10)).unwrap();
    put(&store, &org, "aaa-left", vec![b'L'; CHUNK], Deadline::Never);
    put(
        &store,
        &org,
        "mmm-middle",
        vec![b'M'; CHUNK],
        Deadline::At(at(20)),
    );
    put(&store, &org, "zzz-right", vec![b'R'; CHUNK], Deadline::Never);
    store.flush().unwrap();
    store.advance(at(31)).unwrap();
    let first = store.compact().unwrap();
    assert_eq!(first.segments_reused, 2);
    assert_eq!(first.bytes_written, 0);

    // New writes after the switch append a fresh generation band/run.
    put(&store, &org, "aaa-after", b"late".to_vec(), Deadline::Never);
    let flushed = store.flush().unwrap();
    assert_eq!(flushed.table_files.len(), 3);
    let info = store.checkpoint_info().unwrap();
    // The two verbatim epoch-2 side segments stay grouped as one run (parts 0
    // and 2), and the new tail is a fresh epoch run.
    assert_eq!(info.runs.len(), 2);
    let old_run = info
        .runs
        .iter()
        .find(|run| run.epoch == 2)
        .expect("reused epoch-2 run retained");
    assert_eq!(old_run.segments.len(), 2);
    assert!(old_run.segments.iter().any(|s| s.file == "table-0000000000000002-00000000.fg"));
    assert!(old_run.segments.iter().any(|s| s.file == "table-0000000000000002-00000002.fg"));
    let new_run = info.runs.iter().find(|run| run.epoch == 4).expect("new flush run");
    assert_eq!(new_run.segments.len(), 1);
    assert_eq!(new_run.segments[0].first_key.1.as_str(), "aaa-after");

    // Another compact reuses every segment (nothing expired now).
    let second = store.compact().unwrap();
    assert_eq!(second.segments_written, 0);
    assert_eq!(second.bytes_written, 0);
    assert_eq!(second.segments_reused, 3);

    drop(store);
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(
        reopened.get(&org, &key("aaa-left")).unwrap().1.unwrap().value.as_ref(),
        vec![b'L'; CHUNK].as_slice(),
    );
    assert_eq!(
        reopened.get(&org, &key("zzz-right")).unwrap().1.unwrap().value.as_ref(),
        vec![b'R'; CHUNK].as_slice(),
    );
    assert_eq!(
        reopened
            .get(&org, &key("aaa-after"))
            .unwrap()
            .1
            .unwrap()
            .value
            .as_ref(),
        b"late".as_slice(),
    );
    assert!(reopened.get(&org, &key("mmm-middle")).unwrap().1.is_none());
}

fn seed_three_segment_store(root: &std::path::Path) {
    let store = Engine::open(
        root,
        Options {
            segment_target_bytes: 64 * 1024,
            ..Options::default()
        },
    )
    .unwrap();
    let org = tenant("acme");
    store.advance(at(10)).unwrap();
    put(&store, &org, "aaa-left", vec![b'L'; CHUNK], Deadline::Never);
    put(
        &store,
        &org,
        "mmm-middle",
        vec![b'M'; CHUNK],
        Deadline::At(at(20)),
    );
    put(&store, &org, "zzz-right", vec![b'R'; CHUNK], Deadline::Never);
    store.flush().unwrap();
    drop(store);
}

fn assert_sides_readable_and_middle_expired(root: &std::path::Path, label: &str) {
    let output = successful(process_console(
        root,
        None,
        "GET acme aaa-left\nGET acme zzz-right\nGET acme mmm-middle\nFILES\n",
    ));
    let lines: Vec<&str> = output.lines().collect();
    let reads: Vec<&str> = lines.iter().copied().filter(|line| line.starts_with("OK READ")).collect();
    assert_eq!(reads.len(), 2, "{label}: expected two READ rows, got {output}");
    assert!(reads[0].starts_with("OK READ 3 31 1 10 - "), "{label}: {reads:?}");
    assert!(reads[1].starts_with("OK READ 3 31 3 10 - "), "{label}: {reads:?}");
    assert!(
        output.contains("OK ABSENT 3 31"),
        "{label}: expired middle must not resurrect:\n{output}",
    );
    let files = lines
        .iter()
        .find(|line| line.starts_with("OK FILES "))
        .expect("FILES header");
    assert!(files.contains("obsolete=0"), "{label}: {files}");
    assert!(files.contains("staging=0"), "{label}: {files}");
}

/// Crash at the compaction switch windows (candidate before root, partial
/// manifest, published root before WAL rotation/cleanup): reopening must still
/// read both side segments and the expired middle must stay absent.
#[test]
fn compaction_switch_faults_recover_both_sides_without_resurrection() {
    for (fault, exit) in [
        ("before-manifest", 84),
        ("manifest-partial", 86),
        ("after-manifest", 85),
    ] {
        let root = Scratch::new(&format!("switch-{fault}"));
        seed_three_segment_store(root.path());

        let crash = process_console(
            root.path(),
            Some(fault),
            "ADVANCE 31\nCOMPACT\n",
        );
        assert_eq!(
            crash.status.code(),
            Some(exit),
            "{fault}: {:?}\nstdout={}\nstderr={}",
            crash.status,
            String::from_utf8_lossy(&crash.stdout),
            String::from_utf8_lossy(&crash.stderr),
        );
        let stderr = String::from_utf8_lossy(&crash.stderr);
        assert!(
            stderr.contains(&format!("fault={fault} exit={exit}")),
            "{fault}: {stderr}"
        );

        assert_sides_readable_and_middle_expired(root.path(), fault);

        // A further clean compaction on the reopened store converges.
        let again = successful(process_console(
            root.path(),
            None,
            "ADVANCE 31\nCOMPACT\nRUNS\n",
        ));
        assert!(again.contains("OK COMPACT "), "{fault}: {again}");
        assert!(again.contains("RUN SEGMENT table-"), "{fault}: {again}");
        assert!(
            !again.contains("table-0000000000000002-00000001.fg"),
            "{fault}: middle segment file must be gone:\n{again}",
        );
    }
}

/// A partial table write during the segmented compaction leaves the previous
/// published root untouched; the durable unflushed tail still replays.
#[test]
fn compaction_sst_partial_keeps_old_root_and_replays_tail() {
    let root = Scratch::new("switch-sst");
    {
        let store = Engine::open(
            root.path(),
            Options {
                segment_target_bytes: 64 * 1024,
                ..Options::default()
            },
        )
        .unwrap();
        let org = tenant("acme");
        store.advance(at(10)).unwrap();
        put(&store, &org, "aaa-left", vec![b'L'; CHUNK], Deadline::Never);
        put(
            &store,
            &org,
            "mmm-middle",
            vec![b'M'; CHUNK],
            Deadline::At(at(20)),
        );
        put(&store, &org, "zzz-right", vec![b'R'; CHUNK], Deadline::Never);
        store.flush().unwrap();
        // Committed but never flushed: lives only in the WAL tail.
        put(&store, &org, "tail", vec![b'T'; CHUNK], Deadline::Never);
    }

    let crash = process_console(root.path(), Some("sst-partial"), "COMPACT\n");
    assert_eq!(crash.status.code(), Some(83), "{crash:?}");

    let output = successful(process_console(
        root.path(),
        None,
        "GET acme aaa-left\nGET acme zzz-right\nGET acme tail\nFILES\n",
    ));
    assert_eq!(output.matches("OK READ").count(), 3, "output: {output}");
    assert!(output.contains("OK FILES "), "{output}");
    let files = output.lines().find(|l| l.starts_with("OK FILES ")).unwrap();
    assert!(files.contains("staging=0"), "{files}");
    assert!(files.contains("obsolete=0"), "{files}");
}
