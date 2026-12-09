mod support;

use fencegrain::{Batch, Deadline, Engine, Mutation, Options};
use support::{at, key, put, tenant, Scratch};

#[test]
fn snapshot_time_and_generation_survive_ttl_rewrites_while_open() {
    let root = Scratch::new("cut");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("acme");
    let other = tenant("acme2");

    store.advance(at(10)).unwrap();
    put(&store, &org, "permit", b"old".to_vec(), Deadline::At(at(100)));
    let (older, cut) = store.snapshot(org.clone()).unwrap();
    assert_eq!((cut.generation.number(), cut.moment.ticks()), (1, 10));

    store.advance(at(20)).unwrap();
    put(&store, &org, "permit", b"new".to_vec(), Deadline::At(at(30)));
    put(&store, &other, "permit", b"island".to_vec(), Deadline::Never);
    let (middle, middle_view) = store.snapshot_at_observation(org.clone(), at(29)).unwrap();
    assert_eq!(middle_view.moment, at(29));

    let (view, current) = store.get_at_observation(&org, &key("permit"), at(30)).unwrap();
    assert_eq!(view.moment, at(30));
    assert!(current.is_none(), "expiry must cover the previous live value");
    assert_eq!(store.advance(at(2)).unwrap().moment, at(30));
    let (expired, _) = store.snapshot(org.clone()).unwrap();
    let differences = store.compare(middle, expired, "", None, 4).unwrap();
    assert_eq!(differences.changes.len(), 1);
    assert_eq!(differences.changes[0].kind(), "REMOVED");

    store.compact().unwrap();
    let read = |id| store.snapshot_get(id, &key("permit")).unwrap().1;
    assert_eq!(&*read(older).unwrap().value, b"old");
    assert_eq!(&*read(middle).unwrap().value, b"new");
    assert!(read(expired).is_none());
    assert_eq!(&*store.get(&other, &key("permit")).unwrap().1.unwrap().value, b"island");
    drop(store);

    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&org, &key("permit")).unwrap().1.is_none());
    assert_eq!(reopened.advance(at(1)).unwrap().moment, at(30));
    assert!(reopened.snapshot_get(expired, &key("permit")).is_err());
}

#[test]
fn compaction_reclaims_file_bytes_with_a_pin_and_more_after_release() {
    let root = Scratch::new("size");
    let store = Engine::open(root.path(), Options {
        segment_target_bytes: 64 * 1024,
        ..Options::default()
    }).unwrap();
    let org = tenant("alpha");
    let beta = tenant("beta");
    let chunk = 128 * 1024;

    store.advance(at(3)).unwrap();
    put(&store, &org, "live", vec![1; chunk], Deadline::At(at(18)));
    put(&store, &beta, "live", vec![2; 1200], Deadline::Never);
    store.flush().unwrap();
    let (reader, _) = store.snapshot(org.clone()).unwrap();

    for revision in 2..=9 {
        put(&store, &org, "live", vec![revision; chunk], Deadline::At(at(19)));
    }
    store.flush().unwrap();
    let old_runs = store.checkpoint_info().unwrap();
    assert_eq!(old_runs.runs.len(), 2);
    let old_bytes = disk_table_bytes(root.path());
    assert_eq!(old_bytes, store.disk_report().unwrap().table_bytes);

    let schedule = store.expiry_schedule(&org, "", at(22), 2).unwrap();
    assert_eq!(schedule.buckets.values().map(|bucket| bucket.keys).sum::<u64>(), 1);
    store.advance(at(19)).unwrap();
    let report = store.compact().unwrap();
    let pinned_bytes = disk_table_bytes(root.path());
    assert_eq!(pinned_bytes, report.physical_after.table_bytes);
    assert!(old_bytes - pinned_bytes >= 7 * chunk as u64);
    assert_eq!(
        store.snapshot_get(reader, &key("live")).unwrap().1.unwrap().value.as_ref(),
        vec![1; chunk].as_slice(),
    );
    assert!(store.get(&org, &key("live")).unwrap().1.is_none());
    assert!(store.release(reader).unwrap());
    let report = store.compact().unwrap();
    assert!(pinned_bytes - disk_table_bytes(root.path()) >= chunk as u64);
    assert!(report.reclaimed_bytes() > 0);
    let usage = store.tenant_usage(&org).unwrap();
    assert_eq!(usage.resident_value_bytes, 0);
    assert_eq!(store.get(&beta, &key("live")).unwrap().1.unwrap().value.len(), 1200);
}

fn disk_table_bytes(root: &std::path::Path) -> u64 {
    std::fs::read_dir(root).unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("table-"))
        .map(|entry| entry.metadata().unwrap().len())
        .sum()
}

#[test]
fn pinned_range_resumes_in_byte_order_with_concurrent_changes() {
    let root = Scratch::new("range");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("alpha");
    let other = tenant("alpha-other");
    store.advance(at(1)).unwrap();
    for name in ["café/a", "café/é", "café/z", "cafe", "caféx/a"] {
        put(&store, &org, name, b"test".to_vec(), Deadline::Never);
    }
    put(&store, &other, "café/b", b"tenant".to_vec(), Deadline::Never);

    let (pin, _) = store.snapshot(org.clone()).unwrap();
    let first = store.snapshot_scan(pin, "café/", None, 1).unwrap();
    assert_eq!(first.rows[0].key.as_str(), "café/a");

    let mut batch = Batch::new(org.clone());
    batch.add(Mutation::delete(key("café/z"))).unwrap();
    batch.add(Mutation::put(key("café/b"), b"late".to_vec(), Deadline::Never).unwrap()).unwrap();
    let generation = store.commit(batch).unwrap();
    store.flush().unwrap();
    store.compact().unwrap();

    let older = store.snapshot_scan(pin, "café/", first.next.as_ref(), 8).unwrap();
    let actual: Vec<_> = older.rows.iter().map(|row| row.key.as_str()).collect();
    assert_eq!(actual, ["café/z", "café/é"]);
    let latest = store.scan(&org, "café/", None, 8).unwrap();
    let actual: Vec<_> = latest.rows.iter().map(|row| row.key.as_str()).collect();
    assert_eq!(actual, ["café/a", "café/b", "café/é"]);
    assert_eq!(latest.rows[1].generation, generation);
}

#[test]
fn reserved_view_freezes_generation_until_agreed_time_without_advancing_clocks() {
    let root = Scratch::new("reserve");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("atlas");

    store.advance(at(10)).unwrap();
    put(&store, &org, "flag", b"on".to_vec(), Deadline::At(at(30)));
    put(&store, &org, "guard", b"ok".to_vec(), Deadline::Never);

    let (reserved, view) = store.reserve(org.clone(), at(20)).unwrap();
    assert_eq!((view.generation.number(), view.moment.ticks()), (2, 20));

    // Ordinary reads keep the durable time; reserving never advanced it.
    let (plain, _) = store.get(&org, &key("flag")).unwrap();
    assert_eq!(plain.moment, at(10));

    // A reserved view cannot be read before its agreed time.
    assert!(store.snapshot_get(reserved, &key("guard")).is_err());

    // Later commits belong to a newer generation and stay outside the view.
    store.advance(at(15)).unwrap();
    put(&store, &org, "flag", b"off".to_vec(), Deadline::At(at(40)));
    let (plain, row) = store.get(&org, &key("flag")).unwrap();
    assert_eq!(plain.moment, at(15));
    assert_eq!(&*row.unwrap().value, b"off");

    // Once the clock reaches the agreed time, the view reads that time with
    // the generation frozen at reservation.
    store.advance(at(20)).unwrap();
    let (seen, row) = store.snapshot_get(reserved, &key("flag")).unwrap();
    assert_eq!((seen.generation.number(), seen.moment.ticks()), (2, 20));
    assert_eq!(&*row.unwrap().value, b"on");
    let (seen, row) = store.snapshot_get(reserved, &key("guard")).unwrap();
    assert_eq!(seen.moment, at(20));
    assert_eq!(&*row.unwrap().value, b"ok");

    // Overshooting the clock does not move the view's coordinate.
    store.advance(at(25)).unwrap();
    let (seen, _) = store.snapshot_get(reserved, &key("flag")).unwrap();
    assert_eq!(seen.moment, at(20));
    assert_eq!(&*store.get(&org, &key("flag")).unwrap().1.unwrap().value, b"off");
}

#[test]
fn reserved_view_requires_a_later_time_and_cancel_makes_it_unusable() {
    let root = Scratch::new("reserve-cancel");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("alpha");

    store.advance(at(5)).unwrap();
    put(&store, &org, "k", vec![1; 900], Deadline::Never);
    assert!(store.reserve(org.clone(), at(5)).is_err());
    assert!(store.reserve(org.clone(), at(4)).is_err());

    let (reserved, _) = store.reserve(org.clone(), at(9)).unwrap();
    assert!(store.expire(reserved).unwrap());
    assert!(store.snapshot_get(reserved, &key("k")).is_err());
    // Reaching the agreed time does not revive a cancelled view.
    store.advance(at(9)).unwrap();
    assert!(store.snapshot_get(reserved, &key("k")).is_err());
    assert!(!store.release(reserved).unwrap());

    // With the reservation gone, compaction reclaims history kept only for it.
    for revision in 2..=6u8 {
        put(&store, &org, "k", vec![revision; 900], Deadline::Never);
    }
    store.advance(at(9)).unwrap();
    put(&store, &org, "k", vec![7; 900], Deadline::Never);
    let before = store.tenant_usage(&org).unwrap().resident_versions;
    assert!(before >= 7);
    let report = store.compact().unwrap();
    assert_eq!(store.tenant_usage(&org).unwrap().resident_versions, 1);
    assert!(report.payload_bytes_removed() >= 6 * 900);
    assert!(store.get(&org, &key("k")).unwrap().1.is_some());
}

#[test]
fn reserved_view_stays_reclaimable_while_live_then_frees_after_release() {
    let root = Scratch::new("reserve-compact");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("beta");

    store.advance(at(2)).unwrap();
    put(&store, &org, "v", vec![1; 800], Deadline::Never);
    let (reserved, _) = store.reserve(org.clone(), at(8)).unwrap();
    for revision in 2..=5u8 {
        put(&store, &org, "v", vec![revision; 800], Deadline::Never);
    }
    store.advance(at(8)).unwrap();
    put(&store, &org, "v", vec![6; 800], Deadline::Never);

    // The reservation still needs the generation-2 value, so compaction keeps it.
    let pinned = store.compact().unwrap();
    assert!(pinned.payload_bytes_after >= 800);
    assert_eq!(&*store.snapshot_get(reserved, &key("v")).unwrap().1.unwrap().value, [1; 800]);

    // Releasing it lets a later compaction reclaim exactly that history.
    assert!(store.release(reserved).unwrap());
    let reclaimed = store.compact().unwrap();
    assert!(reclaimed.payload_bytes_removed() >= 800);
    assert_eq!(store.tenant_usage(&org).unwrap().resident_versions, 1);
}
