mod support;

use fencegrain::{Batch, Deadline, Engine, Options};
use support::{at, key, put, tenant, Scratch};
use std::fs;

const SECRET: &[u8] = b"secret-payload-alpha";
const LATER: &[u8] = b"secret-payload-beta";
const OTHER: &[u8] = b"unrelated-value";
const FOREIGN: &[u8] = b"other-tenant-value";

fn managed_files(root: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.metadata().unwrap().is_file())
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).unwrap())
        })
        .collect()
}

fn assert_absent_from_disk(root: &std::path::Path, needle: &[u8]) {
    for (name, bytes) in managed_files(root) {
        assert!(
            !bytes.windows(needle.len()).any(|window| window == needle),
            "{needle:?} survived a purge in {name}",
        );
    }
}

fn assert_survives_on_disk(root: &std::path::Path, needle: &[u8]) {
    assert!(
        managed_files(root)
            .iter()
            .any(|(_, bytes)| bytes.windows(needle.len()).any(|window| window == needle)),
        "{needle:?} was expected to remain in an unconsolidated artifact",
    );
}

#[test]
fn purge_erases_all_history_of_one_tenant_key_and_invalidates_old_views() {
    let root = Scratch::new("purge-history");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let owner = tenant("acme");
    let sibling = tenant("acme-two");

    store.advance(at(5)).unwrap();
    put(&store, &owner, "secret", SECRET.to_vec(), Deadline::Never);
    put(&store, &owner, "other", OTHER.to_vec(), Deadline::Never);
    put(&store, &sibling, "secret", FOREIGN.to_vec(), Deadline::Never);
    store.flush().unwrap();

    store.advance(at(9)).unwrap();
    put(&store, &owner, "secret", LATER.to_vec(), Deadline::Never);
    store.flush().unwrap();

    let (before, before_view) = store.snapshot(owner.clone()).unwrap();
    assert_eq!(before_view.generation.number(), 4);
    assert_eq!(
        store.snapshot_get(before, &key("secret")).unwrap().1.unwrap().value.as_ref(),
        LATER,
    );

    // Another tenant's same-named key is untouched.
    let sibling_before = store.snapshot(sibling.clone()).unwrap().0;
    let report = store.purge(&owner, &key("secret")).unwrap();
    assert_eq!(report.versions_removed, 2);
    assert_eq!(report.invalidated_snapshots, 1);

    // The purge becomes the new visible generation and the key is gone.
    let (view, row) = store.get(&owner, &key("secret")).unwrap();
    assert!(row.is_none());
    assert_eq!(view.generation.number(), report.generation.unwrap().number());

    // The prior read view is explicitly retired for the purged key.
    assert!(store.snapshot_get(before, &key("secret")).is_err());

    // The same tenant's unrelated history keeps reading through that handle.
    assert!(store.snapshot_get(before, &key("other")).is_ok());
    assert_eq!(&*store.get(&owner, &key("other")).unwrap().1.unwrap().value, OTHER);

    // The sibling tenant's same-named key and its pinned view are intact.
    assert_eq!(
        &*store.snapshot_get(sibling_before, &key("secret")).unwrap().1.unwrap().value,
        FOREIGN,
    );
    assert_eq!(&*store.get(&sibling, &key("secret")).unwrap().1.unwrap().value, FOREIGN);

    // Every value of the purged key is gone from every managed artifact.
    assert_absent_from_disk(root.path(), SECRET);
    assert_absent_from_disk(root.path(), LATER);
    let report = store.disk_report().unwrap();
    assert!(report.obsolete_files.is_empty());
    assert!(report.staging_files.is_empty());
    drop(store);

    // A cold open replays the durable purge and still cannot read the values.
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&owner, &key("secret")).unwrap().1.is_none());
    assert_eq!(&*reopened.get(&owner, &key("other")).unwrap().1.unwrap().value, OTHER);
    assert_eq!(&*reopened.get(&sibling, &key("secret")).unwrap().1.unwrap().value, FOREIGN);
    drop(reopened);
    let (inspect, row) = Engine::inspect_get(root.path(), &owner, &key("secret")).unwrap();
    assert!(row.is_none());
    assert_eq!(inspect.recovered_view.generation.number(), 5);
}

#[test]
fn only_views_that_saw_the_value_are_retired_for_that_key() {
    let root = Scratch::new("purge-views");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let owner = tenant("owner");

    // A pin that predates every write sees nothing for the key and stays
    // usable through the purge of it.
    let before_write = store.snapshot(owner.clone()).unwrap().0;
    put(&store, &owner, "k", b"first".to_vec(), Deadline::Never);
    put(&store, &owner, "k", b"second".to_vec(), Deadline::Never);
    // A pin that saw a value is retired for that key only.
    let saw_value = store.snapshot(owner.clone()).unwrap().0;

    let report = store.purge(&owner, &key("k")).unwrap();
    assert_eq!(report.invalidated_snapshots, 1);
    assert!(store.snapshot_get(saw_value, &key("k")).is_err());
    assert!(store.snapshot_get(before_write, &key("k")).is_ok());
    assert!(store.snapshot_get(before_write, &key("k")).unwrap().1.is_none());
}

#[test]
fn purge_is_durable_across_wal_only_without_a_following_flush() {
    let root = Scratch::new("purge-wal");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let owner = tenant("tenant");
    put(&store, &owner, "k", b"wal-only-value".to_vec(), Deadline::Never);
    let mut batch = Batch::new(owner.clone());
    batch.add(fencegrain::Mutation::put(key("k"), b"second".to_vec(), Deadline::Never).unwrap()).unwrap();
    store.commit(batch).unwrap();
    let snapshot = store.snapshot(owner.clone()).unwrap().0;

    store.purge(&owner, &key("k")).unwrap();
    assert!(store.snapshot_get(snapshot, &key("k")).is_err());
    assert_absent_from_disk(root.path(), b"wal-only-value");
    drop(store);

    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&owner, &key("k")).unwrap().1.is_none());
    assert_eq!(reopened.startup_report().recovered_view.generation.number(), 3);
}

#[test]
fn writes_after_purge_build_a_fresh_value_without_reviving_the_old_view() {
    let root = Scratch::new("purge-rewrite");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let owner = tenant("owner");
    put(&store, &owner, "k", b"old-secret".to_vec(), Deadline::Never);
    let (before, _) = store.snapshot(owner.clone()).unwrap();
    store.purge(&owner, &key("k")).unwrap();
    put(&store, &owner, "k", b"new-secret".to_vec(), Deadline::Never);

    assert!(store.snapshot_get(before, &key("k")).is_err());
    assert_eq!(&*store.get(&owner, &key("k")).unwrap().1.unwrap().value, b"new-secret");
    assert_absent_from_disk(root.path(), b"old-secret");

    let (after, _) = store.snapshot(owner.clone()).unwrap();
    assert_eq!(
        &*store.snapshot_get(after, &key("k")).unwrap().1.unwrap().value,
        b"new-secret",
    );
}

#[test]
fn purge_of_absent_or_deleted_key_leaves_old_views_intact() {
    let root = Scratch::new("purge-empty");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let owner = tenant("tenant");
    let healthy = tenant("healthy");
    put(&store, &owner, "kept", b"kept".to_vec(), Deadline::Never);

    // A value written and then deleted before the pin is never visible to
    // that pin, so erasing the tombstoned chain does not retire the view.
    put(&store, &owner, "erased", b"gone".to_vec(), Deadline::Never);
    let mut batch = Batch::new(owner.clone());
    batch.add(fencegrain::Mutation::delete(key("erased"))).unwrap();
    store.commit(batch).unwrap();
    let (pin, _) = store.snapshot(owner.clone()).unwrap();

    // A purge of a key with no history removes nothing and retires nothing.
    let absent = store.purge(&owner, &key("never-written")).unwrap();
    assert_eq!(absent.versions_removed, 0);
    assert_eq!(absent.invalidated_snapshots, 0);

    let tombstoned = store.purge(&owner, &key("erased")).unwrap();
    assert_eq!(tombstoned.versions_removed, 2);
    assert_eq!(tombstoned.invalidated_snapshots, 0);
    assert!(store.snapshot_get(pin, &key("erased")).is_ok());
    assert!(store.snapshot_get(pin, &key("kept")).is_ok());

    // A purge of one tenant's key never reaches another tenant's same-named
    // key or the handle pinned against it.
    put(&store, &healthy, "erased", b"island".to_vec(), Deadline::Never);
    let (healthy_pin, _) = store.snapshot(healthy.clone()).unwrap();
    store.purge(&owner, &key("kept")).unwrap();
    assert_eq!(
        &*store.snapshot_get(healthy_pin, &key("erased")).unwrap().1.unwrap().value,
        b"island",
    );
    assert_eq!(&*store.get(&healthy, &key("erased")).unwrap().1.unwrap().value, b"island");
}

#[test]
fn crash_after_durable_purge_frame_completes_erasure_on_reopen() {
    let root = Scratch::new("purge-fault");
    let seed = "ADVANCE 3\nPUT acme secret - deadbeefcafe\nPUT acme keep - 6b\nFLUSH\n";
    let exited = support::process_console(root.path(), None, seed);
    support::successful(exited);

    let crash = support::process_console(root.path(), Some("wal-synced"), "PURGE acme secret\n");
    assert_eq!(crash.status.code(), Some(82));
    // The purge frame is durable but the replacement run never published, so
    // the old table still encodes the value.
    assert_survives_on_disk(root.path(), &[0xde, 0xad, 0xbe, 0xef]);
    let inspected = Engine::inspect(root.path()).unwrap();
    assert!(inspected.recovered_view.generation.number() >= 3);
    let (_, row) = Engine::inspect_get(root.path(), &tenant("acme"), &key("secret")).unwrap();
    assert!(row.is_none());

    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&tenant("acme"), &key("secret")).unwrap().1.is_none());
    assert_eq!(&*reopened.get(&tenant("acme"), &key("keep")).unwrap().1.unwrap().value, b"k");
    drop(reopened);
    // Opening finished the physical erasure, so no artifact still holds it.
    assert_absent_from_disk(root.path(), &[0xde, 0xad, 0xbe, 0xef]);
}

#[test]
fn crash_between_manifest_publish_and_wal_rotation_still_erases_wal_values() {
    let root = Scratch::new("purge-unrotated");
    // No flush: the only copy of the value is in the WAL at purge time.
    let seed = "ADVANCE 3\nPUT acme secret - deadbeefcafe\nPUT acme keep - 6b\n";
    support::successful(support::process_console(root.path(), None, seed));

    let crash = support::process_console(root.path(), Some("after-manifest"), "PURGE acme secret\n");
    assert_eq!(crash.status.code(), Some(85));
    // The replacement run is published, but the stale WAL frame still carries
    // the value until the open finishes the rotation.
    assert_survives_on_disk(root.path(), &[0xde, 0xad, 0xbe, 0xef]);
    let inspected = Engine::inspect(root.path()).unwrap();
    let (_, row) = Engine::inspect_get(root.path(), &tenant("acme"), &key("secret")).unwrap();
    assert!(row.is_none());
    // Offline inspect does not repair, so the frame is still present.
    assert!(inspected.disk.wal_bytes > 0);

    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert!(reopened.get(&tenant("acme"), &key("secret")).unwrap().1.is_none());
    assert_eq!(&*reopened.get(&tenant("acme"), &key("keep")).unwrap().1.unwrap().value, b"k");
    drop(reopened);
    assert_absent_from_disk(root.path(), &[0xde, 0xad, 0xbe, 0xef]);
}
