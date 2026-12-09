mod support;

use fencegrain::{Batch, Deadline, Engine, Error, Generation, Guard, Options};
use support::{at, key, put, tenant, Scratch, Server};

fn open(root: &std::path::Path) -> Engine {
    Engine::open(root, Options::default()).unwrap()
}

fn generation_of(store: &Engine, owner: &fencegrain::Tenant, name: &str) -> Option<Generation> {
    store
        .get(owner, &key(name))
        .unwrap()
        .1
        .map(|row| row.generation)
}

#[test]
fn guarded_batch_commits_against_witnessed_versions() {
    let root = Scratch::new("guarded-ok");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(10)).unwrap();
    put(&store, &org, "config", b"v1".to_vec(), Deadline::Never);
    let witnessed = generation_of(&store, &org, "config").unwrap();
    assert_eq!(witnessed.number(), 1);

    let mut batch = Batch::new(org.clone());
    batch
        .guard(Guard::version(key("config"), witnessed).unwrap())
        .unwrap();
    batch
        .add(support::put_mutation("config", b"v2".to_vec(), Deadline::Never))
        .unwrap();
    let committed = store.commit_guarded(&batch).unwrap();
    assert_eq!(committed.number(), 2);
    let row = store.get(&org, &key("config")).unwrap().1.unwrap();
    assert_eq!(&*row.value, b"v2");
    assert_eq!(row.generation.number(), 2);
}

#[test]
fn absent_guard_then_conflicts_once_the_key_is_created() {
    let root = Scratch::new("guarded-absent");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(1)).unwrap();

    let mut creator = Batch::new(org.clone());
    creator.guard(Guard::absent(key("slot"))).unwrap();
    creator
        .add(support::put_mutation("slot", b"first".to_vec(), Deadline::Never))
        .unwrap();
    assert_eq!(store.commit_guarded(&creator).unwrap().number(), 1);

    // A second creator still believes the key is absent: its predicate must now
    // fail because generation 1 is the visible head.
    let mut rival = Batch::new(org.clone());
    rival.guard(Guard::absent(key("slot"))).unwrap();
    rival
        .add(support::put_mutation("slot", b"second".to_vec(), Deadline::Never))
        .unwrap();
    let conflict = store.commit_guarded(&rival).unwrap_err();
    assert!(matches!(conflict, Error::Conflict(_)), "{conflict:?}");
    assert!(conflict.to_string().contains("guard on slot"));

    let row = store.get(&org, &key("slot")).unwrap().1.unwrap();
    assert_eq!(&*row.value, b"first");
}

#[test]
fn two_racing_guards_on_the_same_version_only_one_commits() {
    let root = Scratch::new("guarded-race");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(5)).unwrap();
    put(&store, &org, "counter", b"10".to_vec(), Deadline::Never);
    let witnessed = generation_of(&store, &org, "counter").unwrap();

    let mut first = Batch::new(org.clone());
    first
        .guard(Guard::version(key("counter"), witnessed).unwrap())
        .unwrap();
    first
        .add(support::put_mutation("counter", b"11".to_vec(), Deadline::Never))
        .unwrap();
    let mut second = Batch::new(org.clone());
    second
        .guard(Guard::version(key("counter"), witnessed).unwrap())
        .unwrap();
    second
        .add(support::put_mutation("counter", b"12".to_vec(), Deadline::Never))
        .unwrap();

    assert_eq!(store.commit_guarded(&first).unwrap().number(), 2);
    let conflict = store.commit_guarded(&second).unwrap_err();
    assert!(matches!(conflict, Error::Conflict(_)));
    // The rejected batch spent no generation: the next successful commit is 3.
    put(&store, &org, "marker", b"x".to_vec(), Deadline::Never);
    assert_eq!(generation_of(&store, &org, "marker").unwrap().number(), 3);
    let row = store.get(&org, &key("counter")).unwrap().1.unwrap();
    assert_eq!(&*row.value, b"11");
}

#[test]
fn rejected_guarded_batch_keeps_every_stage_and_succeeds_after_reread() {
    let root = Scratch::new("guarded-retry");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(7)).unwrap();
    put(&store, &org, "counter", b"a".to_vec(), Deadline::Never);
    let stale = generation_of(&store, &org, "counter").unwrap();

    let mut batch = Batch::new(org.clone());
    batch.guard(Guard::version(key("counter"), stale).unwrap()).unwrap();
    batch
        .add(support::put_mutation("counter", b"b".to_vec(), Deadline::Never))
        .unwrap();
    batch
        .add(support::put_mutation("extra", b"e".to_vec(), Deadline::Never))
        .unwrap();

    // Someone advances the witnessed version out from under the batch.
    put(&store, &org, "counter", b"z".to_vec(), Deadline::Never);
    let conflict = store.commit_guarded(&batch).unwrap_err();
    assert!(matches!(conflict, Error::Conflict(_)));

    // The borrowed batch is intact: re-read the new version and re-guard it.
    let current = generation_of(&store, &org, "counter").unwrap();
    assert_ne!(current, stale);
    let mut repaired = Batch::new(org.clone());
    repaired
        .guard(Guard::version(key("counter"), current).unwrap())
        .unwrap();
    repaired
        .add(support::put_mutation("counter", b"b".to_vec(), Deadline::Never))
        .unwrap();
    repaired
        .add(support::put_mutation("extra", b"e".to_vec(), Deadline::Never))
        .unwrap();
    let generation = store.commit_guarded(&repaired).unwrap();
    assert_eq!(&*store.get(&org, &key("counter")).unwrap().1.unwrap().value, b"b");
    assert_eq!(&*store.get(&org, &key("extra")).unwrap().1.unwrap().value, b"e");
    // The earlier rejection consumed no generation, so the retry lands at 3.
    assert_eq!(generation.number(), 3);
}

#[test]
fn clock_advancing_past_a_deadline_invalidates_a_version_guard() {
    let root = Scratch::new("guarded-expiry");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(10)).unwrap();
    put(&store, &org, "ticket", b"hot".to_vec(), Deadline::At(at(20)));
    let witnessed = generation_of(&store, &org, "ticket").unwrap();

    // No writer touches the key; only the clock moves to its exact deadline,
    // at which point the value is absent. The guard must still fail.
    store.advance(at(20)).unwrap();
    let mut batch = Batch::new(org.clone());
    batch
        .guard(Guard::version(key("ticket"), witnessed).unwrap())
        .unwrap();
    batch
        .add(support::put_mutation("ticket", b"warm".to_vec(), Deadline::Never))
        .unwrap();
    let conflict = store.commit_guarded(&batch).unwrap_err();
    assert!(matches!(conflict, Error::Conflict(_)));
    assert!(store.get(&org, &key("ticket")).unwrap().1.is_none());

    // An absent guard now matches, so a fresh batch can create the key.
    let mut recreate = Batch::new(org.clone());
    recreate.guard(Guard::absent(key("ticket"))).unwrap();
    recreate
        .add(support::put_mutation("ticket", b"warm".to_vec(), Deadline::Never))
        .unwrap();
    store.commit_guarded(&recreate).unwrap();
    assert_eq!(
        &*store.get(&org, &key("ticket")).unwrap().1.unwrap().value,
        b"warm"
    );
}

#[test]
fn deletion_is_observed_by_both_kinds_of_guard() {
    let root = Scratch::new("guarded-delete");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(1)).unwrap();
    put(&store, &org, "k", b"v".to_vec(), Deadline::Never);
    let witnessed = generation_of(&store, &org, "k").unwrap();

    let mut removal = Batch::new(org.clone());
    removal.add(fencegrain::Mutation::delete(key("k"))).unwrap();
    store.commit(&removal).unwrap();

    let mut expecting_old = Batch::new(org.clone());
    expecting_old
        .guard(Guard::version(key("k"), witnessed).unwrap())
        .unwrap();
    expecting_old
        .add(support::put_mutation("k", b"x".to_vec(), Deadline::Never))
        .unwrap();
    assert!(matches!(
        store.commit_guarded(&expecting_old).unwrap_err(),
        Error::Conflict(_)
    ));

    let mut expecting_absent = Batch::new(org.clone());
    expecting_absent.guard(Guard::absent(key("k"))).unwrap();
    expecting_absent
        .add(support::put_mutation("k", b"x".to_vec(), Deadline::Never))
        .unwrap();
    store.commit_guarded(&expecting_absent).unwrap();
}

#[test]
fn guard_may_overlap_with_its_own_mutations_and_is_scoped_to_tenant() {
    let root = Scratch::new("guarded-overlap");
    let store = open(root.path());
    let left = tenant("left");
    let right = tenant("right");
    store.advance(at(3)).unwrap();
    put(&store, &left, "shared", b"L".to_vec(), Deadline::Never);
    put(&store, &right, "shared", b"R".to_vec(), Deadline::Never);
    let left_gen = generation_of(&store, &left, "shared").unwrap();

    let mut batch = Batch::new(left.clone());
    batch
        .guard(Guard::version(key("shared"), left_gen).unwrap())
        .unwrap();
    batch
        .add(support::put_mutation("shared", b"L2".to_vec(), Deadline::Never))
        .unwrap();
    store.commit_guarded(&batch).unwrap();

    // Rewriting the other tenant's identical key name does not disturb this
    // tenant's absent guard on a different key.
    let mut other = Batch::new(right.clone());
    other.guard(Guard::absent(key("isolated"))).unwrap();
    other
        .add(support::put_mutation("isolated", b"i".to_vec(), Deadline::Never))
        .unwrap();
    store.commit_guarded(&other).unwrap();
    assert_eq!(&*store.get(&right, &key("shared")).unwrap().1.unwrap().value, b"R");
}

#[test]
fn rejected_commit_leaves_no_generation_lsn_or_replayable_record() {
    let root = Scratch::new("guarded-durable");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(9)).unwrap();
    put(&store, &org, "k", b"1".to_vec(), Deadline::Never);
    let stale = Generation::from_number(1);

    let mut batch = Batch::new(org.clone());
    batch.guard(Guard::version(key("k"), stale).unwrap()).unwrap();
    batch
        .add(support::put_mutation("k", b"2".to_vec(), Deadline::Never))
        .unwrap();
    put(&store, &org, "k", b"3".to_vec(), Deadline::Never);
    assert!(matches!(
        store.commit_guarded(&batch).unwrap_err(),
        Error::Conflict(_)
    ));
    let before = store.status().unwrap();
    assert_eq!(before.view.generation.number(), 2, "rejection spends no generation");
    drop(store);

    let reopened = open(root.path());
    let after = reopened.status().unwrap();
    assert_eq!(after.lsn, before.lsn, "rejection left no WAL record");
    assert_eq!(after.view.generation.number(), 2);
    assert_eq!(&*reopened.get(&org, &key("k")).unwrap().1.unwrap().value, b"3");
    // Only the two genuine commits (generations 1 and 2) replay; the rejected
    // guarded batch added no transaction record to the WAL.
    let report = reopened.startup_report();
    assert_eq!(report.replayed_transactions, 2);
    assert_eq!(report.recovered_view.generation.number(), 2);
}

#[test]
fn wire_guards_enforce_at_commit_and_preserve_the_pending_batch() {
    let root = Scratch::new("guarded-wire");
    let server = Server::start(root.path());
    let mut worker = server.client();
    let mut rival = server.client();

    assert_eq!(worker.request("ADVANCE 4"), "OK CLOCK 0 4");
    assert_eq!(worker.request("PUT t key - 6f6e65"), "OK COMMIT 1");
    assert_eq!(worker.request("BEGIN t"), "OK BEGIN");
    assert_eq!(worker.request("GUARD key 1"), "OK GUARD 1");
    assert_eq!(worker.request("SET other - 74776f"), "OK STAGED 1");

    // The rival rewrites the guarded key between staging and commit.
    assert_eq!(rival.request("PUT t key - 74776f"), "OK COMMIT 2");
    let rejected = worker.request("COMMIT");
    assert!(rejected.starts_with("ERR CONFLICT "), "{rejected}");

    // No generation was spent and the batch remains open on this connection:
    // a direct blind PUT lands at generation 3, then the worker re-reads and
    // retries with the current version.
    assert_eq!(rival.request("PUT t probe - 70"), "OK COMMIT 3");
    let read = worker.request("GET t key");
    // OK READ <view gen> <view time> <version gen> <commit time> <deadline> <hex>
    let current = read.split_whitespace().nth(4).unwrap().to_owned();
    assert_eq!(current, "2", "{read}");
    assert_eq!(worker.request("ABORT"), "OK ABORTED 1");

    assert_eq!(worker.request("BEGIN t"), "OK BEGIN");
    assert_eq!(worker.request(&format!("GUARD key {current}")), "OK GUARD 1");
    assert_eq!(worker.request("SET other - 74777279"), "OK STAGED 1");
    assert_eq!(worker.request("COMMIT"), "OK COMMIT 4");
    let row = worker.request("GET t other");
    assert!(row.ends_with("74777279"), "{row}");
}

#[test]
fn one_failed_predicate_aborts_the_whole_multi_key_batch() {
    let root = Scratch::new("guarded-atomic");
    let store = open(root.path());
    let org = tenant("atlas");
    store.advance(at(2)).unwrap();
    put(&store, &org, "a", b"1".to_vec(), Deadline::Never);
    put(&store, &org, "b", b"1".to_vec(), Deadline::Never);
    let gen_a = generation_of(&store, &org, "a").unwrap();
    let gen_b = generation_of(&store, &org, "b").unwrap();

    // Only b changes underneath the batch; a's guard is still satisfied.
    put(&store, &org, "b", b"2".to_vec(), Deadline::Never);

    let mut batch = Batch::new(org.clone());
    batch.guard(Guard::version(key("a"), gen_a).unwrap()).unwrap();
    batch.guard(Guard::version(key("b"), gen_b).unwrap()).unwrap();
    batch
        .add(support::put_mutation("a", b"9".to_vec(), Deadline::Never))
        .unwrap();
    batch
        .add(support::put_mutation("c", b"new".to_vec(), Deadline::Never))
        .unwrap();
    assert!(matches!(
        store.commit_guarded(&batch).unwrap_err(),
        Error::Conflict(_)
    ));

    // Neither the write to a nor the creation of c became visible.
    assert_eq!(&*store.get(&org, &key("a")).unwrap().1.unwrap().value, b"1");
    assert!(store.get(&org, &key("c")).unwrap().1.is_none());
    assert_eq!(store.status().unwrap().view.generation.number(), 3);
}

#[test]
fn wire_absent_guard_uses_zero_and_duplicate_or_loose_guards_are_rejected() {
    let root = Scratch::new("guarded-wire-validate");
    let server = Server::start(root.path());
    let mut client = server.client();

    assert_eq!(client.request("BEGIN t"), "OK BEGIN");
    assert_eq!(client.request("GUARD missing 0"), "OK GUARD 1");
    let duplicate = client.request("GUARD missing 0");
    assert!(duplicate.starts_with("ERR CONFLICT "), "{duplicate}");
    client.request("ABORT");

    // Guards require an active transaction.
    assert!(client.request("GUARD x 1").starts_with("ERR CONFLICT "));
}
