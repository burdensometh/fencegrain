mod support;

use fencegrain::{Batch, Deadline, Engine, Mutation, Options};
use support::{binary, key, process_console, successful, tenant, Server, Scratch};
use std::io::Write;
use std::process::Stdio;

fn event_triple(page: &fencegrain::ExpiryPage) -> Vec<(u64, String, u64, u64, Vec<u8>)> {
    page.events
        .iter()
        .map(|event| {
            (
                event.seq,
                event.key.as_str().to_owned(),
                event.deadline.ticks(),
                event.generation.number(),
                event.value.to_vec(),
            )
        })
        .collect()
}

#[test]
fn clock_jump_reports_expiring_heads_in_deadline_order_and_masks_renewals_and_deletes() {
    let root = Scratch::new("expiry-order");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("acme");

    store.advance(support::at(10)).unwrap();
    support::put(&store, &org, "c", b"c".to_vec(), Deadline::At(support::at(50)));
    support::put(&store, &org, "a", b"a1".to_vec(), Deadline::At(support::at(100)));
    support::put(&store, &org, "r", b"old".to_vec(), Deadline::At(support::at(100)));
    support::put(&store, &org, "d", b"del".to_vec(), Deadline::At(support::at(100)));
    support::put(&store, &org, "b", b"b".to_vec(), Deadline::At(support::at(200)));

    // Delete `d` before its deadline is crossed.
    store.advance(support::at(15)).unwrap();
    let mut batch = Batch::new(org.clone());
    batch.add(Mutation::delete(key("d"))).unwrap();
    store.commit(batch).unwrap();

    // Renew `r` before its old deadline is crossed.
    store.advance(support::at(20)).unwrap();
    support::put(&store, &org, "r", b"new".to_vec(), Deadline::At(support::at(300)));

    // Nothing is due yet at time 20.
    assert!(store.expiry_feed(&org, 0, 64).unwrap().events.is_empty());

    // One jump crosses deadlines 50, 100 (twice-over masked), 200 and 300.
    store.advance(support::at(1000)).unwrap();
    let page = store.expiry_feed(&org, 0, 64).unwrap();
    assert_eq!(
        event_triple(&page),
        vec![
            (1, "c".into(), 50, 1, b"c".to_vec()),
            (2, "a".into(), 100, 2, b"a1".to_vec()),
            (3, "b".into(), 200, 5, b"b".to_vec()),
            (4, "r".into(), 300, 7, b"new".to_vec()),
        ]
    );
    assert_eq!(page.next, 4);

    // The event carries the exact version that expired at its deadline.
    let alpha = &page.events[1];
    assert_eq!(alpha.committed_at.ticks(), 10);
    assert_eq!(alpha.observed_at.ticks(), 1000);
    assert_eq!(alpha.lsn, 11);
    for event in &page.events {
        assert_eq!(event.observed_at.ticks(), 1000);
        assert_eq!(event.lsn, 11);
        assert_eq!(event.tenant.as_str(), "acme");
    }

    // Pagination uses global sequence cursors.
    let first = store.expiry_feed(&org, 0, 2).unwrap();
    assert_eq!(first.events.len(), 2);
    assert_eq!(first.next, 2);
    let second = store.expiry_feed(&org, first.next, 2).unwrap();
    assert_eq!(second.events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![3, 4]);
    assert!(store.expiry_feed(&org, 4, 10).unwrap().events.is_empty());

    // The masked keys/versions never produced an event.
    let all = store.expiry_feed(&org, 0, 512).unwrap();
    let keys: Vec<&str> = all.events.iter().map(|e| e.key.as_str()).collect();
    assert!(!keys.contains(&"d"));
    assert_eq!(
        all.events.iter().filter(|e| e.key.as_str() == "r").map(|e| e.generation.number()).collect::<Vec<_>>(),
        vec![7]
    );

    assert!(store.expiry_feed(&org, 0, 0).is_err());
    assert!(store.expiry_feed(&org, 0, 513).is_err());
}

#[test]
fn tenant_feeds_are_scoped_but_share_global_sequences() {
    let root = Scratch::new("expiry-tenants");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let acme = tenant("acme");
    let beta = tenant("beta");
    store.advance(support::at(1)).unwrap();
    support::put(&store, &acme, "x", b"a".to_vec(), Deadline::At(support::at(10)));
    support::put(&store, &beta, "y", b"b".to_vec(), Deadline::At(support::at(10)));
    store.advance(support::at(20)).unwrap();

    let page_a = store.expiry_feed(&acme, 0, 10).unwrap();
    let page_b = store.expiry_feed(&beta, 0, 10).unwrap();
    assert_eq!(page_a.events.len(), 1);
    assert_eq!(page_a.events[0].seq, 1);
    assert_eq!(page_a.events[0].tenant.as_str(), "acme");
    assert_eq!(page_b.events.len(), 1);
    assert_eq!(page_b.events[0].seq, 2);
    assert_eq!(page_b.events[0].tenant.as_str(), "beta");

    // An ack cursor is validated against the tenant whose event it names.
    assert!(store.expiry_ack(&beta, 1).is_err());
    assert_eq!(store.expiry_ack(&acme, 1).unwrap(), 1);
    assert_eq!(store.expiry_cursor(&acme).unwrap(), 1);
    assert_eq!(store.expiry_cursor(&beta).unwrap(), 0);
}

#[test]
fn acknowledged_cursor_resumes_across_reopen_flush_compaction_and_rollback() {
    let root = Scratch::new("expiry-cursor-restart");
    let org = tenant("acme");
    {
        let store = Engine::open(root.path(), Options::default()).unwrap();
        store.advance(support::at(1)).unwrap();
        support::put(&store, &org, "k1", b"1".to_vec(), Deadline::At(support::at(10)));
        store.advance(support::at(20)).unwrap();
        assert_eq!(store.expiry_feed(&org, 0, 10).unwrap().events.len(), 1);

        assert_eq!(store.expiry_ack(&org, 1).unwrap(), 1);
        support::put(&store, &org, "k2", b"2".to_vec(), Deadline::At(support::at(30)));
        store.flush().unwrap();
        // Compaction drops the already-expired k1 version; the event log must
        // retain k1 regardless.
        let report = store.compact().unwrap();
        assert!(report.versions_after <= 1);
        store.advance(support::at(40)).unwrap();

        let page = store.expiry_feed(&org, 1, 10).unwrap();
        assert_eq!(
            page.events.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
            ["k2"]
        );
        assert!(store.expiry_ack(&org, 999).is_err());
    }

    // Reopen the same directory: the default cursor and the whole event log
    // survived flush, compaction and process exit.
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(reopened.expiry_cursor(&org).unwrap(), 1);
    let all = reopened.expiry_feed(&org, 0, 100).unwrap();
    assert_eq!(
        all.events.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["k1", "k2"]
    );
    assert_eq!(reopened.expiry_event_count().unwrap(), 2);

    // A clock rollback attempt is clamped to the watermark and must not
    // regenerate events.
    assert_eq!(reopened.advance(support::at(1)).unwrap().moment.ticks(), 40);
    assert_eq!(reopened.expiry_event_count().unwrap(), 2);

    // Named subscriptions keep an independent durable cursor.
    assert_eq!(reopened.subscription_cursor("worker-a", &org).unwrap(), 0);
    let polled = reopened.subscription_poll("worker-a", &org, 1).unwrap();
    assert_eq!(polled.events.len(), 1);
    assert_eq!(polled.next, 1);
    // Polling does not advance the acknowledged position.
    assert_eq!(reopened.subscription_cursor("worker-a", &org).unwrap(), 0);
    reopened.subscription_ack("worker-a", &org, 1).unwrap();
    let resumed = reopened.subscription_poll("worker-a", &org, 10).unwrap();
    assert_eq!(
        resumed.events.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["k2"]
    );
    drop(reopened);

    let again = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(again.subscription_cursor("worker-a", &org).unwrap(), 1);
    assert_eq!(again.expiry_cursor(&org).unwrap(), 1);
}

#[test]
fn tcp_subscription_resumes_after_disconnect_and_server_restart() {
    let root = Scratch::new("expiry-tcp");
    let server = Server::start(root.path());

    // Seed two expirations through one writer connection.
    {
        let mut writer = server.client();
        assert_eq!(writer.request("ADVANCE 10"), "OK CLOCK 0 10");
        assert_eq!(writer.request("PUT acme alpha 100 61"), "OK COMMIT 1");
        assert_eq!(writer.request("PUT acme beta 20 62"), "OK COMMIT 2");
        assert_eq!(writer.request("ADVANCE 20"), "OK CLOCK 2 20");
    }

    // A downstream opens a named subscription and reads the due beta event.
    let mut reader = server.client();
    assert_eq!(reader.request("EXPIRESUB feed-1 acme"), "OK EXPIRESUB feed-1 acme 0");
    let header = reader.request("EXPIREPOLL feed-1 acme 10");
    assert!(header.starts_with("OK EXPIREPOLL 1 "), "{header}");
    assert!(header.contains("tenant=acme"));
    assert!(header.contains("after=0 next=1"));
    assert!(header.contains("subscription=feed-1"));
    let event = reader.follow();
    let fields: Vec<&str> = event.split_ascii_whitespace().collect();
    assert_eq!(fields[0], "EVENT");
    assert_eq!(fields[1], "1"); // seq
    assert_eq!(fields[2], "acme");
    assert_eq!(fields[3], "20"); // deadline
    assert_eq!(fields[4], "2"); // version generation
    assert_eq!(fields[5], "10"); // committed_at
    assert_eq!(fields[7], "4"); // clock WAL lsn
    assert_eq!(fields[8], "beta");
    assert_eq!(fields[9], "62"); // value

    assert_eq!(reader.request("EXPIREACK feed-1 acme 1"), "OK EXPIREACK feed-1 acme 1");
    assert_eq!(reader.request("EXPIRECURSOR feed-1 acme"), "OK EXPIRECURSOR feed-1 acme 1");

    // A fresh connection on the same live server resumes from the ack.
    let mut reconnect = server.client();
    assert_eq!(
        reconnect.request("EXPIRECURSOR feed-1 acme"),
        "OK EXPIRECURSOR feed-1 acme 1"
    );
    let page = reconnect.request("EXPIREPOLL feed-1 acme 10");
    assert!(page.starts_with("OK EXPIREPOLL 0 "), "{page}");
    drop(reconnect);
    drop(reader);

    // Restart the whole server process against the same directory. The ack is
    // durable in cursors.fg and the event in expiry.fg.
    drop(server);
    let server = Server::start(root.path());

    let mut reader = server.client();
    assert_eq!(reader.request("EXPIRECURSOR feed-1 acme"), "OK EXPIRECURSOR feed-1 acme 1");

    // Cross the remaining alpha deadline after restart.
    let mut writer = server.client();
    assert_eq!(writer.request("ADVANCE 100"), "OK CLOCK 2 100");
    drop(writer);

    // The subscription only receives the new alpha event, never beta again.
    let header = reader.request("EXPIREPOLL feed-1 acme 10");
    assert!(header.starts_with("OK EXPIREPOLL 1 "), "{header}");
    assert!(header.contains("after=1 next=2"));
    let event = reader.follow();
    assert!(event.starts_with("EVENT 2 acme 100 1 10 100 "), "{event}");
    assert!(event.ends_with(" alpha 61"));

    // A stateless from-start feed sees both events in deadline order.
    let header = reader.request("EXPIREFEED acme 0 10");
    assert!(header.starts_with("OK EXPIREFEED 2 "), "{header}");
    assert!(header.contains("next=2"));
    let first = reader.follow();
    let second = reader.follow();
    assert!(first.starts_with("EVENT 1 acme 20 "), "{first}");
    assert!(second.starts_with("EVENT 2 acme 100 "), "{second}");
}

#[test]
fn bundled_send_client_frames_expiry_pages_and_stays_aligned() {
    let root = Scratch::new("expiry-send");
    let server = Server::start(root.path());
    let mut setup = server.client();
    setup.request("ADVANCE 1");
    setup.request("PUT acme k 5 61");
    setup.request("ADVANCE 10");
    drop(setup);

    let mut child = binary()
        .arg("send")
        .arg(server.address.to_string())
        .arg("--strict")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input
        .write_all(
            b"EXPIRESUB s acme\nEXPIREPOLL s acme 10\nEXPIREACK s acme 1\n\
              EXPIREFEED acme 0 10\nPING\nQUIT\n",
        )
        .unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    assert!(result.status.success(), "{result:?}");
    let output = String::from_utf8(result.stdout).unwrap();
    assert!(output.contains("OK EXPIRESUB s acme 0"));
    assert!(output.contains("OK EXPIREPOLL 1 tenant=acme after=0 next=1"));
    assert!(output.lines().any(|line| line.starts_with("EVENT 1 acme 5 1 1 ")));
    assert!(output.contains("OK EXPIREACK s acme 1"));
    assert!(output.contains("OK EXPIREFEED 1 tenant=acme after=0 next=1"));
    assert!(output.ends_with("OK PONG\nOK BYE\n"), "{output}");
}

#[test]
fn observation_advance_and_far_renewal_follow_expiry_rules() {
    // An OGET-style observation advances the clock and produces the event at
    // the exact deadline, while the read itself sees the value absent.
    let root = Scratch::new("expiry-observation");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("t");
    support::put(
        &store,
        &org,
        "k",
        b"a".to_vec(),
        Deadline::At(support::at(10)),
    );
    let (view, row) = store
        .get_at_observation(&org, &key("k"), support::at(10))
        .unwrap();
    assert_eq!(view.moment.ticks(), 10);
    assert!(row.is_none());
    let page = store.expiry_feed(&org, 0, 10).unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].deadline.ticks(), 10);
    assert_eq!(page.events[0].committed_at.ticks(), 0);
    assert_eq!(page.events[0].value.as_ref(), b"a");

    // Renewing to a deadline beyond the next jump masks the old deadline even
    // though the jump crosses it; the new head reports only at its own deadline.
    let root2 = Scratch::new("expiry-renew-far");
    let store2 = Engine::open(root2.path(), Options::default()).unwrap();
    let other = tenant("u");
    store2.advance(support::at(10)).unwrap();
    support::put(&store2, &other, "k", b"old".to_vec(), Deadline::At(support::at(50)));
    store2.advance(support::at(20)).unwrap();
    support::put(&store2, &other, "k", b"new".to_vec(), Deadline::At(support::at(500)));
    store2.advance(support::at(100)).unwrap();
    assert!(store2.expiry_feed(&other, 0, 10).unwrap().events.is_empty());
    store2.advance(support::at(600)).unwrap();
    let page = store2.expiry_feed(&other, 0, 10).unwrap();
    assert_eq!(
        event_triple(&page),
        vec![(1, "k".into(), 500, 2, b"new".to_vec())]
    );
}

#[test]
fn crash_between_clock_and_events_is_reconciled_without_duplicates() {
    let root = Scratch::new("expiry-crash-reconcile");
    successful(process_console(
        root.path(),
        None,
        "ADVANCE 10\nPUT t m 50 6d\nPUT t k 100 61\n",
    ));

    // wal-synced: the complete clock frame is durable and the process exits 82
    // before expiry events are produced.
    let crashed = process_console(root.path(), Some("wal-synced"), "ADVANCE 100\n");
    assert_eq!(crashed.status.code(), Some(82), "{crashed:?}");

    // Offline inspection sees the recovered clock but no reconciled events.
    let report = Engine::inspect(root.path()).unwrap();
    assert_eq!(report.recovered_view.moment.ticks(), 100);
    assert_eq!(report.expiry_events, 0);

    // Opening via the library reconciles the missing transition exactly once,
    // returning events in deadline order with the crossing clock LSN.
    let store = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(store.startup_report().expiry_recovered, 2);
    assert_eq!(store.expiry_event_count().unwrap(), 2);
    let page = store.expiry_feed(&tenant("t"), 0, 64).unwrap();
    assert_eq!(
        page.events
            .iter()
            .map(|e| (e.seq, e.key.as_str(), e.deadline.ticks(), e.generation.number(), e.lsn))
            .collect::<Vec<_>>(),
        vec![(1, "m", 50, 1, 4), (2, "k", 100, 2, 4),]
    );
    assert_eq!(page.events[0].value.as_ref(), b"m");
    assert_eq!(page.events[1].value.as_ref(), b"a");
    drop(store);

    // Reopening is idempotent: no second production pass and no duplicates.
    let reopened = Engine::open(root.path(), Options::default()).unwrap();
    assert_eq!(reopened.startup_report().expiry_recovered, 0);
    assert_eq!(reopened.expiry_event_count().unwrap(), 2);
    let page = reopened.expiry_feed(&tenant("t"), 0, 64).unwrap();
    assert_eq!(
        page.events.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["m", "k"]
    );
    drop(reopened);

    // The offline CLI prints the same durable stream.
    let cli = binary().arg("expiry").arg(root.path()).output().unwrap();
    assert!(cli.status.success(), "{cli:?}");
    let cli_out = String::from_utf8(cli.stdout).unwrap();
    let events: Vec<&str> = cli_out.lines().filter(|l| l.starts_with("EVENT ")).collect();
    assert_eq!(events.len(), 2, "{cli_out}");
    assert!(events[0].starts_with("EVENT 1 t 50 1 10 100 4 m 6d"), "{}", events[0]);
    assert!(events[1].starts_with("EVENT 2 t 100 2 10 100 4 k 61"), "{}", events[1]);
}

#[test]
fn partial_clock_frame_is_trimmed_and_redelivered_once() {
    let root = Scratch::new("expiry-partial-clock");
    successful(process_console(
        root.path(),
        None,
        "ADVANCE 10\nPUT t k 100 61\n",
    ));

    let crashed = process_console(root.path(), Some("wal-partial"), "ADVANCE 200\n");
    assert_eq!(crashed.status.code(), Some(81), "{crashed:?}");

    // The torn clock suffix is trimmed on open; re-issuing the advance produces
    // exactly one expiry event.
    let reopened = successful(process_console(
        root.path(),
        None,
        "ADVANCE 200\nEXPIREFEED t 0 64\n",
    ));
    assert!(reopened.contains("OK CLOCK 1 200"));
    let events: Vec<&str> = reopened.lines().filter(|l| l.starts_with("EVENT ")).collect();
    assert_eq!(events.len(), 1, "{reopened}");
    assert!(events[0].starts_with("EVENT 1 t 100 1 10 200 3 k 61"), "{}", events[0]);
}
