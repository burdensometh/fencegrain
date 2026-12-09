mod support;

use fencegrain::{Batch, Deadline, Engine, Mutation, Options, Ticket};
use support::{at, key, process_console, process_console_lenient, put, successful, tenant, Scratch, Server};

#[test]
fn retried_renewal_returns_original_generation_without_reactivating_expired_value() {
    let root = Scratch::new("ticket-retry");
    let script = "ADVANCE 100\n\
                  PUT atlas guard 150 7631 req-7\n\
                  ADVANCE 160\n\
                  GET atlas guard\n\
                  PUT atlas guard 150 7631 req-7\n\
                  GET atlas guard\n\
                  RECEIPT atlas req-7\n\
                  STATUS\n";
    let output = successful(process_console(root.path(), None, script));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[0], "OK CLOCK 0 100");
    assert_eq!(lines[1], "OK COMMIT 1");
    assert_eq!(lines[2], "OK CLOCK 1 160");
    assert_eq!(lines[3], "OK ABSENT 1 160", "renewal expired at 150");
    assert_eq!(lines[4], "OK COMMIT 1", "retry returns the original generation");
    assert_eq!(lines[5], "OK ABSENT 1 160", "retry must not reactivate the value");
    assert_eq!(lines[6], "OK RECEIPT 1 1 100");
    assert_eq!(lines[7], "TICKET guard 150");
    assert!(
        lines[8].contains("generation=1 ") && lines[8].contains("receipts=1"),
        "no new generation was committed: {}",
        lines[8]
    );
}

#[test]
fn same_ticket_with_changed_term_or_content_is_rejected() {
    let root = Scratch::new("ticket-conflict");
    let script = "ADVANCE 100\n\
                  PUT atlas guard 150 7631 req-7\n\
                  PUT atlas guard 160 7631 req-7\n\
                  PUT atlas guard 150 7632 req-7\n\
                  PUT atlas other 150 7631 req-7\n\
                  DEL atlas guard req-7\n\
                  STATUS\n";
    let output = successful(process_console_lenient(root.path(), script));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[1], "OK COMMIT 1");
    assert!(lines[2].starts_with("ERR CONFLICT "), "changed deadline: {}", lines[2]);
    assert!(lines[3].starts_with("ERR CONFLICT "), "changed value: {}", lines[3]);
    assert!(lines[4].starts_with("ERR CONFLICT "), "changed key: {}", lines[4]);
    assert!(lines[5].starts_with("ERR CONFLICT "), "changed kind: {}", lines[5]);
    assert!(
        lines[6].contains("generation=1 ") && lines[6].contains("receipts=1"),
        "conflicts commit nothing: {}",
        lines[6]
    );
}

#[test]
fn tickets_are_independent_across_tenants() {
    let root = Scratch::new("ticket-tenants");
    let script = "ADVANCE 10\n\
                  PUT atlas guard 50 7631 req-7\n\
                  PUT other guard 60 7632 req-7\n\
                  RECEIPT atlas req-7\n\
                  RECEIPT other req-7\n\
                  RECEIPT atlas unknown\n";
    let output = successful(process_console(root.path(), None, script));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[1], "OK COMMIT 1");
    assert_eq!(lines[2], "OK COMMIT 2", "same ticket in another tenant commits independently");
    assert_eq!(lines[3], "OK RECEIPT 1 1 10");
    assert_eq!(lines[4], "TICKET guard 50");
    assert_eq!(lines[5], "OK RECEIPT 1 2 10");
    assert_eq!(lines[6], "TICKET guard 60");
    assert_eq!(lines[7], "OK RECEIPT 0 0 0", "unknown ticket has no receipt");
}

#[test]
fn receipt_survives_overwrite_reopen_flush_and_compaction() {
    let root = Scratch::new("ticket-durable");
    let first = "ADVANCE 10\n\
                 PUT atlas guard 50 7631 req-9\n\
                 PUT atlas guard 60 7632\n\
                 FLUSH\n";
    successful(process_console(root.path(), None, first));

    let second = "RECEIPT atlas req-9\n\
                  PUT atlas guard 50 7631 req-9\n\
                  GET atlas guard\n\
                  ADVANCE 70\n\
                  COMPACT\n\
                  RECEIPT atlas req-9\n\
                  PUT atlas guard 50 7631 req-9\n\
                  GET atlas guard\n";
    let output = successful(process_console(root.path(), None, second));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[0], "OK RECEIPT 1 1 10", "receipt survived reopen and flush");
    assert_eq!(lines[1], "TICKET guard 50");
    assert_eq!(lines[2], "OK COMMIT 1", "retry after reopen still deduplicates");
    assert_eq!(lines[3], "OK READ 2 10 2 10 60 7632", "overwritten value is unaffected");
    assert_eq!(lines[4], "OK CLOCK 2 70");
    assert!(lines[5].starts_with("OK COMPACT "));
    assert_eq!(lines[6], "OK RECEIPT 1 1 10", "receipt survived compaction");
    assert_eq!(lines[7], "TICKET guard 50");
    assert_eq!(lines[8], "OK COMMIT 1", "dedup still works after compaction");
    assert_eq!(lines[9], "OK ABSENT 2 70", "the expired overwrite stays expired");
}

#[test]
fn ticketed_batches_deduplicate_and_reject_changed_content() {
    let root = Scratch::new("ticket-batch");
    let script = "ADVANCE 5\n\
                  BEGIN atlas req-batch\n\
                  SET a 20 61\n\
                  SET b - 62\n\
                  DELETE c\n\
                  COMMIT\n\
                  BEGIN atlas req-batch\n\
                  SET a 20 61\n\
                  SET b - 62\n\
                  DELETE c\n\
                  COMMIT\n\
                  BEGIN atlas req-batch\n\
                  SET a 20 61\n\
                  SET b - 63\n\
                  DELETE c\n\
                  COMMIT\n\
                  BEGIN atlas req-batch\n\
                  SET a 21 61\n\
                  SET b - 62\n\
                  DELETE c\n\
                  COMMIT\n\
                  RECEIPT atlas req-batch\n";
    let output = successful(process_console_lenient(root.path(), script));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[1], "OK BEGIN");
    assert_eq!(lines[5], "OK COMMIT 1");
    assert_eq!(lines[10], "OK COMMIT 1", "identical batch under one ticket deduplicates");
    assert!(lines[15].starts_with("ERR CONFLICT "), "changed value in batch: {}", lines[15]);
    assert!(lines[20].starts_with("ERR CONFLICT "), "changed deadline in batch: {}", lines[20]);
    assert_eq!(lines[21], "OK RECEIPT 3 1 5");
    assert_eq!(lines[22], "TICKET a 20");
    assert_eq!(lines[23], "TICKET b -");
    assert_eq!(lines[24], "TICKET c DELETED");
}

#[test]
fn commit_synced_before_disconnect_is_not_applied_twice() {
    let root = Scratch::new("ticket-fault");
    // The wal-synced fault syncs the commit frame and exits before the
    // acknowledgement: the upstream cannot know whether the renewal landed.
    let crashed = process_console(root.path(), Some("wal-synced"), "PUT atlas guard 50 7631 req-5\n");
    assert_eq!(crashed.status.code(), Some(82));

    let script = "PUT atlas guard 50 7631 req-5\n\
                  GET atlas guard\n\
                  ADVANCE 60\n\
                  PUT atlas guard 50 7631 req-5\n\
                  GET atlas guard\n\
                  RECEIPT atlas req-5\n\
                  FLUSH\n";
    let output = successful(process_console(root.path(), None, script));
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines[0], "OK COMMIT 1", "retry finds the synced commit");
    assert_eq!(lines[1], "OK READ 1 0 1 0 50 7631");
    assert_eq!(lines[2], "OK CLOCK 1 60");
    assert_eq!(lines[3], "OK COMMIT 1", "late retry after expiry still deduplicates");
    assert_eq!(lines[4], "OK ABSENT 1 60", "expired value is not reactivated");
    assert_eq!(lines[5], "OK RECEIPT 1 1 0");
    assert_eq!(lines[6], "TICKET guard 50");
    assert!(lines[7].starts_with("OK FLUSH "));

    // The receipt is carried by the manifest after the WAL rotates away.
    let reopened = successful(process_console(
        root.path(),
        None,
        "RECEIPT atlas req-5\nPUT atlas guard 50 7631 req-5\nSTATUS\n",
    ));
    let lines: Vec<&str> = reopened.lines().collect();
    assert_eq!(lines[0], "OK RECEIPT 1 1 0");
    assert_eq!(lines[1], "TICKET guard 50");
    assert_eq!(lines[2], "OK COMMIT 1");
    assert!(lines[3].contains("receipts=1"), "{}", lines[3]);
}

#[test]
fn engine_api_commits_once_per_tenant_ticket() {
    let root = Scratch::new("ticket-engine");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("acme");
    let ticket = Ticket::new("renew-42").unwrap();

    store.advance(at(10)).unwrap();
    let mut batch = Batch::new(org.clone());
    batch
        .add(Mutation::put(key("permit"), b"v1".to_vec(), Deadline::At(at(50))).unwrap())
        .unwrap();
    let first = store.commit_with_ticket(batch.clone(), Some(ticket.clone())).unwrap();
    let again = store.commit_with_ticket(batch.clone(), Some(ticket.clone())).unwrap();
    assert_eq!(first, again);

    let receipt = store.receipt(&org, &ticket).unwrap().unwrap();
    assert_eq!(receipt.generation, first);
    assert_eq!(receipt.committed_at, at(10));
    assert_eq!(receipt.rows.len(), 1);
    assert_eq!(receipt.rows[0].key, key("permit"));
    assert_eq!(receipt.rows[0].deadline, Some(Deadline::At(at(50))));
    assert!(store.receipt(&org, &Ticket::new("other").unwrap()).unwrap().is_none());

    let mut changed = Batch::new(org.clone());
    changed
        .add(Mutation::put(key("permit"), b"v2".to_vec(), Deadline::At(at(50))).unwrap())
        .unwrap();
    assert!(store.commit_with_ticket(changed, Some(ticket.clone())).is_err());

    // The same ticket belongs to another tenant independently.
    let island = tenant("acme2");
    let mut foreign = Batch::new(island.clone());
    foreign
        .add(Mutation::put(key("permit"), b"v2".to_vec(), Deadline::Never).unwrap())
        .unwrap();
    let independent = store
        .commit_with_ticket(foreign, Some(ticket.clone()))
        .unwrap();
    assert_ne!(independent, first);

    // Expire the value, then reopen: the retry still returns the original
    // generation and the receipt is still on record.
    store.advance(at(60)).unwrap();
    store.flush().unwrap();
    drop(store);
    let store = Engine::open(root.path(), Options::default()).unwrap();
    assert!(store.get(&org, &key("permit")).unwrap().1.is_none());
    let after_reopen = store.commit_with_ticket(batch, Some(ticket.clone())).unwrap();
    assert_eq!(after_reopen, first);
    assert!(store.get(&org, &key("permit")).unwrap().1.is_none());
    let receipt = store.receipt(&org, &ticket).unwrap().unwrap();
    assert_eq!(receipt.generation, first);
    assert_eq!(receipt.committed_at, at(10));
}

#[test]
fn receipt_queries_work_over_tcp_and_the_bundled_client() {
    let root = Scratch::new("ticket-tcp");
    let server = Server::start(root.path());
    let mut client = server.client();
    assert_eq!(client.request("ADVANCE 7"), "OK CLOCK 0 7");
    assert_eq!(client.request("PUT atlas guard 50 7631 req-7"), "OK COMMIT 1");
    assert_eq!(client.request("PUT atlas guard 50 7631 req-7"), "OK COMMIT 1");
    assert_eq!(client.request("RECEIPT atlas req-7"), "OK RECEIPT 1 1 7");
    assert_eq!(client.follow(), "TICKET guard 50");
    assert_eq!(client.request("RECEIPT atlas missing"), "OK RECEIPT 0 0 0");
    assert!(client.request("PUT atlas guard 51 7631 req-7").starts_with("ERR CONFLICT "));

    let output = support::binary()
        .arg("send")
        .arg(server.address.to_string())
        .arg("--strict")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            child
                .stdin
                .take()
                .unwrap()
                .write_all(b"RECEIPT atlas req-7\nRECEIPT atlas missing\nQUIT\n")
                .unwrap();
            child.wait_with_output()
        })
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(text, "OK RECEIPT 1 1 7\nTICKET guard 50\nOK RECEIPT 0 0 0\nOK BYE\n");
}

#[test]
fn unticketed_writes_ignore_the_ledger() {
    let root = Scratch::new("ticket-none");
    let store = Engine::open(root.path(), Options::default()).unwrap();
    let org = tenant("acme");
    store.advance(at(3)).unwrap();
    put(&store, &org, "k", b"one".to_vec(), Deadline::At(at(9)));
    put(&store, &org, "k", b"two".to_vec(), Deadline::At(at(9)));
    let (view, row) = store.get(&org, &key("k")).unwrap();
    assert_eq!(view.generation.number(), 2);
    assert_eq!(&*row.unwrap().value, b"two");
    assert_eq!(store.status().unwrap().receipts, 0);
}
