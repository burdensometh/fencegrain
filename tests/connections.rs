mod support;

use fencegrain::{Engine, Error};
use support::{binary, Scratch, Server};
use std::io::Write;
use std::process::Stdio;

#[test]
fn independent_readers_see_atomic_batches_and_connection_bound_pins() {
    let root = Scratch::new("clients");
    let server = Server::start(root.path());
    let mut reader = server.client();
    let mut writer = server.client();
    assert!(matches!(Engine::inspect(root.path()), Err(Error::Busy(_))));

    assert_eq!(writer.request("ADVANCE 12"), "OK CLOCK 0 12");
    assert_eq!(writer.request("BEGIN rent"), "OK BEGIN");
    assert_eq!(writer.request("SET a 25 61"), "OK STAGED 1");
    assert_eq!(writer.request("SET b - 62"), "OK STAGED 2");
    assert_eq!(reader.request("SCAN rent - - 8"), "OK SCAN 0 12 0 - 0");
    assert_eq!(writer.request("COMMIT"), "OK COMMIT 1");
    assert_eq!(reader.request("SNAP rent"), "OK SNAP 1 1 12");
    assert!(writer.request("SGET 1 a").starts_with("ERR MISSING "));
    assert_eq!(writer.request("PUT rent b - 63"), "OK COMMIT 2");
    assert_eq!(writer.request("ADVANCE 25"), "OK CLOCK 2 25");
    assert!(writer.request("COMPACT").starts_with("OK COMPACT "));
    assert_eq!(reader.request("SSCAN 1 - - 8"), "OK SCAN 1 12 2 - 2");
    assert_eq!(reader.follow(), "ROW a 1 12 25 61");
    assert_eq!(reader.follow(), "ROW b 1 12 - 62");
    assert_eq!(writer.request("GET rent a"), "OK ABSENT 2 25");
    assert_eq!(reader.request("DROP 1"), "OK DROPPED");
    assert!(reader.request("SGET 1 a").starts_with("ERR MISSING "));
}

#[test]
fn bundled_tcp_client_handles_multiline_and_keeps_stream_aligned() {
    let root = Scratch::new("send");
    let server = Server::start(root.path());
    let mut child = binary().arg("send").arg(server.address.to_string()).arg("--strict")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(
        b"PUT t a 2 61\nSNAP t\nADVANCE 2\nSNAP t\nDIFF 1 2 - - 4\nFLUSH\nRUNS\nPING\nQUIT\n",
    ).unwrap();
    drop(input);
    let result = child.wait_with_output().unwrap();
    assert!(result.status.success(), "{result:?}");
    let output = String::from_utf8(result.stdout).unwrap();
    assert!(output.contains("DELTA REMOVED a\nDELTA BEFORE 1 0 2 61\nDELTA AFTER ABSENT\n"));
    assert!(output.contains("RUN SEGMENT table-"));
    assert!(output.ends_with("OK PONG\nOK BYE\n"));
}

#[test]
fn reserved_wire_view_waits_for_time_and_cancels_without_touching_ordinary_reads() {
    let root = Scratch::new("reserve-wire");
    let server = Server::start(root.path());
    let mut reader = server.client();
    let mut writer = server.client();

    assert_eq!(writer.request("ADVANCE 12"), "OK CLOCK 0 12");
    assert_eq!(writer.request("PUT rent a - 61"), "OK COMMIT 1");
    assert_eq!(reader.request("RESERVE rent 20"), "OK SNAP 1 1 20");
    // Reserving did not move the announced clock for ordinary reads.
    assert_eq!(reader.request("GET rent a"), "OK READ 1 12 1 12 - 61");
    // The view is not readable until the agreed time.
    assert!(reader.request("SGET 1 a").starts_with("ERR CONFLICT "));

    assert_eq!(writer.request("ADVANCE 20"), "OK CLOCK 1 20");
    assert_eq!(writer.request("PUT rent a - 62"), "OK COMMIT 2");
    // The reserved view keeps generation 1's value at time 20; the ordinary
    // read at the same time sees the later commit.
    assert_eq!(reader.request("SGET 1 a"), "OK READ 1 20 1 12 - 61");
    assert_eq!(writer.request("GET rent a"), "OK READ 2 20 2 20 - 62");

    // Cancel a second reservation before its time and it stays unusable.
    assert_eq!(reader.request("RESERVE rent 30"), "OK SNAP 2 2 30");
    assert_eq!(reader.request("CANCEL 2"), "OK DROPPED");
    assert!(reader.request("SGET 2 a").starts_with("ERR MISSING "));
    assert_eq!(writer.request("ADVANCE 30"), "OK CLOCK 2 30");
    assert!(reader.request("SGET 2 a").starts_with("ERR MISSING "));
    // The earlier view is still usable and still fixed at time 20.
    assert_eq!(reader.request("SGET 1 a"), "OK READ 1 20 1 12 - 61");
}
