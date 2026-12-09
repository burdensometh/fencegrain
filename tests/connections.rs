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
fn purge_over_tcp_retires_the_key_for_old_pins_and_keeps_others() {
    let root = Scratch::new("purge-clients");
    let server = Server::start(root.path());
    let mut reader = server.client();
    let mut writer = server.client();

    assert_eq!(writer.request("ADVANCE 4"), "OK CLOCK 0 4");
    assert_eq!(writer.request("PUT acme secret - 6161"), "OK COMMIT 1");
    assert_eq!(writer.request("PUT acme keep - 6262"), "OK COMMIT 2");
    assert_eq!(writer.request("PUT other secret - 6363"), "OK COMMIT 3");
    assert_eq!(reader.request("SNAP acme"), "OK SNAP 1 3 4");
    assert!(writer.request("PURGE acme secret").starts_with("OK PURGE generation=4 "));
    assert!(reader.request("SGET 1 secret").starts_with("ERR MISSING"));
    assert_eq!(reader.request("SGET 1 keep"), "OK READ 3 4 2 4 - 6262");
    assert_eq!(reader.request("GET other secret"), "OK READ 4 4 3 4 - 6363");
    assert_eq!(reader.request("GET acme secret"), "OK ABSENT 4 4");
    assert!(writer.request("BEGIN acme").starts_with("OK BEGIN"));
    assert!(writer.request("PURGE acme keep").starts_with("ERR CONFLICT "));
    assert_eq!(writer.request("ABORT"), "OK ABORTED 0");
    assert!(writer.request("PURGE acme keep").starts_with("OK PURGE generation=5 "));
}
