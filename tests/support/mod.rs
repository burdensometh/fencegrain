#![allow(dead_code)]

use fencegrain::{Batch, Deadline, Engine, Key, Moment, Mutation, Tenant};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

pub(crate) struct Scratch {
    root: PathBuf,
}

impl Scratch {
    pub(crate) fn new(name: &str) -> Self {
        loop {
            let count = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!(
                "fencegrain-{}-{count}-{name}",
                std::process::id(),
            ));
            match fs::create_dir(&root) {
                Ok(()) => return Self { root },
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create {}: {error}", root.display()),
            }
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.root
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub(crate) fn tenant(value: &str) -> Tenant {
    Tenant::new(value).unwrap()
}

pub(crate) fn key(value: &str) -> Key {
    Key::new(value).unwrap()
}

pub(crate) fn at(ticks: u64) -> Moment {
    Moment::from_ticks(ticks)
}

pub(crate) fn put(engine: &Engine, owner: &Tenant, name: &str, value: Vec<u8>, deadline: Deadline) {
    let mut batch = Batch::new(owner.clone());
    batch.add(Mutation::put(key(name), value, deadline).unwrap()).unwrap();
    engine.commit(batch).unwrap();
}

pub(crate) fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_fencegrain"))
}

pub(crate) fn process_console(root: &Path, fault: Option<&str>, input: &str) -> Output {
    let mut command = binary();
    command.arg("console").arg(root).arg("--strict");
    if let Some(fault) = fault {
        command.arg("--fault").arg(fault);
    }
    let mut child = command.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut sender = child.stdin.take().unwrap();
    sender.write_all(input.as_bytes()).unwrap();
    drop(sender);
    child.wait_with_output().unwrap()
}

pub(crate) fn process_console_lenient(root: &Path, input: &str) -> Output {
    let mut child = binary()
        .arg("console")
        .arg(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut sender = child.stdin.take().unwrap();
    sender.write_all(input.as_bytes()).unwrap();
    drop(sender);
    child.wait_with_output().unwrap()
}

pub(crate) fn successful(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

pub(crate) struct Server {
    child: Child,
    pub(crate) address: SocketAddr,
}

impl Server {
    pub(crate) fn start(path: &Path) -> Self {
        let mut child = binary()
            .arg("serve").arg(path)
            .arg("--bind").arg("127.0.0.1:0")
            .arg("--timeout").arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut server_line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut server_line)
            .unwrap();
        let address = server_line
            .trim_end()
            .strip_prefix("LISTEN ")
            .unwrap_or_else(|| panic!("server failed to announce endpoint: {server_line:?}"))
            .parse()
            .unwrap();
        Self { child, address }
    }

    pub(crate) fn client(&self) -> Client {
        Client::connect(self.address)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(crate) struct Client {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    pub(crate) fn connect(address: SocketAddr) -> Self {
        let writer = TcpStream::connect_timeout(&address, Duration::from_secs(3)).unwrap();
        writer.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        writer.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        writer.set_nodelay(true).unwrap();
        let reader = BufReader::new(writer.try_clone().unwrap());
        Self { writer, reader }
    }

    pub(crate) fn request(&mut self, line: &str) -> String {
        writeln!(self.writer, "{line}").unwrap();
        self.follow()
    }

    pub(crate) fn follow(&mut self) -> String {
        let mut line = String::new();
        assert_ne!(self.reader.read_line(&mut line).unwrap(), 0, "unexpected disconnect");
        assert!(line.ends_with('\n'));
        line.trim_end().to_owned()
    }
}
