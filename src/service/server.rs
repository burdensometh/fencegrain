use super::{run_console, Engine};
use crate::{Error, Result};
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct ServerOptions {
    pub address: SocketAddr,
    pub maximum_clients: usize,
    pub idle_timeout: Duration,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            address: SocketAddr::from(([127, 0, 0, 1], 0)),
            maximum_clients: 32,
            idle_timeout: Duration::from_secs(300),
        }
    }
}

impl ServerOptions {
    pub fn validate(self) -> Result<()> {
        if !self.address.ip().is_loopback() {
            return Err(Error::input("server address must be loopback"));
        }
        if self.maximum_clients == 0 || self.maximum_clients > 256 {
            return Err(Error::input("server client limit must be between 1 and 256"));
        }
        if self.idle_timeout.is_zero() {
            return Err(Error::input("server timeout must be positive"));
        }
        Ok(())
    }
}

struct Admission {
    active: AtomicUsize,
    maximum: usize,
}

impl Admission {
    fn reserve(self: &Arc<Self>) -> Option<ClientSlot> {
        self.active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                (active < self.maximum).then_some(active + 1)
            })
            .ok()?;
        Some(ClientSlot {
            admission: Arc::clone(self),
        })
    }
}

struct ClientSlot {
    admission: Arc<Admission>,
}

impl Drop for ClientSlot {
    fn drop(&mut self) {
        self.admission.active.fetch_sub(1, Ordering::Release);
    }
}

fn set_timeouts(stream: &TcpStream, timeout: Duration) -> io::Result<()> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.set_nodelay(true)
}

fn worker(stream: TcpStream, engine: Arc<Engine>, _slot: ClientSlot) {
    let reader = BufReader::new(&stream);
    let writer = BufWriter::new(&stream);
    if let Err(error) = run_console(engine, reader, writer) {
        match error.kind() {
            io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe => {}
            _ => eprintln!("fencegrain connection ended: {error}"),
        }
    }
}

pub fn serve(engine: Arc<Engine>, options: ServerOptions, mut announcement: impl Write) -> Result<()> {
    options.validate()?;
    let local = Path::new("tcp");
    let listener = TcpListener::bind(options.address)
        .map_err(|error| Error::io("bind loopback listener", local, error))?;
    let address = listener
        .local_addr()
        .map_err(|error| Error::io("read loopback listener address", local, error))?;
    writeln!(announcement, "LISTEN {address}")
        .and_then(|()| announcement.flush())
        .map_err(|error| Error::io("announce listener", Path::new("stdout"), error))?;
    drop(announcement);

    let admission = Arc::new(Admission {
        active: AtomicUsize::new(0),
        maximum: options.maximum_clients,
    });
    loop {
        let (mut stream, peer) = match listener.accept() {
            Ok(pair) => pair,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => continue,
            Err(error) => return Err(Error::io("accept loopback connection", local, error)),
        };
        if !peer.ip().is_loopback() {
            continue;
        }
        if let Err(error) = set_timeouts(&stream, options.idle_timeout) {
            eprintln!("fencegrain could not configure accepted connection: {error}");
            continue;
        }
        let Some(slot) = admission.reserve() else {
            let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
            let _ = stream.write_all(b"ERR LIMIT too many connections\n");
            continue;
        };
        let engine = Arc::clone(&engine);
        if let Err(error) = thread::Builder::new()
            .name("fencegrain-client".into())
            .spawn(move || worker(stream, engine, slot))
        {
            eprintln!("fencegrain could not start connection: {error}");
        }
    }
}
