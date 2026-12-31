//! Persistent loopback HTTP/TLS server shared across request benchmark drivers.

use std::{
  io::{self, Read, Write},
  net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use rustls::{ClientConfig, ServerConfig, ServerConnection, StreamOwned};

use crate::case::cert::{self, CertOpt};

/// Header terminator searched for by the server state machine.
const HEAD_END: &[u8; 4] = b"\r\n\r\n";
/// Loopback address every listener binds to.
pub(super) const HOST: Ipv4Addr = Ipv4Addr::LOCALHOST;
/// Per-socket read and write deadline, so a broken peer never parks a handler.
pub(super) const IO_TIMEOUT: Duration = Duration::from_secs(5);
/// ALPN protocol both peers negotiate.
const ALPN: &[u8] = b"http/1.1";
/// Idle poll of the accept loop while waiting for a stop request.
const STOP_POLL: Duration = Duration::from_millis(1);

/// Transport a scene runs on.
#[derive(Clone, Copy)]
pub(super) enum Wire {
  /// Plain HTTP/1.1.
  Http,
  /// TLS wrapped HTTP/1.1.
  Https,
}

impl Wire {
  /// URL scheme of this transport.
  const fn scheme(self) -> &'static str {
    match self {
      Self::Http => "http",
      Self::Https => "https",
    }
  }
}

/// Client and server side of the self-signed TLS pair shared by an HTTPS scene.
pub(super) struct TlsPair {
  /// Configuration handed to both clients.
  pub(super) client: ClientConfig,
  /// Configuration the server handlers terminate with.
  pub(super) server: Arc<ServerConfig>,
}

/// Persistent loopback server of one scene.
///
/// The listener and its accept thread start once per case and stay outside the
/// timed region. Every accepted connection is served by its own detached
/// handler thread, so concurrent clients never queue behind one another.
pub(super) struct Server {
  /// Base URL of the scene, ending after the port.
  pub(super) base: String,
  /// TLS material of an HTTPS scene.
  pub(super) tls: Option<TlsPair>,
  /// Address the stop wake-up connects to.
  addr: SocketAddr,
  /// Set by [`Drop`] to stop the accept loop and its handlers.
  stop: Arc<AtomicBool>,
  /// Accept thread, joined when the case drops.
  join: Option<JoinHandle<()>>,
}

impl Server {
  /// Binds one loopback listener, starts its accept thread and prepares TLS.
  pub(super) fn new(wire: Wire, body_byte: usize) -> Self {
    let listener = TcpListener::bind((HOST, 0)).expect("bind request scene listener");
    let addr = listener.local_addr().expect("request scene addr");
    let tls = matches!(wire, Wire::Https).then(tls_pair);
    let stop = Arc::new(AtomicBool::new(false));
    let response = Arc::new(response_of(body_byte));
    let handler_tls = tls.as_ref().map(|tls| Arc::clone(&tls.server));
    let handler_stop = Arc::clone(&stop);
    let join = thread::spawn(move || {
      listener
        .set_nonblocking(true)
        .expect("request listener nonblocking");
      while !handler_stop.load(Ordering::Relaxed) {
        match listener.accept() {
          Ok((sock, _)) => {
            // macOS and the other BSDs let an accepted socket inherit the
            // listener's `O_NONBLOCK`, while Linux does not. The handler pump
            // relies on a blocking read bounded by `SO_RCVTIMEO`, so the
            // inherited flag has to be cleared on every platform.
            sock
              .set_nonblocking(false)
              .expect("request handler blocking");
            let response = Arc::clone(&response);
            let tls = handler_tls.clone();
            let stop = Arc::clone(&handler_stop);
            thread::spawn(move || serve(sock, tls, response, stop));
          }
          Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
            thread::sleep(STOP_POLL);
          }
          Err(_) => break,
        }
      }
    });
    Self {
      base: format!("{}://{HOST}:{}", wire.scheme(), addr.port()),
      tls,
      addr,
      stop,
      join: Some(join),
    }
  }
}

impl Drop for Server {
  fn drop(&mut self) {
    self.stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(self.addr);
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
  }
}

/// Builds one complete response with a fixed-length body.
fn response_of(body_byte: usize) -> Vec<u8> {
  let mut out =
    format!("HTTP/1.1 200 OK\r\nContent-Length: {body_byte}\r\nContent-Type: text/plain\r\n\r\n")
      .into_bytes();
  out.resize(out.len() + body_byte, b'o');
  out
}

/// Builds one self-signed certificate pair trusted by both clients.
fn tls_pair() -> TlsPair {
  // The fixture certificate carries the loopback IP SAN, so the URL passes
  // hostname verification without a host table.
  let pair = cert::build(CertOpt {
    alpn: Some(ALPN),
    tls13_only: false,
    resume: false,
  });
  TlsPair {
    client: pair.client,
    server: pair.server,
  }
}

/// Serves one accepted connection until the peer closes or the case stops.
fn serve(
  mut sock: TcpStream,
  tls: Option<Arc<ServerConfig>>,
  response: Arc<Vec<u8>>,
  stop: Arc<AtomicBool>,
) {
  let _ = sock.set_nodelay(true);
  let _ = sock.set_read_timeout(Some(IO_TIMEOUT));
  let _ = sock.set_write_timeout(Some(IO_TIMEOUT));
  match tls {
    Some(cfg) => {
      let Ok(conn) = ServerConnection::new(cfg) else {
        return;
      };
      let mut stream = StreamOwned::new(conn, sock);
      pump(&mut stream, &response, &stop);
      stream.conn.send_close_notify();
      let _ = stream.flush();
    }
    None => pump(&mut sock, &response, &stop),
  }
}

/// Reads requests and writes one response each until the peer closes.
fn pump<S: Read + Write>(sock: &mut S, response: &[u8], stop: &AtomicBool) {
  let mut buf = Vec::with_capacity(256);
  let mut scratch = [0_u8; 512];
  while !stop.load(Ordering::Relaxed) {
    let end = loop {
      if let Some(end) = head_end(&buf) {
        break end;
      }
      match sock.read(&mut scratch) {
        Ok(0) => return,
        Ok(cnt) => buf.extend_from_slice(&scratch[..cnt]),
        Err(err)
          if matches!(
            err.kind(),
            io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
          ) =>
        {
          if err.kind() == io::ErrorKind::Interrupted {
            continue;
          }
          return;
        }
        Err(_) => return,
      }
    };
    buf.drain(..end);
    if sock.write_all(response).is_err() || sock.flush().is_err() {
      return;
    }
  }
}

/// Position just past the header terminator, or `None` while it is incomplete.
fn head_end(buf: &[u8]) -> Option<usize> {
  buf
    .windows(HEAD_END.len())
    .position(|win| win == HEAD_END)
    .map(|pos| pos + HEAD_END.len())
}
