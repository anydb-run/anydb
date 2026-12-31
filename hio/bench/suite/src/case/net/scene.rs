//! Runtime-neutral network scene bodies.
//!
//! Every scene is written once over [`NetRt`], which names the runtime types,
//! the readiness/IO entry points and the spawn hook of one adapter. A runtime
//! module then only implements that trait, so the echo, drain, churn, ping,
//! UDP batch, multi-connection and proxy topologies cannot drift between the
//! libraries under comparison.
//!
//! Buffers move by value and come back beside the completion. That is the
//! completion-based calling convention of `compio` and `monoio`; the readiness
//! adapters take the same shape by handing the same `Vec` back, so the loop
//! recycles one buffer per role on every runtime instead of paying an
//! allocation per operation.

use core::fmt;
#[cfg(unix)]
use std::path::Path;
use std::{
  future::Future,
  hint::black_box,
  mem::take,
  net::SocketAddr,
  pin::Pin,
  task::{Context, Poll},
};

use super::{BATCH_PKT, CHUNK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL};

/// Result a runtime's join future yields for a spawned scene task.
pub(crate) trait JoinOut {
  /// Value the task completed with.
  type Out;

  /// Panics when the spawned task failed, so a broken scene fails its row
  /// instead of leaving the peer waiting for a message that never arrives.
  fn join_ok(self) -> Self::Out;
}

impl<T, E: fmt::Debug> JoinOut for Result<T, E> {
  type Out = T;

  fn join_ok(self) -> T {
    self.expect("scene task failed")
  }
}

/// Completion future that unwraps a runtime join result into its value.
///
/// `tokio` and `compio` report a task panic or cancellation through their join
/// handle; the scene bodies await server tasks, so the failure must surface on
/// the driving thread where the harness records the row as skipped.
pub(crate) struct JoinUnwrap<F>(pub F);

impl<F: Future + Unpin> Future for JoinUnwrap<F>
where
  F::Output: JoinOut,
{
  type Output = <F::Output as JoinOut>::Out;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.get_mut().0)
      .poll(cx)
      .map(JoinOut::join_ok)
  }
}

/// One runtime adapter over which every network scene is written.
///
/// The runtime handle is an associated type rather than a `&self`, so a scene
/// body stays a plain `'static` future that the adapter can drive itself.
pub(crate) trait NetRt: Sized + 'static {
  /// Implementation name stamped into the result row.
  const NAME: &'static str;
  /// Runtime handle the case owns between timed batches.
  type Rt: 'static;
  /// Listener of the TCP scenes.
  type TcpListener: 'static;
  /// Connected stream of the TCP scenes.
  type TcpStream: 'static;
  /// Datagram socket of the UDP scenes.
  type Udp: 'static;
  /// Completion handle of one spawned task.
  type Join: Future<Output = ()> + 'static;
  /// Completion handle of one task that reports a value back.
  type JoinOut<T: 'static>: Future<Output = T> + 'static;

  /// Builds one runtime handle.
  fn rt() -> Self::Rt;

  /// Drives one scene body to completion on `rt`.
  fn drive<F: Future<Output = u64> + 'static>(rt: &mut Self::Rt, fut: F) -> u64;

  /// Drives one setup or teardown body and returns its output.
  fn block<T: 'static, F: Future<Output = T> + 'static>(rt: &mut Self::Rt, fut: F) -> T;

  /// Spawns one background task and returns a completion future.
  fn spawn(fut: impl Future<Output = ()> + 'static) -> Self::Join;

  /// Spawns one task whose value the joiner needs, such as a connection the
  /// next batch reuses.
  fn spawn_out<T: 'static, F: Future<Output = T> + 'static>(fut: F) -> Self::JoinOut<T>;

  /// Binds a loopback TCP listener.
  async fn bind_tcp() -> Self::TcpListener;

  /// Local address of a bound listener.
  fn tcp_addr(listener: &Self::TcpListener) -> SocketAddr;

  /// Accepts one connection.
  async fn accept_tcp(listener: &Self::TcpListener) -> Self::TcpStream;

  /// Connects to `addr`.
  async fn connect_tcp(addr: SocketAddr) -> Self::TcpStream;

  /// Enables or disables `TCP_NODELAY`.
  fn nodelay(stream: &Self::TcpStream, on: bool);

  /// Receives up to the buffer capacity.
  async fn read(stream: &mut Self::TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>);

  /// Receives exactly the buffer capacity.
  async fn read_exact(stream: &mut Self::TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>);

  /// Sends the whole buffer.
  async fn write_all(stream: &mut Self::TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>);

  /// Binds a loopback UDP socket.
  async fn bind_udp() -> Self::Udp;

  /// Local address of a bound datagram socket.
  fn udp_addr(sock: &Self::Udp) -> SocketAddr;

  /// Sends `buf[..len]` to `to`, returning the recycled buffer.
  ///
  /// The readiness adapters send exactly `len` bytes. The completion adapters
  /// send the buffer's own contents, because their `IoBuf` only accepts owned
  /// buffers; every scene passes `len == buf.len()`, which their adapters
  /// assert.
  async fn udp_send(sock: &Self::Udp, buf: Vec<u8>, len: usize, to: SocketAddr)
  -> (usize, Vec<u8>);

  /// Receives one datagram, returning its length, sender and recycled buffer.
  async fn udp_recv(sock: &Self::Udp, buf: Vec<u8>) -> (usize, SocketAddr, Vec<u8>);
}

/// Unix domain extension of [`NetRt`], implemented only on unix hosts.
#[cfg(unix)]
pub(crate) trait NetUds: NetRt {
  /// Listener of the unix domain scenes.
  type UnixListener: 'static;
  /// Connected local stream.
  type UnixStream: 'static;

  /// Binds a listener at `path`.
  async fn bind_uds(path: &Path) -> Self::UnixListener;

  /// Accepts one local connection.
  async fn accept_uds(listener: &Self::UnixListener) -> Self::UnixStream;

  /// Connects to `path`.
  async fn connect_uds(path: &Path) -> Self::UnixStream;

  /// Receives up to the buffer capacity.
  async fn uds_read(stream: &mut Self::UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>);

  /// Sends the whole buffer.
  async fn uds_write_all(stream: &mut Self::UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>);

  /// Removes a bound socket file.
  fn unlink_uds(path: &Path);
}

/// One steady-state scene that keeps its endpoints open across batches.
///
/// Construction only builds the runtime handle, so registering a scene opens
/// no socket and starts no worker thread. The first [`Self::prep`] performs the
/// bind/connect handshake once, later calls are no-ops, `run` drives only the
/// timed transfers, and dropping the scene closes everything. This is the same
/// model as the `hio` rows, so a per-batch reconnect never enters the latency
/// tail.
pub(crate) trait NetScene<L: NetRt>: 'static {
  /// Builds the scene without opening any endpoint.
  fn new() -> Self;

  /// Opens the endpoints once; every later call returns immediately.
  fn prep(&mut self);

  /// Runs one timed batch of `iter` units over the open endpoints.
  fn run(&mut self, iter: u64) -> u64;
}

/// Sequential request round trip over one echo connection.
pub(crate) struct Echo64<L: NetRt> {
  /// Runtime that drives both ends.
  rt: L::Rt,
  /// Client connection reused across batches.
  sock: Option<L::TcpStream>,
  /// Server connection reused across batches.
  srv_sock: Option<L::TcpStream>,
}

impl<L: NetRt> NetScene<L> for Echo64<L> {
  fn new() -> Self {
    Self {
      rt: L::rt(),
      sock: None,
      srv_sock: None,
    }
  }

  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let (sock, srv_sock) = L::block(&mut self.rt, async {
      let listener = L::bind_tcp().await;
      let peer = L::tcp_addr(&listener);
      let sock = L::connect_tcp(peer).await;
      L::nodelay(&sock, true);
      let srv_sock = L::accept_tcp(&listener).await;
      L::nodelay(&srv_sock, true);
      (sock, srv_sock)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let sock = self.sock.take().expect("echo client");
    let srv_sock = self.srv_sock.take().expect("echo server");
    let (sock, srv_sock) = L::block(&mut self.rt, async move {
      let srv = L::spawn_out(async move {
        let mut sock = srv_sock;
        let mut buf = vec![0_u8; MSG];
        for _ in 0..iter {
          (_, buf) = L::read_exact(&mut sock, buf).await;
          (_, buf) = L::write_all(&mut sock, buf).await;
        }
        sock
      });
      let mut sock = sock;
      let mut buf = vec![0x11_u8; MSG];
      for _ in 0..iter {
        (_, buf) = L::write_all(&mut sock, buf).await;
        (_, buf) = L::read_exact(&mut sock, buf).await;
      }
      black_box(&buf);
      let srv_sock = srv.await;
      (sock, srv_sock)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
    iter
  }
}

/// Bulk one-way stream through one drained connection.
pub(crate) async fn pipe64k<L: NetRt>(_iter: u64) -> u64 {
  let listener = L::bind_tcp().await;
  let peer = L::tcp_addr(&listener);
  let server = L::spawn(async move {
    let mut sock = L::accept_tcp(&listener).await;
    L::nodelay(&sock, true);
    let mut buf = vec![0_u8; CHUNK];
    let mut left = TOTAL;
    while left > 0 {
      let (got, back) = L::read(&mut sock, buf).await;
      assert!(got > 0, "unexpected EOF in {} pipe", L::NAME);
      black_box(&back[..got]);
      left -= got as u64;
      buf = back;
    }
  });
  let mut sock = L::connect_tcp(peer).await;
  L::nodelay(&sock, true);
  let mut buf = vec![0x22_u8; CHUNK];
  for _ in 0..TOTAL / CHUNK as u64 {
    (_, buf) = L::write_all(&mut sock, buf).await;
  }
  server.await;
  TOTAL
}

/// Connect, one exchange and close, the churn scene.
pub(crate) async fn conn_rate<L: NetRt>(iter: u64) -> u64 {
  let listener = L::bind_tcp().await;
  let peer = L::tcp_addr(&listener);
  let server = L::spawn(async move {
    // One payload buffer serves every accepted connection.
    let mut buf = vec![0_u8; 1];
    for _ in 0..iter {
      let mut sock = L::accept_tcp(&listener).await;
      L::nodelay(&sock, true);
      (_, buf) = L::read_exact(&mut sock, buf).await;
      (_, buf) = L::write_all(&mut sock, buf).await;
    }
  });
  let mut buf = vec![7_u8; 1];
  for _ in 0..iter {
    let mut sock = L::connect_tcp(peer).await;
    L::nodelay(&sock, true);
    (_, buf) = L::write_all(&mut sock, buf).await;
    (_, buf) = L::read_exact(&mut sock, buf).await;
  }
  server.await;
  iter
}

/// UDP request round trip between two bound sockets.
pub(crate) struct UdpPing<L: NetRt> {
  /// Runtime that drives both ends.
  rt: L::Rt,
  /// Client socket reused across batches.
  probe: Option<L::Udp>,
  /// Echo socket reused across batches.
  echo: Option<L::Udp>,
  /// Address the probe sends to.
  echo_addr: Option<SocketAddr>,
}

impl<L: NetRt> NetScene<L> for UdpPing<L> {
  fn new() -> Self {
    Self {
      rt: L::rt(),
      probe: None,
      echo: None,
      echo_addr: None,
    }
  }

  fn prep(&mut self) {
    if self.probe.is_some() {
      return;
    }
    let (probe, echo, echo_addr) = L::block(&mut self.rt, async {
      let probe = L::bind_udp().await;
      let echo = L::bind_udp().await;
      let echo_addr = L::udp_addr(&echo);
      (probe, echo, echo_addr)
    });
    self.probe = Some(probe);
    self.echo = Some(echo);
    self.echo_addr = Some(echo_addr);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let probe = self.probe.take().expect("udp probe");
    let echo = self.echo.take().expect("udp echo");
    let echo_addr = self.echo_addr.expect("udp echo addr");
    let (probe, echo) = L::block(&mut self.rt, async move {
      let srv = L::spawn_out(async move {
        let mut buf = vec![0_u8; MSG];
        for _ in 0..iter {
          let (got, from, back) = L::udp_recv(&echo, buf).await;
          (_, buf) = L::udp_send(&echo, back, got, from).await;
        }
        echo
      });
      let mut buf = vec![0x33_u8; MSG];
      for _ in 0..iter {
        (_, buf) = L::udp_send(&probe, buf, MSG, echo_addr).await;
        (_, _, buf) = L::udp_recv(&probe, buf).await;
      }
      black_box(&buf);
      let echo = srv.await;
      (probe, echo)
    });
    self.probe = Some(probe);
    self.echo = Some(echo);
    iter
  }
}

/// Unix domain bulk stream through one drained connection.
#[cfg(unix)]
pub(crate) async fn uds64k<L: NetUds>(_iter: u64) -> u64 {
  let path = super::uds_path(L::NAME);
  L::unlink_uds(&path);
  let listener = L::bind_uds(&path).await;
  let server = L::spawn(async move {
    let mut sock = L::accept_uds(&listener).await;
    let mut buf = vec![0_u8; CHUNK];
    let mut left = TOTAL;
    while left > 0 {
      let (got, back) = L::uds_read(&mut sock, buf).await;
      assert!(got > 0, "unexpected EOF in {} uds pipe", L::NAME);
      black_box(&back[..got]);
      left -= got as u64;
      buf = back;
    }
  });
  let mut sock = L::connect_uds(&path).await;
  let mut buf = vec![0x44_u8; CHUNK];
  for _ in 0..TOTAL / CHUNK as u64 {
    (_, buf) = L::uds_write_all(&mut sock, buf).await;
  }
  server.await;
  L::unlink_uds(&path);
  TOTAL
}

/// Sixty-four concurrent echo connections, one round trip each per iteration.
pub(crate) struct EchoMulti64<L: NetRt> {
  /// Runtime that drives both ends.
  rt: L::Rt,
  /// Client connections reused across batches.
  sock_li: Vec<L::TcpStream>,
  /// Server connections reused across batches.
  srv_li: Vec<L::TcpStream>,
}

impl<L: NetRt> NetScene<L> for EchoMulti64<L> {
  fn new() -> Self {
    Self {
      rt: L::rt(),
      sock_li: Vec::new(),
      srv_li: Vec::new(),
    }
  }

  fn prep(&mut self) {
    if !self.sock_li.is_empty() {
      return;
    }
    let (sock_li, srv_li) = L::block(&mut self.rt, async {
      let listener = L::bind_tcp().await;
      let peer = L::tcp_addr(&listener);
      let mut sock_li = Vec::with_capacity(MULTI_CONN);
      let mut srv_li = Vec::with_capacity(MULTI_CONN);
      for _ in 0..MULTI_CONN {
        let sock = L::connect_tcp(peer).await;
        L::nodelay(&sock, true);
        let srv = L::accept_tcp(&listener).await;
        L::nodelay(&srv, true);
        sock_li.push(sock);
        srv_li.push(srv);
      }
      (sock_li, srv_li)
    });
    self.sock_li = sock_li;
    self.srv_li = srv_li;
  }

  fn run(&mut self, iter: u64) -> u64 {
    let sock_li = take(&mut self.sock_li);
    let srv_li = take(&mut self.srv_li);
    let (sock_li, srv_li) = L::block(&mut self.rt, async move {
      let mut srv_h_li = Vec::with_capacity(MULTI_CONN);
      for sock in srv_li {
        srv_h_li.push(L::spawn_out(async move {
          let mut sock = sock;
          let mut buf = vec![0_u8; MSG];
          for _ in 0..iter {
            (_, buf) = L::read_exact(&mut sock, buf).await;
            (_, buf) = L::write_all(&mut sock, buf).await;
          }
          sock
        }));
      }
      let mut sock_h_li = Vec::with_capacity(MULTI_CONN);
      for sock in sock_li {
        sock_h_li.push(L::spawn_out(async move {
          let mut sock = sock;
          let mut buf = vec![0x31_u8; MSG];
          for _ in 0..iter {
            (_, buf) = L::write_all(&mut sock, buf).await;
            (_, buf) = L::read_exact(&mut sock, buf).await;
          }
          black_box(&buf);
          sock
        }));
      }
      let mut srv_li = Vec::with_capacity(MULTI_CONN);
      for handle in srv_h_li {
        srv_li.push(handle.await);
      }
      let mut sock_li = Vec::with_capacity(MULTI_CONN);
      for handle in sock_h_li {
        sock_li.push(handle.await);
      }
      (sock_li, srv_li)
    });
    self.sock_li = sock_li;
    self.srv_li = srv_li;
    iter * MULTI_CONN as u64
  }
}

/// L4 stream proxy moving 4 KiB frames between client and backend.
pub(crate) struct TcpProxy4k<L: NetRt> {
  /// Runtime that drives all three ends.
  rt: L::Rt,
  /// Client connection reused across batches.
  sock: Option<L::TcpStream>,
  /// Proxy side of the client connection.
  proxy_sock: Option<L::TcpStream>,
  /// Proxy side of the upstream connection.
  proxy_up: Option<L::TcpStream>,
  /// Backend side of the upstream connection.
  backend_sock: Option<L::TcpStream>,
}

impl<L: NetRt> NetScene<L> for TcpProxy4k<L> {
  fn new() -> Self {
    Self {
      rt: L::rt(),
      sock: None,
      proxy_sock: None,
      proxy_up: None,
      backend_sock: None,
    }
  }

  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let (sock, proxy_sock, proxy_up, backend_sock) = L::block(&mut self.rt, async {
      // The two connects complete on the listen backlog, so the whole
      // three-end handshake can run in one sequential body.
      let backend_listener = L::bind_tcp().await;
      let backend_addr = L::tcp_addr(&backend_listener);
      let proxy_listener = L::bind_tcp().await;
      let proxy_addr = L::tcp_addr(&proxy_listener);
      let sock = L::connect_tcp(proxy_addr).await;
      L::nodelay(&sock, true);
      let proxy_sock = L::accept_tcp(&proxy_listener).await;
      L::nodelay(&proxy_sock, true);
      let proxy_up = L::connect_tcp(backend_addr).await;
      L::nodelay(&proxy_up, true);
      let backend_sock = L::accept_tcp(&backend_listener).await;
      L::nodelay(&backend_sock, true);
      (sock, proxy_sock, proxy_up, backend_sock)
    });
    self.sock = Some(sock);
    self.proxy_sock = Some(proxy_sock);
    self.proxy_up = Some(proxy_up);
    self.backend_sock = Some(backend_sock);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let sock = self.sock.take().expect("proxy client");
    let proxy_sock = self.proxy_sock.take().expect("proxy client side");
    let proxy_up = self.proxy_up.take().expect("proxy upstream");
    let backend_sock = self.backend_sock.take().expect("backend side");
    let (sock, proxy_sock, proxy_up, backend_sock) = L::block(&mut self.rt, async move {
      let backend = L::spawn_out(async move {
        let mut sock = backend_sock;
        let mut buf = vec![0_u8; PROXY_CHUNK];
        for _ in 0..iter {
          (_, buf) = L::read_exact(&mut sock, buf).await;
          (_, buf) = L::write_all(&mut sock, buf).await;
        }
        sock
      });
      let proxy = L::spawn_out(async move {
        let mut client = proxy_sock;
        let mut upstream = proxy_up;
        let mut buf = vec![0_u8; PROXY_CHUNK];
        for _ in 0..iter {
          (_, buf) = L::read_exact(&mut client, buf).await;
          (_, buf) = L::write_all(&mut upstream, buf).await;
          (_, buf) = L::read_exact(&mut upstream, buf).await;
          (_, buf) = L::write_all(&mut client, buf).await;
        }
        (client, upstream)
      });
      let mut sock = sock;
      let mut buf = vec![0x41_u8; PROXY_CHUNK];
      let mut back = vec![0_u8; PROXY_CHUNK];
      for _ in 0..iter {
        (_, buf) = L::write_all(&mut sock, buf).await;
        (_, back) = L::read_exact(&mut sock, back).await;
        assert_eq!(back[0], 0x41, "{} proxy payload", L::NAME);
      }
      let (proxy_sock, proxy_up) = proxy.await;
      let backend_sock = backend.await;
      (sock, proxy_sock, proxy_up, backend_sock)
    });
    self.sock = Some(sock);
    self.proxy_sock = Some(proxy_sock);
    self.proxy_up = Some(proxy_up);
    self.backend_sock = Some(backend_sock);
    iter
  }
}

/// Sixty-four-datagram UDP batches echoed back to the sender.
pub(crate) struct UdpBatch64<L: NetRt> {
  /// Runtime that drives both ends.
  rt: L::Rt,
  /// Client socket reused across batches.
  probe: Option<L::Udp>,
  /// Echo socket reused across batches.
  echo: Option<L::Udp>,
  /// Address the probe sends to.
  echo_addr: Option<SocketAddr>,
}

impl<L: NetRt> NetScene<L> for UdpBatch64<L> {
  fn new() -> Self {
    Self {
      rt: L::rt(),
      probe: None,
      echo: None,
      echo_addr: None,
    }
  }

  fn prep(&mut self) {
    if self.probe.is_some() {
      return;
    }
    let (probe, echo, echo_addr) = L::block(&mut self.rt, async {
      let probe = L::bind_udp().await;
      let echo = L::bind_udp().await;
      let echo_addr = L::udp_addr(&echo);
      (probe, echo, echo_addr)
    });
    self.probe = Some(probe);
    self.echo = Some(echo);
    self.echo_addr = Some(echo_addr);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let probe = self.probe.take().expect("udp batch probe");
    let echo = self.echo.take().expect("udp batch echo");
    let echo_addr = self.echo_addr.expect("udp batch echo addr");
    let (probe, echo) = L::block(&mut self.rt, async move {
      let srv = L::spawn_out(async move {
        let mut buf = vec![0_u8; MSG];
        for _ in 0..iter {
          for _ in 0..BATCH_PKT {
            let (got, from, back) = L::udp_recv(&echo, buf).await;
            (_, buf) = L::udp_send(&echo, back, got, from).await;
          }
        }
        echo
      });
      let mut buf = vec![0x55_u8; MSG];
      let mut back = vec![0_u8; MSG];
      for _ in 0..iter {
        for _ in 0..BATCH_PKT {
          (_, buf) = L::udp_send(&probe, buf, MSG, echo_addr).await;
        }
        let mut got = 0_usize;
        while got < BATCH_PKT {
          let (cnt, _, rest) = L::udp_recv(&probe, back).await;
          assert_eq!(cnt, MSG, "{} udp batch payload", L::NAME);
          back = rest;
          got += 1;
        }
      }
      black_box(&back);
      black_box(&buf);
      let echo = srv.await;
      (probe, echo)
    });
    self.probe = Some(probe);
    self.echo = Some(echo);
    iter * BATCH_PKT as u64
  }
}

/// Emits the case types of one runtime adapter.
///
/// Each scene body is instantiated only through this macro, so a runtime that
/// does not register a scene never pays for its monomorphization, while the
/// body still exists once in this module.
///
/// The expansion names `SyncCase`, `NetRt`, and the `scene` module at the call
/// site. A per-scene attribute such as `#[cfg(unix)]` propagates to the case
/// struct, its constructor, and its `SyncCase` impl alike.
macro_rules! net_case {
  ($rt:ty, $($(#[$meta:meta])* $scene:ident => $case:ident),* $(,)?) => {
    $(
      $(#[$meta])*
      struct $case(<$rt as NetRt>::Rt);

      $(#[$meta])*
      impl $case {
        /// Builds the case with one runtime handle.
        fn new() -> Self {
          Self(<$rt as NetRt>::rt())
        }
      }

      $(#[$meta])*
      impl SyncCase for $case {
        const NAME: &'static str = <$rt as NetRt>::NAME;

        fn run(&mut self, iter: u64) -> u64 {
          <$rt as NetRt>::drive(&mut self.0, scene::$scene::<$rt>(iter))
        }
      }
    )*
  };
}

pub(crate) use net_case;

/// Emits the case types of a steady-state scene of one runtime adapter.
///
/// The scene owns its runtime and open endpoints, so the case is a plain
/// wrapper: construction only builds the runtime, the first `prep` performs the
/// handshake once and `run` only drives the timed transfers. A per-scene
/// attribute such as `#[cfg(unix)]` propagates to the case struct, its
/// constructor, and its `SyncCase` impl.
macro_rules! net_scene {
  ($rt:ty, $($(#[$meta:meta])* $scene:ident => $case:ident),* $(,)?) => {
    $(
      $(#[$meta])*
      struct $case(scene::$scene<$rt>);

      $(#[$meta])*
      impl $case {
        /// Builds the scene without opening any endpoint.
        fn new() -> Self {
          Self(<scene::$scene<$rt> as scene::NetScene<$rt>>::new())
        }
      }

      $(#[$meta])*
      impl SyncCase for $case {
        const NAME: &'static str = <$rt as NetRt>::NAME;

        fn prep(&mut self) {
          <scene::$scene<$rt> as scene::NetScene<$rt>>::prep(&mut self.0)
        }

        fn run(&mut self, iter: u64) -> u64 {
          <scene::$scene<$rt> as scene::NetScene<$rt>>::run(&mut self.0, iter)
        }
      }
    )*
  };
}

pub(crate) use net_scene;
