//! TLS scenes pitting `hio_tls` over `hio_tcp` against `tokio-rustls` over
//! `tokio::net::TcpStream`.
//!
//! Every scene terminates a real TLS 1.3 handshake at a loopback server that
//! runs on its own thread and its own runtime, so the client and the server
//! make progress on separate cores. Handshake scenes measure the full
//! handshake and its resumption twin; the echo and pipe scenes keep their
//! connection across timed batches, so their rows report warm transfer cost
//! rather than a handshake mixed into every sample. `TCP_NODELAY` is on for
//! every socket of both stacks.
//!
//! The `hio` rows run the userspace `rustls` machine of `hio_tls`; the Linux
//! `ktls` feature is deliberately off here, so no row mixes kernel offload with
//! a userspace peer. Enable it and add a separate row to compare kTLS.

use std::{
  hint::black_box,
  mem::take,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  sync::{Arc, OnceLock, mpsc as std_mpsc},
  thread::{self, JoinHandle},
  time::Duration,
};

use hio::{PlatDriver, Runtime};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_net::NetCore;
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsAcceptor, TlsConnector, TlsStream};
use hio_trait::AsyncWriteRent;
use rustls::{ClientConfig, ServerConfig, pki_types::ServerName};
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener as TokioListener, TcpStream as TokioStream},
  runtime::Builder,
  sync::mpsc::{UnboundedSender, unbounded_channel},
};
use tokio_rustls::{
  TlsAcceptor as TokioAcceptor, TlsConnector as TokioConnector,
  client::TlsStream as TokioClientTls, server::TlsStream as TokioServerTls,
};

use super::cert::{self, CertOpt};
use crate::{
  ProfileMeta, Registry, RowMeta,
  base::{SyncCase, Work},
  case::server::join_timeout,
  lib_meta::{META_TOKIO_TLS, hio_tls_meta},
  rt::{hio_rt::HioRt, tokio_solo::TokioSolo},
};

/// Loopback address every TLS listener binds to.
const HOST: &str = "127.0.0.1";
/// Server name the self-signed certificate carries.
const SERVER_NAME: &str = "localhost";
/// Bytes of one echo round trip.
const ECHO_B: usize = 4096;
/// Byte every echo payload carries.
const ECHO_FILL: u8 = 0x5a;
/// Chunk size of the bulk TLS stream.
const PIPE_CHUNK: usize = 64 * 1024;
/// Total bytes one bulk TLS stream moves.
const PIPE_TOTAL: u64 = 16 * 1024 * 1024;
/// Byte every bulk TLS chunk carries.
const PIPE_FILL: u8 = 0x6c;
/// Upper bound of one server batch, so a broken peer cannot park the run.
const BATCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Scene id of the full-handshake rows.
const SCENE_HANDSHAKE: &str = "tls/handshake_full";
/// Scene id of the session-resumption rows.
const SCENE_RESUME: &str = "tls/handshake_resume";

/// Application payload of one TLS scene.
#[derive(Clone, Copy)]
enum Scene {
  /// Complete one full handshake per iteration and close.
  Handshake,
  /// Complete one handshake per iteration, resuming the previous session.
  Resume,
  /// Echo one `ECHO_B` payload per iteration on one warm connection.
  Echo,
  /// Move `PIPE_TOTAL` bytes one way on one warm connection.
  Pipe,
}

impl Scene {
  /// Connections one batch serves.
  const fn batch(self, iter: u64) -> u64 {
    match self {
      Self::Pipe => 1,
      Self::Handshake | Self::Resume | Self::Echo => iter,
    }
  }
}

/// Client and server configuration of the shared self-signed pair.
struct Pair {
  /// Configuration shared by both clients.
  client: Arc<ClientConfig>,
  /// Configuration every server thread terminates with.
  server: Arc<ServerConfig>,
}

/// The single full-handshake certificate pair every TLS case trusts.
fn pair() -> &'static Pair {
  static PAIR: OnceLock<Pair> = OnceLock::new();
  PAIR.get_or_init(|| build_pair(false))
}

/// The resumption pair, whose server issues session tickets.
fn pair_resume() -> &'static Pair {
  static PAIR: OnceLock<Pair> = OnceLock::new();
  PAIR.get_or_init(|| build_pair(true))
}

/// Builds one certificate pair, optionally with session tickets enabled.
fn build_pair(resume: bool) -> Pair {
  let pair = cert::build(CertOpt {
    alpn: None,
    tls13_only: true,
    resume,
  });
  Pair {
    client: Arc::new(pair.client),
    server: pair.server,
  }
}

/// The pair a scene must use.
fn pair_of(scene: Scene) -> &'static Pair {
  if matches!(scene, Scene::Resume) {
    pair_resume()
  } else {
    pair()
  }
}

/// Commands a server thread executes one batch at a time.
struct Batch {
  /// Port the server listener bound.
  port: u16,
  /// Sends the iteration count of the next batch; dropping it stops the thread.
  req_tx: Option<UnboundedSender<u64>>,
  /// Receives one notification per finished batch.
  done_rx: std_mpsc::Receiver<()>,
  /// Server thread, shut down and joined when the case drops.
  join: Option<JoinHandle<()>>,
}

impl Batch {
  /// Address clients connect to.
  fn addr(&self) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, self.port))
  }

  /// Asks the server to serve one batch.
  fn dispatch(&self, iter: u64) {
    self
      .req_tx
      .as_ref()
      .expect("tls server alive")
      .send(iter)
      .expect("tls server alive");
  }

  /// Waits for the batch the server just served.
  fn wait(&self) {
    self
      .done_rx
      .recv_timeout(BATCH_TIMEOUT)
      .expect("tls server batch");
  }
}

impl Drop for Batch {
  fn drop(&mut self) {
    // Dropping the sender ends the server loop between batches, so the warm
    // connection shuts down and the listener closes on the server thread. The
    // bounded join keeps that thread from closing its sockets while the next
    // row is already timing.
    drop(self.req_tx.take());
    if let Some(join) = self.join.take() {
      join_timeout(join);
    }
  }
}

/// Server-side state kept across warm batches.
struct HioState {
  /// Warm connection of an echo or pipe scene.
  tls: Option<TlsStream<TcpStream<PlatDriver>>>,
  /// Buffer allocated once per server thread.
  buf: Vec<u8>,
}

/// Server-side state kept across warm batches.
struct TokioState {
  /// Warm connection of an echo or pipe scene.
  tls: Option<TokioServerTls<TokioStream>>,
  /// Buffer allocated once per server thread.
  buf: Vec<u8>,
}

/// Starts the `hio_tls` server thread on its own runtime.
fn start_hio(scene: Scene, cfg: Arc<ServerConfig>) -> Batch {
  let (req_tx, mut req_rx) = unbounded_channel::<u64>();
  let (done_tx, done_rx) = std_mpsc::channel::<()>();
  let (port_tx, port_rx) = std_mpsc::sync_channel::<u16>(1);
  let join = thread::spawn(move || {
    let rt = Runtime::new().expect("hio tls server runtime");
    let driver = Rc::clone(rt.driver());
    rt.block_on(async move {
      let core = NetCore::new(driver);
      let listener = TcpListener::bind(core.clone(), (HOST, 0)).expect("bind hio tls server");
      let _ = port_tx.send(listener.local_addr().expect("hio tls server addr").port());
      let acceptor = TlsAcceptor::new(cfg, core.shared_pool());
      let mut state = HioState {
        tls: None,
        buf: vec![
          0_u8;
          if matches!(scene, Scene::Pipe) {
            PIPE_CHUNK
          } else {
            ECHO_B
          }
        ],
      };
      while let Some(iter) = req_rx.recv().await {
        serve_hio(&listener, &acceptor, scene, iter, &mut state).await;
        let _ = done_tx.send(());
      }
      if let Some(mut tls) = state.tls.take() {
        let _ = AsyncWriteRent::shutdown(&mut tls).await;
      }
      let _ = listener.close().await;
    });
  });
  Batch {
    port: port_rx.recv().expect("hio tls server port"),
    req_tx: Some(req_tx),
    done_rx,
    join: Some(join),
  }
}

/// Serves one batch of `scene` on the `hio_tls` acceptor.
async fn serve_hio(
  listener: &TcpListener<PlatDriver>,
  acceptor: &TlsAcceptor,
  scene: Scene,
  iter: u64,
  state: &mut HioState,
) {
  match scene {
    Scene::Handshake | Scene::Resume => {
      for _ in 0..iter {
        let (stream, _) = listener.accept().await.expect("hio tls accept");
        stream.set_nodelay(true).expect("hio tls nodelay");
        let tls = acceptor.accept(stream).await.expect("hio tls handshake");
        // Dropping the stream closes the transport, exactly as the client
        // closes after its own handshake completes.
        drop(tls);
      }
    }
    Scene::Echo => {
      if state.tls.is_none() {
        let (stream, _) = listener.accept().await.expect("hio tls accept");
        stream.set_nodelay(true).expect("hio tls nodelay");
        state.tls = Some(acceptor.accept(stream).await.expect("hio tls handshake"));
      }
      let mut tls = state.tls.take().expect("warm hio tls connection");
      let buf = take(&mut state.buf);
      let (tls, buf) = {
        let mut buf = buf;
        for _ in 0..iter {
          let (res, back) = tls.read_exact(buf).await;
          res.expect("hio tls server read");
          let (res, back) = tls.write_all(back).await;
          res.expect("hio tls server write");
          buf = back;
        }
        (tls, buf)
      };
      state.buf = buf;
      state.tls = Some(tls);
    }
    Scene::Pipe => {
      if state.tls.is_none() {
        let (stream, _) = listener.accept().await.expect("hio tls accept");
        stream.set_nodelay(true).expect("hio tls nodelay");
        state.tls = Some(acceptor.accept(stream).await.expect("hio tls handshake"));
      }
      let mut tls = state.tls.take().expect("warm hio tls connection");
      let mut buf = take(&mut state.buf);
      let mut left = PIPE_TOTAL;
      let mut sum = 0_u64;
      while left > 0 {
        let (res, back) = tls.read_exact(buf).await;
        res.expect("hio tls server pipe read");
        sum += back.iter().map(|&b| u64::from(b)).sum::<u64>();
        buf = back;
        left -= PIPE_CHUNK as u64;
      }
      assert_eq!(
        sum,
        PIPE_TOTAL * u64::from(PIPE_FILL),
        "hio tls pipe payload"
      );
      black_box(sum);
      state.buf = buf;
      state.tls = Some(tls);
    }
  }
}

/// `hio_tls` client of one TLS scene.
struct HioTls {
  /// Client runtime of the scene.
  rt: HioRt,
  /// Connector built once over the shared client configuration.
  connector: TlsConnector,
  /// Scene this case measures.
  scene: Scene,
  /// Long-lived server thread, started on the first run.
  srv: Option<Batch>,
  /// Warm connection of an echo or pipe scene.
  conn: Option<TlsStream<TcpStream<PlatDriver>>>,
}

impl HioTls {
  /// Creates one client and leaves the server thread for the first run.
  fn new(scene: Scene) -> Self {
    let rt = HioRt::new();
    let core = NetCore::new(Rc::clone(rt.driver()));
    Self {
      rt,
      connector: TlsConnector::new(Arc::clone(&pair_of(scene).client), core.shared_pool()),
      scene,
      srv: None,
      conn: None,
    }
  }
}

impl SyncCase for HioTls {
  const NAME: &'static str = "hio";

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn run(&mut self, iter: u64) -> u64 {
    if self.srv.is_none() {
      self.srv = Some(start_hio(
        self.scene,
        Arc::clone(&pair_of(self.scene).server),
      ));
    }
    let srv = self.srv.as_ref().expect("tls server");
    let addr = srv.addr();
    let connector = &self.connector;
    let rt = &self.rt;
    srv.dispatch(self.scene.batch(iter));
    let mut conn = self.conn.take();
    let work = match self.scene {
      Scene::Handshake | Scene::Resume => rt.drive(async move {
        let core = NetCore::new(Rc::clone(rt.driver()));
        for _ in 0..iter {
          let stream = TcpStream::connect(core.clone(), addr)
            .await
            .expect("hio tls connect");
          stream.set_nodelay(true).expect("hio tls nodelay");
          let tls = connector
            .connect(SERVER_NAME, stream)
            .await
            .expect("hio tls client handshake");
          drop(tls);
        }
        iter
      }),
      Scene::Echo => {
        let (conn, work) = rt.drive(async move {
          let core = NetCore::new(Rc::clone(rt.driver()));
          let mut tls = match conn.take() {
            Some(tls) => tls,
            None => {
              let stream = TcpStream::connect(core, addr)
                .await
                .expect("hio tls connect");
              stream.set_nodelay(true).expect("hio tls nodelay");
              connector
                .connect(SERVER_NAME, stream)
                .await
                .expect("hio tls client handshake")
            }
          };
          let mut buf = vec![ECHO_FILL; ECHO_B];
          for _ in 0..iter {
            let (res, back) = tls.write_all(buf).await;
            res.expect("hio tls echo write");
            let (res, back) = tls.read_exact(back).await;
            res.expect("hio tls echo read");
            buf = back;
            assert_eq!(buf[0], ECHO_FILL, "hio tls echo head");
            assert_eq!(buf[ECHO_B - 1], ECHO_FILL, "hio tls echo tail");
          }
          black_box(&buf);
          (tls, iter)
        });
        self.conn = Some(conn);
        work
      }
      Scene::Pipe => {
        let (conn, work) = rt.drive(async move {
          let core = NetCore::new(Rc::clone(rt.driver()));
          let mut tls = match conn.take() {
            Some(tls) => tls,
            None => {
              let stream = TcpStream::connect(core, addr)
                .await
                .expect("hio tls connect");
              stream.set_nodelay(true).expect("hio tls nodelay");
              connector
                .connect(SERVER_NAME, stream)
                .await
                .expect("hio tls client handshake")
            }
          };
          let mut buf = vec![PIPE_FILL; PIPE_CHUNK];
          let mut moved = 0_u64;
          while moved < PIPE_TOTAL {
            let (res, back) = tls.write_all(buf).await;
            res.expect("hio tls pipe write");
            buf = back;
            moved += PIPE_CHUNK as u64;
          }
          AsyncWriteRent::flush(&mut tls)
            .await
            .expect("hio tls pipe flush");
          black_box(&buf);
          (tls, PIPE_TOTAL)
        });
        self.conn = Some(conn);
        work
      }
    };
    srv.wait();
    work
  }
}

/// Starts the `tokio-rustls` server thread on its own runtime.
fn start_tokio(scene: Scene, cfg: Arc<ServerConfig>) -> Batch {
  let (req_tx, mut req_rx) = unbounded_channel::<u64>();
  let (done_tx, done_rx) = std_mpsc::channel::<()>();
  let (port_tx, port_rx) = std_mpsc::sync_channel::<u16>(1);
  let join = thread::spawn(move || {
    let rt = Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("tokio tls server runtime");
    rt.block_on(async move {
      let listener = TokioListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind tokio tls server");
      let _ = port_tx.send(listener.local_addr().expect("tokio tls server addr").port());
      let acceptor = TokioAcceptor::from(cfg);
      let mut state = TokioState {
        tls: None,
        buf: vec![
          0_u8;
          if matches!(scene, Scene::Pipe) {
            PIPE_CHUNK
          } else {
            ECHO_B
          }
        ],
      };
      while let Some(iter) = req_rx.recv().await {
        serve_tokio(&listener, &acceptor, scene, iter, &mut state).await;
        let _ = done_tx.send(());
      }
      if let Some(mut tls) = state.tls.take() {
        let _ = tls.shutdown().await;
      }
    });
  });
  Batch {
    port: port_rx.recv().expect("tokio tls server port"),
    req_tx: Some(req_tx),
    done_rx,
    join: Some(join),
  }
}

/// Serves one batch of `scene` on the `tokio-rustls` acceptor.
async fn serve_tokio(
  listener: &TokioListener,
  acceptor: &TokioAcceptor,
  scene: Scene,
  iter: u64,
  state: &mut TokioState,
) {
  match scene {
    Scene::Handshake | Scene::Resume => {
      for _ in 0..iter {
        let (stream, _) = listener.accept().await.expect("tokio tls accept");
        stream.set_nodelay(true).expect("tokio tls nodelay");
        let tls = acceptor.accept(stream).await.expect("tokio tls handshake");
        drop(tls);
      }
    }
    Scene::Echo => {
      if state.tls.is_none() {
        let (stream, _) = listener.accept().await.expect("tokio tls accept");
        stream.set_nodelay(true).expect("tokio tls nodelay");
        state.tls = Some(acceptor.accept(stream).await.expect("tokio tls handshake"));
      }
      let mut tls = state.tls.take().expect("warm tokio tls connection");
      let buf = take(&mut state.buf);
      let (tls, buf) = {
        let mut buf = buf;
        for _ in 0..iter {
          tls
            .read_exact(&mut buf)
            .await
            .expect("tokio tls server read");
          tls.write_all(&buf).await.expect("tokio tls server write");
          tls.flush().await.expect("tokio tls server flush");
        }
        (tls, buf)
      };
      state.buf = buf;
      state.tls = Some(tls);
    }
    Scene::Pipe => {
      if state.tls.is_none() {
        let (stream, _) = listener.accept().await.expect("tokio tls accept");
        stream.set_nodelay(true).expect("tokio tls nodelay");
        state.tls = Some(acceptor.accept(stream).await.expect("tokio tls handshake"));
      }
      let mut tls = state.tls.take().expect("warm tokio tls connection");
      let mut buf = take(&mut state.buf);
      let mut left = PIPE_TOTAL;
      let mut sum = 0_u64;
      while left > 0 {
        tls
          .read_exact(&mut buf)
          .await
          .expect("tokio tls server pipe read");
        sum += buf.iter().map(|&b| u64::from(b)).sum::<u64>();
        left -= PIPE_CHUNK as u64;
      }
      assert_eq!(
        sum,
        PIPE_TOTAL * u64::from(PIPE_FILL),
        "tokio tls pipe payload"
      );
      black_box(sum);
      state.buf = buf;
      state.tls = Some(tls);
    }
  }
}

/// `tokio-rustls` client of one TLS scene.
struct TokioTls {
  /// Client runtime of the scene.
  rt: TokioSolo,
  /// Connector built once over the shared client configuration.
  connector: TokioConnector,
  /// Scene this case measures.
  scene: Scene,
  /// Long-lived server thread, started on the first run.
  srv: Option<Batch>,
  /// Warm connection of an echo or pipe scene.
  conn: Option<TokioClientTls<TokioStream>>,
}

impl TokioTls {
  /// Creates one client and leaves the server thread for the first run.
  fn new(scene: Scene) -> Self {
    Self {
      rt: TokioSolo::new(),
      connector: TokioConnector::from(Arc::clone(&pair_of(scene).client)),
      scene,
      srv: None,
      conn: None,
    }
  }
}

impl SyncCase for TokioTls {
  const NAME: &'static str = "tokio-rustls";

  fn run(&mut self, iter: u64) -> u64 {
    if self.srv.is_none() {
      self.srv = Some(start_tokio(
        self.scene,
        Arc::clone(&pair_of(self.scene).server),
      ));
    }
    let srv = self.srv.as_ref().expect("tls server");
    let addr = srv.addr();
    let connector = self.connector.clone();
    let rt = &self.rt;
    srv.dispatch(self.scene.batch(iter));
    let mut conn = self.conn.take();
    let name = ServerName::try_from(SERVER_NAME).expect("tls server name");
    let work = match self.scene {
      Scene::Handshake | Scene::Resume => rt.drive(async move {
        for _ in 0..iter {
          let stream = TokioStream::connect(addr).await.expect("tokio tls connect");
          stream.set_nodelay(true).expect("tokio tls nodelay");
          let tls = connector
            .connect(name.clone(), stream)
            .await
            .expect("tokio tls client handshake");
          drop(tls);
        }
        iter
      }),
      Scene::Echo => {
        let (conn, work) = rt.drive(async move {
          let mut tls = match conn.take() {
            Some(tls) => tls,
            None => {
              let stream = TokioStream::connect(addr).await.expect("tokio tls connect");
              stream.set_nodelay(true).expect("tokio tls nodelay");
              connector
                .connect(name.clone(), stream)
                .await
                .expect("tokio tls client handshake")
            }
          };
          let mut buf = vec![ECHO_FILL; ECHO_B];
          for _ in 0..iter {
            tls.write_all(&buf).await.expect("tokio tls echo write");
            tls.flush().await.expect("tokio tls echo flush");
            tls.read_exact(&mut buf).await.expect("tokio tls echo read");
            assert_eq!(buf[0], ECHO_FILL, "tokio tls echo head");
            assert_eq!(buf[ECHO_B - 1], ECHO_FILL, "tokio tls echo tail");
          }
          black_box(&buf);
          (tls, iter)
        });
        self.conn = Some(conn);
        work
      }
      Scene::Pipe => {
        let (conn, work) = rt.drive(async move {
          let mut tls = match conn.take() {
            Some(tls) => tls,
            None => {
              let stream = TokioStream::connect(addr).await.expect("tokio tls connect");
              stream.set_nodelay(true).expect("tokio tls nodelay");
              connector
                .connect(name.clone(), stream)
                .await
                .expect("tokio tls client handshake")
            }
          };
          let buf = vec![PIPE_FILL; PIPE_CHUNK];
          let mut moved = 0_u64;
          while moved < PIPE_TOTAL {
            tls.write_all(&buf).await.expect("tokio tls pipe write");
            moved += PIPE_CHUNK as u64;
          }
          tls.flush().await.expect("tokio tls pipe flush");
          black_box(&buf);
          (tls, PIPE_TOTAL)
        });
        self.conn = Some(conn);
        work
      }
    };
    srv.wait();
    work
  }
}

/// Registers every TLS scene of both stacks.
pub fn reg(reg: &mut Registry) {
  // The `hio` rows select `io_uring` or `epoll` inside the runtime, so they
  // stay available on any Linux kernel; the `tokio-rustls` baseline never needs
  // the ring either.
  reg.set_available(true);
  reg.set_meta(hio_tls_meta());
  reg.sync(SCENE_HANDSHAKE, Work::Op, Vec::new(), || {
    HioTls::new(Scene::Handshake)
  });
  reg.set_meta(META_TOKIO_TLS);
  reg.sync(SCENE_HANDSHAKE, Work::Op, Vec::new(), || {
    TokioTls::new(Scene::Handshake)
  });
  reg.set_meta(hio_tls_meta());
  reg.sync(SCENE_RESUME, Work::Op, Vec::new(), || {
    HioTls::new(Scene::Resume)
  });
  reg.set_meta(META_TOKIO_TLS);
  reg.sync(SCENE_RESUME, Work::Op, Vec::new(), || {
    TokioTls::new(Scene::Resume)
  });
  reg.set_meta(hio_tls_meta());
  reg.sync(
    "tls/echo_4k",
    Work::Op,
    vec![("msg_b", ECHO_B as u64)],
    || HioTls::new(Scene::Echo),
  );
  reg.set_meta(META_TOKIO_TLS);
  reg.sync(
    "tls/echo_4k",
    Work::Op,
    vec![("msg_b", ECHO_B as u64)],
    || TokioTls::new(Scene::Echo),
  );
  reg.set_meta(hio_tls_meta());
  reg.sync_once(
    "tls/pipe_64k",
    Work::Byte,
    vec![("chunk_b", PIPE_CHUNK as u64), ("total_b", PIPE_TOTAL)],
    || HioTls::new(Scene::Pipe),
  );
  reg.set_meta(META_TOKIO_TLS);
  reg.sync_once(
    "tls/pipe_64k",
    Work::Byte,
    vec![("chunk_b", PIPE_CHUNK as u64), ("total_b", PIPE_TOTAL)],
    || TokioTls::new(Scene::Pipe),
  );
  reg.set_meta(RowMeta::default());
}
