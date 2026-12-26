//! Conformance tests for IF45 (public SPI over UDS & userspace TLS), IF48 (single bounded cancel queue), and IF72 (protocol-agnostic idle slot queries).

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs::remove_file,
  future::Future,
  io,
  net::{Ipv4Addr, SocketAddr},
  pin::pin,
  process::id as process_id,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_net::{
  CANCEL_INBOX_CAP, CancelHub, CancelReq, CoreHook, CoreServer, IdleConnPool,
  IdleParkReq as PoolIdleParkReq, NetListener, NetTcpStream, NetUdsStream, Shutdown,
  TlsAcceptorSlot,
};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSessionSpi, IdleSlotMeta, IdleTls,
  InlineOutcome, NetErr, NetResult, ProtocolServerSpi, RawConn, RunOutcome, SpiResumedConn,
  SpiRunOutcome,
};
use anydb_spi_type::DeadlineMs;
use hio::{
  PlatDriver, current_net_core,
  net::NetCore,
  spawn_local,
  tcp::TcpStream,
  tls::{TlsAcceptor, TlsConnector, TlsState, TlsStream},
  uds::UnixStream,
};
use hio_buf::WriteRentExt;
use hio_cert::client::client_config_builder;
use hio_conn::{CoreCfg, ListenerCfg, TlsSource};
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, AbortToken, Notify};
use hio_trait::{AsyncReadRent, AsyncWriteRent, DriverCfg};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{RootCertStore, pki_types::CertificateDer};

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

struct GateState {
  active: Cell<usize>,
  draining: Cell<bool>,
}

impl GateState {
  fn active_cnt(&self) -> usize {
    self.active.get()
  }
}

struct GateHook {
  gate: Rc<GateState>,
  stop: Shutdown,
}

impl GateHook {
  fn with_shutdown(stop: Shutdown) -> Self {
    Self {
      gate: Rc::new(GateState {
        active: Cell::new(0),
        draining: Cell::new(false),
      }),
      stop,
    }
  }

  fn gate(&self) -> &Rc<GateState> {
    &self.gate
  }
}

impl<H: ProtocolServerSpi> CoreHook<H> for GateHook {
  fn conn_accept(&self, _id: u64) -> anydb_net::Result<()> {
    if self.gate.draining.get() {
      return Err(anydb_net::Error::Io(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "core gate draining",
      )));
    }
    self.gate.active.set(self.gate.active.get() + 1);
    Ok(())
  }

  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}

  async fn conn_closed(&self, _id: u64) {
    let cur = self.gate.active.get();
    assert!(cur > 0, "conn_closed without active connection");
    self.gate.active.set(cur - 1);
  }

  fn shutdown_started(&self) {
    self.gate.draining.set(true);
    self.stop.trigger();
  }
}

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct NonPgIdle {
  pid: u32,
  secret: [u8; 4],
  deadline_ms: u64,
}

impl IdleSessionSpi for NonPgIdle {
  fn idle_timeout_ms(&self) -> u64 {
    self.deadline_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }

  fn idle_meta(&self) -> Option<IdleSlotMeta> {
    Some(IdleSlotMeta {
      pid: self.pid,
      deadline_ms: DeadlineMs::new(self.deadline_ms),
    })
  }

  fn verify_cancel(&self, secret: &[u8]) -> bool {
    secret == self.secret
  }
}

enum NonPgConn {
  TcpPlain(NetTcpStream),
  TcpTls(TlsStream<TcpStream>),
  Uds(NetUdsStream),
}

struct NonPgSpiServer {
  tls_acceptor: Option<Rc<TlsAcceptor>>,
  park_tcp: bool,
  resume_cnt: Rc<Cell<usize>>,
  delivered_cancels: Rc<RefCell<Vec<u32>>>,
}

impl ProtocolServerSpi for NonPgSpiServer {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = NonPgConn;
  type Session = NonPgIdle;
  type UserTls = Box<TlsState>;

  async fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    match raw {
      RawConn::Uds(stream) => Ok(HandshakeOutcome::Conn(NonPgConn::Uds(stream))),
      RawConn::Tcp(stream, _peer) => {
        if let Some(acceptor) = &self.tls_acceptor {
          let (tls, _sni) = acceptor
            .accept_with_sni(stream.into_inner())
            .await
            .map_err(|err| NetErr::Tls(err.to_string().into()))?;
          Ok(HandshakeOutcome::Conn(NonPgConn::TcpTls(tls)))
        } else {
          Ok(HandshakeOutcome::Conn(NonPgConn::TcpPlain(stream)))
        }
      }
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    match &mut conn {
      NonPgConn::Uds(stream) => {
        let (res, buf) = stream.read(vec![0_u8; 4]).await;
        let Ok(n) = res else {
          return RunOutcome::Closed;
        };
        if n > 0 {
          let _ = stream.write_all(buf[..n].to_vec()).await;
          let _ = stream.flush().await;
        }
        RunOutcome::Closed
      }
      NonPgConn::TcpPlain(stream) => {
        let (res, buf) = stream.read(vec![0_u8; 4]).await;
        let Ok(n) = res else {
          return RunOutcome::Closed;
        };
        if n == 0
          || stream.write_all(buf[..n].to_vec()).await.0.is_err()
          || stream.flush().await.is_err()
        {
          return RunOutcome::Closed;
        }
        if !self.park_tcp {
          return RunOutcome::Closed;
        }
        let NonPgConn::TcpPlain(stream) = conn else {
          return RunOutcome::Closed;
        };
        RunOutcome::Idle(Box::new(IdleParkReq {
          io: stream,
          tls: IdleTls::Plain,
          abort,
          session: NonPgIdle {
            pid: 42,
            secret: *b"abcd",
            deadline_ms: 0,
          },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        }))
      }
      NonPgConn::TcpTls(tls) => {
        let (res, buf) = tls.read(vec![0_u8; 4]).await;
        let Ok(n) = res else {
          return RunOutcome::Closed;
        };
        if n == 0 || tls.write_all(buf[..n].to_vec()).await.0.is_err() || tls.flush().await.is_err()
        {
          return RunOutcome::Closed;
        }
        if !self.park_tcp {
          return RunOutcome::Closed;
        }
        let NonPgConn::TcpTls(tls) = conn else {
          return RunOutcome::Closed;
        };
        let (io, state) = tls.into_parts();
        RunOutcome::Idle(Box::new(IdleParkReq {
          io: NetTcpStream::new(io),
          tls: IdleTls::UserTls(Box::new(state)),
          abort,
          session: NonPgIdle {
            pid: 77,
            secret: *b"tls1",
            deadline_ms: 0,
          },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        }))
      }
    }
  }

  async fn resume(&self, idle: SpiResumedConn<Self>, _abort: AbortToken) -> NetResult<Self::Conn> {
    self.resume_cnt.set(self.resume_cnt.get() + 1);
    match idle.tls {
      IdleTls::Plain => Ok(NonPgConn::TcpPlain(idle.io)),
      IdleTls::UserTls(state) => {
        let tls = TlsStream::from_parts(idle.io.into_inner(), *state);
        Ok(NonPgConn::TcpTls(tls))
      }
      IdleTls::Ktls => Err(NetErr::Tls("ktls not used in test".into())),
    }
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  fn handle_cancel(&self, id: u64, _secret: &[u8]) -> bool {
    if let Ok(pid) = u32::try_from(id) {
      self.delivered_cancels.borrow_mut().push(pid);
      true
    } else {
      false
    }
  }
}

#[hio::test]
async fn cancel_4096_routes_when_paused_stay_bounded_and_drain_once() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let (hub, mut port_li) = CancelHub::new(1).map_err(io::Error::other)?;
  let port = port_li
    .pop()
    .ok_or_else(|| io::Error::other("missing cancel port"))?;

  // Route 4096 rapid cancel requests while consumption is paused.
  let mut accepted = 0_usize;
  let mut rejected = 0_usize;
  for seq in 1_u32..=4096 {
    let pid = hub
      .pid_for(0, seq)
      .ok_or_else(|| io::Error::other("valid pid"))?;
    let req = CancelReq::new(pid, b"sec1").ok_or_else(|| io::Error::other("valid secret"))?;
    if hub.route(&req) {
      accepted += 1;
    } else {
      rejected += 1;
    }
  }
  assert_eq!(accepted, CANCEL_INBOX_CAP);
  assert_eq!(rejected, 4096 - CANCEL_INBOX_CAP);

  let delivered = Rc::new(RefCell::new(Vec::new()));
  let handler = NonPgSpiServer {
    tls_acceptor: None,
    park_tcp: false,
    resume_cnt: Rc::new(Cell::new(0)),
    delivered_cancels: Rc::clone(&delivered),
  };
  let hook = GateHook::with_shutdown(stop.clone());
  let server = CoreServer::build(listener, handler, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?
    .with_cancel(port);
  let srv_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  timeout(TEST_TIMEOUT, async {
    while delivered.borrow().len() < CANCEL_INBOX_CAP {
      sleep(Duration::from_millis(2)).await;
    }
  })
  .await
  .map_err(|_| io::Error::other("cancel consumer did not drain bounded queue"))?;

  // Allow one more yield to confirm no duplicates arrive.
  sleep(Duration::from_millis(10)).await;
  {
    let got = delivered.borrow();
    assert_eq!(got.len(), CANCEL_INBOX_CAP);
    for (idx, pid) in got.iter().enumerate() {
      let expected = hub.pid_for(0, (idx + 1) as u32).expect("pid");
      assert_eq!(*pid, expected);
    }
  }

  stop.trigger();
  timeout(TEST_TIMEOUT, srv_task)
    .await
    .map_err(|_| io::Error::other("server shutdown timed out"))?
    .map_err(io::Error::other)??;

  // Receiver is closed after exit; new routes must fail immediately.
  let probe = CancelReq::new(hub.pid_for(0, 1).expect("pid"), b"sec1").expect("req");
  assert!(!hub.route(&probe));
  Ok(())
}

#[test]
fn cancel_spawn_failure_propagates_and_closes_port() -> io::Result<()> {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::default()).map_err(io::Error::other)?;
  let core = NetCore::new(driver);
  let listener = NetListener::bind_tcp(
    core,
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let (hub, mut port_li) = CancelHub::new(1).map_err(io::Error::other)?;
  let port = port_li.pop().expect("port");
  let stop = Shutdown::new();
  let handler = NonPgSpiServer {
    tls_acceptor: None,
    park_tcp: false,
    resume_cnt: Rc::new(Cell::new(0)),
    delivered_cancels: Rc::new(RefCell::new(Vec::new())),
  };
  let hook = GateHook::with_shutdown(stop.clone());
  let server = CoreServer::build(listener, handler, hook, CoreCfg::default(), stop)
    .map_err(io::Error::other)?
    .with_cancel(port);

  // Without an active hio executor on this thread, cancel consumer spawn fails
  // and `run()` must propagate the error and drop/close the cancel port.
  let fut = pin!(server.run());
  let mut cx = Context::from_waker(Waker::noop());
  let Poll::Ready(res) = fut.poll(&mut cx) else {
    return Err(io::Error::other("expected immediate spawn failure"));
  };
  assert!(
    matches!(
      res,
      Err(anydb_net::Error::State("no hio executor on this thread"))
    ),
    "spawn failure must propagate from run(), got {res:?}"
  );

  let probe = CancelReq::new(hub.pid_for(0, 1).expect("pid"), b"sec1").expect("req");
  assert!(
    !hub.route(&probe),
    "dropped port after spawn failure must reject routes"
  );
  Ok(())
}

#[hio::test]
async fn cancel_close_and_recv_interleaving_leaves_zero_residue() -> io::Result<()> {
  for round in 0..8_u32 {
    let listener = NetListener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      ListenerCfg::default(),
    )
    .map_err(io::Error::other)?;
    let stop = Shutdown::new();
    let (hub, mut port_li) = CancelHub::new(1).map_err(io::Error::other)?;
    let port = port_li.pop().expect("port");
    let handler = NonPgSpiServer {
      tls_acceptor: None,
      park_tcp: false,
      resume_cnt: Rc::new(Cell::new(0)),
      delivered_cancels: Rc::new(RefCell::new(Vec::new())),
    };
    let hook = GateHook::with_shutdown(stop.clone());
    let server = CoreServer::build(listener, handler, hook, CoreCfg::default(), stop.clone())
      .map_err(io::Error::other)?
      .with_cancel(port);
    let srv_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

    let pid = hub.pid_for(0, round + 1).expect("pid");
    let req = CancelReq::new(pid, b"sec1").expect("req");
    let _ = hub.route(&req);
    if round % 2 == 0 {
      stop.trigger();
      let _ = hub.route(&req);
    } else {
      sleep(Duration::from_millis(1)).await;
      stop.trigger();
    }

    timeout(TEST_TIMEOUT, srv_task)
      .await
      .map_err(|_| io::Error::other("interleaved close timed out"))?
      .map_err(io::Error::other)??;
    assert!(!hub.route(&req), "closed port must reject after exit");
  }
  Ok(())
}

#[hio::test]
async fn spi_protocol_uds_and_userspace_tls_park_resume() -> io::Result<()> {
  // 1. UDS session via CoreServer + public SPI
  let temp_dir = temp_dir();
  let uds_path = temp_dir.join(format!("anydb_net_if45_{}.sock", process_id()));
  let _ = remove_file(&uds_path);

  let uds_listener = NetListener::bind_uds(current_net_core(), &uds_path, ListenerCfg::default())
    .map_err(io::Error::other)?;
  let stop_uds = Shutdown::new();
  let hook_uds = GateHook::with_shutdown(stop_uds.clone());
  let gate_uds = Rc::clone(hook_uds.gate());
  let uds_handler = NonPgSpiServer {
    tls_acceptor: None,
    park_tcp: false,
    resume_cnt: Rc::new(Cell::new(0)),
    delivered_cancels: Rc::new(RefCell::new(Vec::new())),
  };
  let uds_srv = CoreServer::build(
    uds_listener,
    uds_handler,
    hook_uds,
    CoreCfg::default(),
    stop_uds.clone(),
  )
  .map_err(io::Error::other)?;
  let uds_task = spawn_local(async move { uds_srv.run().await.map_err(io::Error::other) });

  let mut uds_client = UnixStream::connect(current_net_core(), &uds_path).await?;
  uds_client.write_all(b"udsp".to_vec()).await.0?;
  let (res, buf) = uds_client.read(vec![0_u8; 4]).await;
  assert_eq!(res?, 4);
  assert_eq!(&buf, b"udsp");
  drop(uds_client);
  while gate_uds.active_cnt() != 0 {
    sleep(Duration::from_millis(5)).await;
  }
  stop_uds.trigger();
  timeout(TEST_TIMEOUT, uds_task)
    .await
    .map_err(|_| io::Error::other("uds shutdown timeout"))?
    .map_err(io::Error::other)??;
  let _ = remove_file(&uds_path);

  // 2. Userspace TLS park/resume via SpiCoreServer + public SPI
  let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec!["localhost".into()])
    .map_err(|_| io::Error::other("cert gen"))?;
  let cert_der = cert.der().to_vec();
  let key_der = signing_key.serialize_der();
  let slot =
    TlsAcceptorSlot::new(TlsSource::der(cert_der.clone(), key_der)).map_err(io::Error::other)?;
  let acceptor = slot.get();

  let mut root = RootCertStore::empty();
  let _ = root.add(CertificateDer::from(cert_der));
  let client_cfg = client_config_builder()
    .map_err(io::Error::other)?
    .with_root_certificates(root)
    .with_no_client_auth();
  let connector = TlsConnector::new(client_cfg.into(), current_net_core().shared_pool());

  let tcp_listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = tcp_listener.tcp_addr().map_err(io::Error::other)?;
  let stop_tls = Shutdown::new();
  let hook_tls = GateHook::with_shutdown(stop_tls.clone());
  let gate_tls = Rc::clone(hook_tls.gate());
  let resume_cnt = Rc::new(Cell::new(0));
  let tls_handler = NonPgSpiServer {
    tls_acceptor: Some(acceptor),
    park_tcp: true,
    resume_cnt: Rc::clone(&resume_cnt),
    delivered_cancels: Rc::new(RefCell::new(Vec::new())),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let tls_srv = CoreServer::build(tcp_listener, tls_handler, hook_tls, cfg, stop_tls.clone())
    .map_err(io::Error::other)?;
  let stat = tls_srv.stat();
  let tls_task = spawn_local(async move { tls_srv.run().await.map_err(io::Error::other) });

  let tcp = TcpStream::connect(current_net_core(), addr).await?;
  let mut tls_client = connector
    .connect("localhost", tcp)
    .await
    .map_err(io::Error::other)?;
  tls_client.write_all(b"ping".to_vec()).await.0?;
  tls_client.flush().await?;
  let (res, buf) = tls_client.read(vec![0_u8; 4]).await;
  assert_eq!(res?, 4);
  assert_eq!(&buf, b"ping");

  timeout(TEST_TIMEOUT, async {
    while stat.idle() != 1 {
      sleep(Duration::from_millis(5)).await;
    }
  })
  .await
  .map_err(|_| io::Error::other("tls session did not park"))?;

  tls_client.write_all(b"pong".to_vec()).await.0?;
  tls_client.flush().await?;
  let (res, buf) = tls_client.read(vec![0_u8; 4]).await;
  assert_eq!(res?, 4);
  assert_eq!(&buf, b"pong");
  assert_eq!(resume_cnt.get(), 1);
  drop(tls_client);

  timeout(TEST_TIMEOUT, async {
    while gate_tls.active_cnt() != 0 {
      sleep(Duration::from_millis(5)).await;
    }
  })
  .await
  .map_err(|_| io::Error::other("tls session lease not released"))?;

  stop_tls.trigger();
  timeout(TEST_TIMEOUT, tls_task)
    .await
    .map_err(|_| io::Error::other("tls shutdown timeout"))?
    .map_err(io::Error::other)??;
  Ok(())
}

#[hio::test]
async fn non_pg_idle_slot_table_filters_without_org_or_db() -> io::Result<()> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let done = Rc::new(Notify::new());
  let client_done = Rc::clone(&done);

  let server = async move {
    let mut pool: IdleConnPool<NonPgIdle> =
      IdleConnPool::new(Duration::from_secs(60), 16).map_err(io::Error::other)?;
    let table = pool.slot_handle();
    let abort = AbortSource::new();

    let c1 = listener.accept_plain().await.map_err(io::Error::other)?;
    let t1 = c1.into_idle_transport().map_err(io::Error::other)?;
    pool
      .park(
        1,
        PoolIdleParkReq {
          io: t1.io,
          tls: t1.tls,
          abort: abort.token(),
          session: NonPgIdle {
            pid: 10,
            secret: *b"secA",
            deadline_ms: 100,
          },
          idle_timeout_ms: 60_000,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    let c2 = listener.accept_plain().await.map_err(io::Error::other)?;
    let t2 = c2.into_idle_transport().map_err(io::Error::other)?;
    pool
      .park(
        2,
        PoolIdleParkReq {
          io: t2.io,
          tls: t2.tls,
          abort: abort.token(),
          session: NonPgIdle {
            pid: 20,
            secret: *b"secB",
            deadline_ms: 200,
          },
          idle_timeout_ms: 60_000,
          deep_delay_ms: 0,
          tenant_id: None,
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    assert!(table.contains_pid(10));
    assert!(table.verify_cancel(10, b"secA"));
    assert!(!table.verify_cancel(10, b"wrong"));
    assert_eq!(table.count_where(|s| s.deadline_ms >= 200), 1);
    assert_eq!(table.abort_where(|s| s.pid == 20), 1);
    let swept = pool.sweep();
    assert!(swept.first_err.is_none());
    assert_eq!(swept.resumed_ids().collect::<Vec<_>>(), vec![2]);
    assert!(table.contains_pid(10));
    assert!(!table.contains_pid(20));

    assert!(table.abort_pid(10));
    let swept_rest = pool.sweep();
    assert!(swept_rest.first_err.is_none());
    assert_eq!(swept_rest.resumed_ids().collect::<Vec<_>>(), vec![1]);
    assert!(!table.contains_pid(10));
    assert!(pool.is_empty());
    done.notify_one();
    Ok(())
  };

  let client = async move {
    let _s1 = TcpStream::connect(current_net_core(), addr).await?;
    let _s2 = TcpStream::connect(current_net_core(), addr).await?;
    client_done.notified().await;
    Ok(())
  };

  timeout(TEST_TIMEOUT, async { hio::try_join(server, client).await })
    .await
    .map_err(|_| io::Error::other("timeout"))?
    .map(|_| ())
}
