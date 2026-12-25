//! Generic [`CoreServer`] acceptance, inline idle serving, resume and shutdown.

use std::{
  cell::Cell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_net::{
  CancelHub, CancelReq, CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, ResumedConn,
  Shutdown,
};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSessionSpi, IdleTls, InlineOutcome, NetErr,
  NetResult, ProtocolServerSpi, RawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use hio::{current_net_core, net::Shutdown as TcpShutdown, select, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

/// Hot-connection grace period used by the concurrency tests.
const HOT_GRACE: Duration = Duration::from_secs(5);
/// Budget a concurrent connection must stay well below.
const FAST_LIMIT: Duration = Duration::from_millis(500);

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Parked protocol state of the mock.
struct MockIdle {
  /// Number of requests served by the owning connection.
  served: u32,
  /// Relative idle-session timeout carried by the parked session.
  idle_timeout_ms: u64,
}

impl IdleSessionSpi for MockIdle {
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

/// Active connection of the mock.
struct MockConn {
  /// Plain transport.
  io: TcpStream,
  /// Bytes carried over from a failed inline attempt.
  prefix: Vec<u8>,
}

/// Mock protocol handler counting unpark resumes and cancel requests.
struct MockHandler {
  /// Number of [`ProtocolServerSpi::resume`] calls.
  resume_cnt: Rc<Cell<usize>>,
  /// Number of [`ProtocolServerSpi::handle_cancel`] calls.
  cancel_cnt: Rc<Cell<u32>>,
  /// Relative idle-session timeout carried into the parked session.
  idle_timeout_ms: u64,
}

impl ProtocolServerSpi for MockHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = MockConn;
  type Session = MockIdle;
  type UserTls = ();

  async fn handshake(
    &self,
    raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(MockConn {
        io: io.into_inner(),
        prefix: Vec::new(),
      })),
      RawConn::Uds(_) => Err(NetErr::Protocol("mock accepts TCP only".into())),
    }
  }

  async fn run_active(
    &self,
    mut conn: MockConn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    let mut got = conn.prefix;
    while got.len() < 4 {
      let need = 4 - got.len();
      let (res, buf) = conn.io.read(vec![0_u8; need]).await;
      let Ok(cnt) = res else {
        return RunOutcome::Closed;
      };
      if cnt == 0 {
        return RunOutcome::Closed;
      }
      got.extend_from_slice(&buf[..cnt]);
    }
    if conn.io.write_all(got[..4].to_vec()).await.0.is_err() || conn.io.flush().await.is_err() {
      return RunOutcome::Closed;
    }
    // Hold the hot grace period so a concurrent connection proves the driver
    // does not await one session at a time.
    if !idle_park_delay.is_zero() {
      let _ = select(sleep(idle_park_delay), abort.aborted()).await;
    }
    if abort.is_aborted() {
      return RunOutcome::Closed;
    }
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: NetTcpStream::new(conn.io),
      tls: IdleTls::Plain,
      abort,
      session: MockIdle {
        served: 1,
        idle_timeout_ms: self.idle_timeout_ms,
      },
      idle_timeout_ms: self.idle_timeout_ms,
      deep_delay_ms: 0,
      tenant_id: None,
      deadline_ms: None,
    }))
  }

  async fn resume(&self, idle: SpiResumedConn<Self>, _abort: AbortToken) -> NetResult<Self::Conn> {
    self.resume_cnt.set(self.resume_cnt.get() + 1);
    Ok(MockConn {
      io: idle.io.into_inner(),
      prefix: idle.rx_prefix,
    })
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Session,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    match rx_buf.first() {
      Some(&b'I') => {
        slot.served += 1;
        tx_buf.extend_from_slice(b"inline");
        InlineOutcome::Handled { consumed: 1 }
      }
      Some(&b'X') => InlineOutcome::Close,
      _ => InlineOutcome::Unpark,
    }
  }

  fn handle_cancel(&self, _pid: u64, _secret: &[u8]) -> bool {
    self.cancel_cnt.set(self.cancel_cnt.get() + 1);
    true
  }
}

/// Bound mock server with its address and resume counter.
struct MockServer {
  /// Server under test.
  server: CoreServer<MockHandler, NoopHook>,
  /// Bound TCP address.
  addr: SocketAddr,
  /// Number of unpark resumes observed by the handler.
  resume_cnt: Rc<Cell<usize>>,
  /// Number of cancel requests observed by the handler.
  cancel_cnt: Rc<Cell<u32>>,
}

/// Binds a mock server with the given hot grace period.
fn mock_server(stop: &Shutdown, idle_park_delay: Duration) -> io::Result<MockServer> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let resume_cnt = Rc::new(Cell::new(0_usize));
  let cancel_cnt = Rc::new(Cell::new(0_u32));
  let handler = MockHandler {
    resume_cnt: Rc::clone(&resume_cnt),
    cancel_cnt: Rc::clone(&cancel_cnt),
    idle_timeout_ms: 0,
  };
  let cfg = CoreCfg {
    idle_park_delay,
    idle_sweep: Duration::from_millis(20),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  Ok(MockServer {
    server,
    addr,
    resume_cnt,
    cancel_cnt,
  })
}

/// Hook that ignores every lifecycle event.
struct NoopHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoopHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
  fn shutdown_started(&self) {}
  async fn shutdown_idle(&self, _conn: ResumedConn<H::Session>) {}
  async fn idle_timeout(&self, _conn: ResumedConn<H::Session>) {}
  fn shutdown_abort(&self) {}
}

/// Hook counting idle-timeout diagnostics delivered by the driver.
struct TimeoutHook {
  /// Number of [`CoreHook::idle_timeout`] calls.
  timeout_cnt: Rc<Cell<usize>>,
}

impl CoreHook<MockHandler> for TimeoutHook {
  fn conn_started(&self, _id: u64, _conn: &mut MockConn) {}
  async fn conn_closed(&self, _id: u64) {}
  fn shutdown_started(&self) {}
  async fn shutdown_idle(&self, _conn: ResumedConn<MockIdle>) {}
  async fn idle_timeout(&self, _conn: ResumedConn<MockIdle>) {
    self.timeout_cnt.set(self.timeout_cnt.get() + 1);
  }
  fn shutdown_abort(&self) {}
}

/// Handler whose handshake stays pending until the driver aborts it.
struct SlowHandler {
  /// Number of handshakes entered.
  started: Rc<Cell<usize>>,
  /// Number of handshakes that observed the shutdown token.
  cancelled: Rc<Cell<usize>>,
}

impl ProtocolServerSpi for SlowHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = MockConn;
  type Session = MockIdle;
  type UserTls = ();

  async fn handshake(
    &self,
    _raw: RawConn<Self::TcpStream, Self::UdsStream>,
    abort: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    self.started.set(self.started.get() + 1);
    abort.aborted().await;
    self.cancelled.set(self.cancelled.get() + 1);
    Err(NetErr::Protocol("handshake cancelled".into()))
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    RunOutcome::Closed
  }

  async fn resume(&self, _idle: SpiResumedConn<Self>, _abort: AbortToken) -> NetResult<Self::Conn> {
    Err(NetErr::Protocol("not implemented".into()))
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Session,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}

/// Connects one client, sends the four-byte request and checks the echo.
async fn echo(addr: SocketAddr) -> io::Result<TcpStream> {
  let mut io = TcpStream::connect(current_net_core(), addr).await?;
  io.write_all(b"aaaa".to_vec()).await.0?;
  let (res, buf) = io.read(vec![0_u8; 4]).await;
  let cnt = res?;
  assert_eq!(&buf[..cnt], b"aaaa");
  Ok(io)
}

#[hio::test]
async fn core_server_parks_inlines_and_resumes() -> io::Result<()> {
  let stop = Shutdown::new();
  let MockServer {
    server,
    addr,
    resume_cnt,
    ..
  } = mock_server(&stop, Duration::ZERO)?;
  let stat = server.stat();
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client = async move {
    let mut io = echo(addr).await?;

    let mut try_cnt = 0;
    while stat.idle() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(stat.idle(), 1, "the connection must park");

    // A short request is served in place while the connection stays parked.
    io.write_all(b"I".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; 6]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"inline");
    sleep(Duration::from_millis(20)).await;
    assert_eq!(resume_cnt.get(), 0, "inline serving must not unpark");
    assert_eq!(stat.idle(), 1, "the inline connection stays parked");

    // A non-inline request takes the full unpark path.
    io.write_all(b"bbbb".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; 4]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"bbbb");
    let mut try_cnt = 0;
    while resume_cnt.get() != 1 && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(
      resume_cnt.get(),
      1,
      "the request must resume the connection"
    );
    client_stop.trigger();
    Ok(())
  };

  timeout(Duration::from_secs(10), async {
    hio::try_join(server_task, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn idle_deadline_closes_without_resume() -> io::Result<()> {
  let stop = Shutdown::new();
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let resume_cnt = Rc::new(Cell::new(0_usize));
  let timeout_cnt = Rc::new(Cell::new(0_usize));
  let handler = MockHandler {
    resume_cnt: Rc::clone(&resume_cnt),
    cancel_cnt: Rc::new(Cell::new(0_u32)),
    idle_timeout_ms: 50,
  };
  let hook = TimeoutHook {
    timeout_cnt: Rc::clone(&timeout_cnt),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, hook, cfg, stop.clone()).map_err(io::Error::other)?;
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });
  let client_stop = stop.clone();
  let client = async move {
    let mut io = echo(addr).await?;
    // The parked deadline elapses: the driver reports the protocol timeout and
    // closes the socket instead of reopening the executor session.
    let buf = vec![0_u8; 1];
    let (res, _) = timeout(Duration::from_secs(2), io.read(buf))
      .await
      .map_err(|_| io::Error::other("the expired parked connection stayed open"))?;
    assert!(
      matches!(res, Ok(0) | Err(_)),
      "the idle-expired connection must be closed"
    );
    assert_eq!(timeout_cnt.get(), 1, "the hook must observe one timeout");
    assert_eq!(resume_cnt.get(), 0, "an expired connection must not resume");
    client_stop.trigger();
    Ok(())
  };
  timeout(Duration::from_secs(5), async {
    hio::try_join(server_task, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn concurrent_connection_skips_hot_grace() -> io::Result<()> {
  let stop = Shutdown::new();
  let MockServer { server, addr, .. } = mock_server(&stop, HOT_GRACE)?;
  let server_task = async move { server.run().await.map_err(io::Error::other) };
  let client_stop = stop.clone();
  let client = async move {
    // Connection A stays inside its five-second hot grace period.
    let hot = echo(addr).await?;
    let start = Instant::now();
    // Connection B must be served without waiting for A.
    let fast = echo(addr).await?;
    assert!(
      start.elapsed() < FAST_LIMIT,
      "connection B waited {:?} behind connection A",
      start.elapsed()
    );
    drop(fast);
    drop(hot);
    client_stop.trigger();
    Ok(())
  };

  timeout(Duration::from_secs(2), async {
    hio::try_join(server_task, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn shutdown_interrupts_hot_grace() -> io::Result<()> {
  let stop = Shutdown::new();
  let MockServer { server, addr, .. } = mock_server(&stop, HOT_GRACE)?;
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });
  let mut hot = echo(addr).await?;

  let start = Instant::now();
  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("shutdown exceeded the interrupt budget"))?
    .map_err(io::Error::other)??;
  assert!(
    start.elapsed() < FAST_LIMIT,
    "shutdown took {:?}",
    start.elapsed()
  );

  let (res, _buf) = hot.read(vec![0_u8; 4]).await;
  assert!(
    matches!(res, Ok(0) | Err(_)),
    "the interrupted connection must be closed"
  );
  Ok(())
}

#[hio::test]
async fn accept_boundary_caps_pending_handshake() -> io::Result<()> {
  let cap = CoreCfg::MAX_HANDSHAKE_CNT;
  let stop = Shutdown::new();
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let started = Rc::new(Cell::new(0_usize));
  let cancelled = Rc::new(Cell::new(0_usize));
  let handler = SlowHandler {
    started: Rc::clone(&started),
    cancelled: Rc::clone(&cancelled),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(20),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let total = cap + 8;
  let mut client_li = Vec::with_capacity(total);
  for _ in 0..total {
    client_li.push(TcpStream::connect(current_net_core(), addr).await?);
  }
  let mut try_cnt = 0;
  while started.get() < cap && try_cnt < 400 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(
    started.get(),
    cap,
    "the accept boundary must admit exactly MAX_HANDSHAKE_CNT handshakes"
  );
  // The surplus connections stay in the kernel backlog and never negotiate.
  sleep(Duration::from_millis(50)).await;
  assert_eq!(
    started.get(),
    cap,
    "a handshake beyond the accept cap must not start"
  );

  stop.trigger();
  timeout(Duration::from_secs(2), server_task)
    .await
    .map_err(|_| io::Error::other("shutdown did not finish"))?
    .map_err(io::Error::other)??;
  assert_eq!(
    cancelled.get(),
    cap,
    "every admitted handshake must observe the handshake abort"
  );
  drop(client_li);
  Ok(())
}

#[hio::test]
async fn shutdown_cancels_a_pending_handshake() -> io::Result<()> {
  let stop = Shutdown::new();
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let started = Rc::new(Cell::new(0_usize));
  let cancelled = Rc::new(Cell::new(0_usize));
  let handler = SlowHandler {
    started: Rc::clone(&started),
    cancelled: Rc::clone(&cancelled),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(20),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  // The client connects but never sends a startup packet, so its handshake
  // stays pending until shutdown aborts the token.
  let _client = TcpStream::connect(current_net_core(), addr).await?;
  let mut try_cnt = 0;
  while started.get() == 0 && try_cnt < 200 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(started.get(), 1, "the handshake must start");

  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("shutdown did not abort the pending handshake"))?
    .map_err(io::Error::other)??;
  assert_eq!(
    cancelled.get(),
    1,
    "the pending handshake must observe the shutdown token"
  );
  Ok(())
}

#[hio::test]
async fn shutdown_cancels_handshake_before_the_grace_period() -> io::Result<()> {
  let stop = Shutdown::new();
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let started = Rc::new(Cell::new(0_usize));
  let cancelled = Rc::new(Cell::new(0_usize));
  let handler = SlowHandler {
    started: Rc::clone(&started),
    cancelled: Rc::clone(&cancelled),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(20),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    // The unauthenticated handshake must not wait for this grace period.
    shutdown_grace: Duration::from_secs(5),
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let _client = TcpStream::connect(current_net_core(), addr).await?;
  let mut try_cnt = 0;
  while started.get() == 0 && try_cnt < 200 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(started.get(), 1, "the handshake must start");

  let start = Instant::now();
  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("shutdown waited for the handshake grace"))?
    .map_err(io::Error::other)??;
  assert!(
    start.elapsed() < FAST_LIMIT,
    "shutdown took {:?}",
    start.elapsed()
  );
  assert_eq!(
    cancelled.get(),
    1,
    "the pending handshake must observe the handshake abort"
  );
  Ok(())
}

#[hio::test]
async fn cancel_pump_forwards_request() -> io::Result<()> {
  let stop = Shutdown::new();
  let MockServer {
    server, cancel_cnt, ..
  } = mock_server(&stop, Duration::ZERO)?;
  let (hub, mut port_li) = CancelHub::new(1).expect("valid core count");
  let Some(port) = port_li.pop() else {
    return Err(io::Error::other("the cancel hub must expose one port"));
  };
  let server = server.with_cancel(port);
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let req =
    CancelReq::new(7, b"secret").ok_or_else(|| io::Error::other("invalid cancel secret"))?;
  assert!(hub.route(&req), "the cancel inbox must accept the request");
  let mut try_cnt = 0;
  while cancel_cnt.get() == 0 && try_cnt < 200 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(
    cancel_cnt.get(),
    1,
    "the cancel pump must reach the handler"
  );

  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("the cancel pump must stop with the server"))?
    .map_err(io::Error::other)??;
  Ok(())
}

#[hio::test]
async fn parked_inline_close_and_half_close_avoid_rst() -> io::Result<()> {
  let stop = Shutdown::new();
  let MockServer { server, addr, .. } = mock_server(&stop, Duration::ZERO)?;
  let stat = server.stat();
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let stat_ref = &stat;
  let wait_idle = |want: u64| async move {
    let mut try_cnt = 0;
    while stat_ref.idle() != want && try_cnt < 400 {
      sleep(Duration::from_millis(5)).await;
      try_cnt += 1;
    }
    assert_eq!(stat_ref.idle(), want, "expected idle socket count {want}");
  };

  let mut close_sock = echo(addr).await?;
  wait_idle(1).await;
  close_sock.write_all(b"X".to_vec()).await.0?;
  close_sock.flush().await?;
  close_sock.shutdown(TcpShutdown::Write).await?;
  let (res, _) = close_sock.read(vec![0_u8; 8]).await;
  assert_eq!(res?, 0, "closing after X + FIN must yield clean EOF");
  wait_idle(0).await;

  let mut inline_sock = echo(addr).await?;
  wait_idle(1).await;
  inline_sock.write_all(b"I".to_vec()).await.0?;
  inline_sock.flush().await?;
  inline_sock.shutdown(TcpShutdown::Write).await?;
  let (res, buf) = inline_sock.read(vec![0_u8; 6]).await;
  let cnt = res?;
  assert_eq!(&buf[..cnt], b"inline");
  let (res, _) = inline_sock.read(vec![0_u8; 8]).await;
  assert_eq!(res?, 0, "half-closed inline request must end in clean EOF");
  wait_idle(0).await;

  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("server must stop cleanly"))?
    .map_err(io::Error::other)??;
  Ok(())
}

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

#[hio::test]
async fn core_server_drives_gate_hook_and_releases_lease_once() -> io::Result<()> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(
    core,
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let hook = GateHook::with_shutdown(stop.clone());
  let gate = Rc::clone(hook.gate());

  let resumed_cnt = Rc::new(Cell::new(0));
  let handler = MockHandler {
    resume_cnt: Rc::clone(&resumed_cnt),
    cancel_cnt: Rc::new(Cell::new(0)),
    idle_timeout_ms: 0,
  };
  let server = CoreServer::build(listener, handler, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let mut client = echo(addr).await?;
  assert_eq!(
    gate.active_cnt(),
    1,
    "active lease must remain held after park"
  );
  let mut try_cnt = 0;
  while stat.idle() != 1 && try_cnt < 400 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(stat.idle(), 1);
  assert_eq!(
    gate.active_cnt(),
    1,
    "parked connection must still hold single lease"
  );

  client.write_all(b"ping".to_vec()).await.0?;
  client.flush().await?;
  let (res, buf) = client.read(vec![0_u8; 4]).await;
  assert_eq!(res?, 4);
  assert_eq!(&buf, b"ping");
  assert_eq!(resumed_cnt.get(), 1);
  assert_eq!(
    gate.active_cnt(),
    1,
    "resume must not double-acquire gate lease"
  );

  client.shutdown(TcpShutdown::Write).await?;
  let (res, _) = client.read(vec![0_u8; 8]).await;
  assert_eq!(res?, 0);

  let mut wait_close = 0;
  while gate.active_cnt() != 0 && wait_close < 400 {
    sleep(Duration::from_millis(5)).await;
    wait_close += 1;
  }
  assert_eq!(
    gate.active_cnt(),
    0,
    "close must release the single lease once"
  );

  stop.trigger();
  timeout(FAST_LIMIT, server_task)
    .await
    .map_err(|_| io::Error::other("server must stop cleanly"))?
    .map_err(io::Error::other)??;
  Ok(())
}
