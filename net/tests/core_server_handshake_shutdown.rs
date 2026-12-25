//! [`CoreServer`] handshake admission cap and shutdown cancellation tests.

use std::{
  cell::Cell,
  convert::Infallible,
  io,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_net::{
  CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, ResumedConn, Shutdown,
};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, InlineOutcome, NetErr, NetResult,
  ProtocolServerSpi, RawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use hio::{current_net_core, tcp::TcpStream};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;

const FAST_LIMIT: Duration = Duration::from_millis(500);

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

struct MockIdle;

impl IdleSessionSpi for MockIdle {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

struct NoopHook;

impl<H: ProtocolServerSpi> CoreHook<H> for NoopHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
  fn shutdown_started(&self) {}
  async fn shutdown_idle(&self, _conn: ResumedConn<H::Session>) {}
  async fn idle_timeout(&self, _conn: ResumedConn<H::Session>) {}
  fn shutdown_abort(&self) {}
}

struct SlowHandler {
  started: Rc<Cell<usize>>,
  cancelled: Rc<Cell<usize>>,
}

impl ProtocolServerSpi for SlowHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = TcpStream;
  type Session = MockIdle;
  type UserTls = Infallible;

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
  let server_task = hio::spawn_local(async move { server.run().await.map_err(io::Error::other) });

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
  let server_task = hio::spawn_local(async move { server.run().await.map_err(io::Error::other) });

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
    shutdown_grace: Duration::from_secs(5),
  };
  let server =
    CoreServer::build(listener, handler, NoopHook, cfg, stop.clone()).map_err(io::Error::other)?;
  let server_task = hio::spawn_local(async move { server.run().await.map_err(io::Error::other) });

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
