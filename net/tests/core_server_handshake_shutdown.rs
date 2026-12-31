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

/// Raises the soft open-file limit so the handshake cap test can hold all sockets.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn raise_nofile() {
  // `RLIMIT_NOFILE` selector from `<sys/resource.h>` (8 on macOS, 7 on Linux).
  let rlimit_nofile = if cfg!(target_os = "macos") { 8 } else { 7 };
  /// Soft limit covering `CoreCfg::MAX_HANDSHAKE_CNT` server + client sockets and runtime descriptors.
  const NOFILE_MIN: u64 = 8192;

  /// Mirror of the C `struct rlimit` on 64-bit Linux and macOS.
  #[repr(C)]
  struct Rlimit {
    /// Current soft limit.
    rlim_cur: u64,
    /// Ceiling the soft limit may be raised to.
    rlim_max: u64,
  }

  unsafe extern "C" {
    fn getrlimit(resource: i32, lim: *mut Rlimit) -> i32;
    fn setrlimit(resource: i32, lim: *const Rlimit) -> i32;
  }

  let mut lim = Rlimit {
    rlim_cur: 0,
    rlim_max: 0,
  };
  // SAFETY: `rlimit_nofile` selects `RLIMIT_NOFILE` and `lim` is a live,
  // aligned `struct rlimit`; `Rlimit` mirrors that layout (two `rlim_t`,
  // `u64` on 64-bit Linux/macOS), so the kernel writes only those two fields.
  if unsafe { getrlimit(rlimit_nofile, &raw mut lim) } != 0 {
    return;
  }
  let target = NOFILE_MIN.min(lim.rlim_max);
  if lim.rlim_cur >= target {
    return;
  }
  lim.rlim_cur = target;
  // SAFETY: `rlimit_nofile` selects `RLIMIT_NOFILE` and `lim` is a live,
  // aligned `struct rlimit` in that same layout; `rlim_cur` was clamped to
  // `rlim_max`, so the new soft limit is valid.
  let _ = unsafe { setrlimit(rlimit_nofile, &raw const lim) };
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn raise_nofile() {}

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
  raise_nofile();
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
