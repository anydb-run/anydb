//! Shutdown diagnostics stay bounded when a peer stops reading its final message.

use std::{
  cell::Cell,
  io,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use hio::{PlatDriver, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_conn::{
  CoreCfg, CoreHook, CoreServer, DehydratedOverlay, HandshakeOutcome, IdleParkReq, IdleSession,
  IdleTls, InlineOutcome, ListenerCfg, NetListener, ProtocolServer, RawConn, Result as HioResult,
  ResumedConn, RunOutcome, Shutdown,
};
use hio_exec::{sleep, timeout};
use hio_sync::AbortToken;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

/// Parked connections the drain must dispatch concurrently.
const CNT: usize = 8;
/// Budget one echo request occupies.
const ECHO_BYTE_CNT: usize = 4;
/// A concurrent drain finishes in roughly one per-connection budget; eight
/// sequential diagnostics at 300 ms each would need 2.4 s.
const CONCURRENT_BUDGET: Duration = Duration::from_millis(1_500);
/// Hard ceiling for the whole test.
const TEST_TIMEOUT: Duration = Duration::from_secs(3);

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Protocol state parked by the mock.
struct Parked;

impl IdleSession for Parked {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> HioResult<()> {
    Ok(())
  }
}

/// Active connection of the mock.
struct Conn(TcpStream);

/// Protocol that echoes one four-byte request and parks.
struct Echo;

impl ProtocolServer<PlatDriver> for Echo {
  type Conn = Conn;
  type Idle = Parked;

  async fn handshake(
    &self,
    raw: RawConn<PlatDriver>,
    _abort: AbortToken,
  ) -> HioResult<HandshakeOutcome<Self::Conn>> {
    match raw {
      RawConn::Tcp(io, _peer) => Ok(HandshakeOutcome::Conn(Conn(io))),
      RawConn::Uds(_) => Err(hio_conn::Error::Protocol("mock accepts TCP only".into())),
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<PlatDriver, Self::Idle> {
    let (res, buf) = conn.0.read(vec![0_u8; ECHO_BYTE_CNT]).await;
    let Ok(cnt) = res else {
      return RunOutcome::Closed;
    };
    if cnt == 0
      || conn.0.write_all(buf[..cnt].to_vec()).await.0.is_err()
      || conn.0.flush().await.is_err()
    {
      return RunOutcome::Closed;
    }
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: conn.0,
      tls: IdleTls::Plain,
      abort,
      session: Parked,
      idle_timeout_ms: 0,
      deep_delay_ms: 0,
      tenant_id: None,
      deadline_ms: None,
    }))
  }

  async fn resume(
    &self,
    idle: ResumedConn<PlatDriver, Self::Idle>,
    _abort: AbortToken,
  ) -> HioResult<Self::Conn> {
    Ok(Conn(idle.io))
  }

  fn try_inline_idle(
    &self,
    _slot: &mut Self::Idle,
    _rx_buf: &[u8],
    _tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    InlineOutcome::Unpark
  }

  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}

/// Hook whose shutdown diagnostic never completes, simulating a peer that
/// stops reading its final protocol message.
struct SlowHook {
  /// Number of shutdown diagnostics delivered.
  diag_cnt: Rc<Cell<usize>>,
  /// Number of connections the driver released.
  closed_cnt: Rc<Cell<usize>>,
}

impl CoreHook<PlatDriver, Echo> for SlowHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> HioResult<Self::Lease> {
    Ok(())
  }

  fn conn_started(&self, _id: u64, _conn: &mut Conn) {}

  async fn conn_closed(&self, _id: u64) {
    self.closed_cnt.set(self.closed_cnt.get() + 1);
  }

  fn shutdown_started(&self) {}

  async fn shutdown_idle(&self, _conn: ResumedConn<PlatDriver, Parked>) {
    self.diag_cnt.set(self.diag_cnt.get() + 1);
    // Far beyond the per-connection shutdown budget, so only a concurrent
    // dispatch can keep the whole drain bounded.
    sleep(Duration::from_secs(30)).await;
  }

  async fn idle_timeout(&self, _conn: ResumedConn<PlatDriver, Parked>) {}

  fn shutdown_abort(&self) {}
}

#[hio::test]
async fn slow_clients_shutdown_concurrently() -> io::Result<()> {
  let stop = Shutdown::new();
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let diag_cnt = Rc::new(Cell::new(0_usize));
  let closed_cnt = Rc::new(Cell::new(0_usize));
  let hook = SlowHook {
    diag_cnt: Rc::clone(&diag_cnt),
    closed_cnt: Rc::clone(&closed_cnt),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, Echo, hook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = server.stat();
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  let mut client_li = Vec::with_capacity(CNT);
  for _ in 0..CNT {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    io.write_all(b"aaaa".to_vec()).await.0?;
    let (res, buf) = io.read(vec![0_u8; ECHO_BYTE_CNT]).await;
    let cnt = res?;
    assert_eq!(&buf[..cnt], b"aaaa");
    client_li.push(io);
  }
  let mut try_cnt = 0;
  while stat.idle() != CNT as u64 && try_cnt < 400 {
    sleep(Duration::from_millis(5)).await;
    try_cnt += 1;
  }
  assert_eq!(stat.idle(), CNT as u64, "every connection must park");

  let start = Instant::now();
  stop.trigger();
  timeout(TEST_TIMEOUT, server_task)
    .await
    .map_err(|_| io::Error::other("shutdown exceeded the concurrency budget"))?
    .map_err(io::Error::other)??;
  let elapsed = start.elapsed();
  assert!(
    elapsed < CONCURRENT_BUDGET,
    "shutdown serialized slow clients: {elapsed:?}"
  );
  assert_eq!(diag_cnt.get(), CNT, "every parked connection is notified");
  assert_eq!(
    closed_cnt.get(),
    CNT,
    "every connection reaches the close hook"
  );
  Ok(())
}
