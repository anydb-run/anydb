//! End-to-end verification tests for `IdleParkReq.{idle_timeout_ms, tenant_id, deadline_ms}`
//! through both `hio_conn::IdleConnPool` and `hio_conn::CoreServer`.

use core::{cell::Cell, time::Duration};
use std::{
  cell::RefCell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_net::IdleSlotHandle;
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetResult};
use anydb_spi_type::{DeadlineMs, TenantId};
use hio::{Either, PlatDriver, current_net_core, select, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_conn::{
  CoreCfg, CoreHook, CoreServer, Error, HandshakeOutcome, IdleConnPool, IdleParkReq, IdleSession,
  IdleTls, ListenerCfg, NetListener, ProtocolServer, RawConn, Result as HioResult, ResumedConn,
  RunOutcome, Shutdown,
};
use hio_exec::{sleep, timeout, try_now_ms};
use hio_sync::AbortSource;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

/// Session whose `IdleSessionSpi::idle_timeout_ms()` always returns `0` and
/// carries no `tenant_id`, proving `IdleParkReq` fields drive behavior on their own.
struct ReqDrivenSession {
  pid: u32,
}

impl IdleSessionSpi for ReqDrivenSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }

  fn cancel_pid(&self) -> Option<u32> {
    Some(self.pid)
  }
}

impl IdleSession for ReqDrivenSession {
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

#[hio::test]
async fn idle_pool_forwards_timeout_deadline_and_tenant() -> io::Result<()> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let server = async move {
    let mut pool = IdleConnPool::new(current_net_core(), 16).map_err(io::Error::other)?;
    let slots = IdleSlotHandle::from_hio(pool.slot_handle());
    let t1 = TenantId::new(11).expect("tenant 11");
    let t2 = TenantId::new(22).expect("tenant 22");

    // Advance executor clock before parking to ensure `DeadlineMs` maps cleanly.
    sleep(Duration::from_millis(20)).await;

    let c1 = listener.accept_plain().await.map_err(io::Error::other)?;
    let c2 = listener.accept_plain().await.map_err(io::Error::other)?;
    let c3 = listener.accept_plain().await.map_err(io::Error::other)?;
    let c4 = listener.accept_plain().await.map_err(io::Error::other)?;

    let abort = AbortSource::new();

    // Conn 1: expires via `req.idle_timeout_ms` (session returns 0).
    let k1 = pool
      .park_keyed(
        1,
        IdleParkReq {
          io: c1.into_idle_transport().map_err(io::Error::other)?.io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: ReqDrivenSession { pid: 1001 },
          idle_timeout_ms: 20,
          deep_delay_ms: 0,
          tenant_id: Some(t1.nonzero()),
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    // Conn 2: expires via `req.deadline_ms` tighter than `req.idle_timeout_ms`.
    let exec_now = try_now_ms().map_err(io::Error::other)?;
    let k2 = pool
      .park_settled_keyed(
        2,
        IdleParkReq {
          io: c2.into_idle_transport().map_err(io::Error::other)?.io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: ReqDrivenSession { pid: 1002 },
          idle_timeout_ms: 60_000,
          deep_delay_ms: 0,
          tenant_id: Some(t2.nonzero()),
          deadline_ms: Some(exec_now.saturating_add(20)),
        },
      )
      .await
      .map_err(io::Error::other)?;

    // Conn 3 & 4: unlimited, owned by `t1` and `t2`.
    let k3 = pool
      .park_keyed(
        3,
        IdleParkReq {
          io: c3.into_idle_transport().map_err(io::Error::other)?.io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: ReqDrivenSession { pid: 1003 },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: Some(t1.nonzero()),
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;
    let k4 = pool
      .park_keyed(
        4,
        IdleParkReq {
          io: c4.into_idle_transport().map_err(io::Error::other)?.io,
          tls: IdleTls::Plain,
          abort: abort.token(),
          session: ReqDrivenSession { pid: 1004 },
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id: Some(t2.nonzero()),
          deadline_ms: None,
        },
      )
      .map_err(io::Error::other)?;

    assert_eq!(
      pool.with_slot(k1, |s| s.tenant_id()),
      Some(Some(t1.nonzero()))
    );
    assert_eq!(
      pool.with_slot(k2, |s| s.tenant_id()),
      Some(Some(t2.nonzero()))
    );
    assert_eq!(slots.slot_tenant(1001), Some(t1));
    assert_eq!(slots.slot_tenant(1002), Some(t2));
    assert!(pool.with_slot(k1, |s| s.idle_deadline_ms()).unwrap_or(0) > 0);
    assert!(pool.with_slot(k2, |s| s.idle_deadline_ms()).unwrap_or(0) > 0);
    assert_eq!(pool.with_slot(k3, |s| s.idle_deadline_ms()), Some(0));
    assert_eq!(slots.count_tenant(t1), 2);
    assert_eq!(slots.count_tenant(t2), 2);

    sleep(Duration::from_millis(35)).await;
    let sweep = pool.sweep();
    assert!(sweep.first_err.is_none());
    let mut expired_li: Vec<u64> = sweep.expired_li.iter().map(|c| c.id).collect();
    expired_li.sort_unstable();
    assert_eq!(expired_li, vec![1, 2]);
    assert_eq!(pool.len(), 2);

    // Abort only tenant `t1` (Conn 3); `t2` (Conn 4) stays parked.
    assert_eq!(slots.abort_tenant(t1), 1);
    let tenant_sweep = pool.sweep();
    assert_eq!(tenant_sweep.resumed_li.len(), 1);
    assert_eq!(
      tenant_sweep
        .resumed_li
        .iter()
        .map(|c| c.id)
        .collect::<Vec<_>>(),
      vec![3]
    );
    assert_eq!(slots.count_tenant(t1), 0);
    assert_eq!(slots.count_tenant(t2), 1);
    assert_eq!(
      pool.with_slot(k4, |s| s.tenant_id()),
      Some(Some(t2.nonzero()))
    );
    Ok(())
  };

  let client = async move {
    let mut conn_li = Vec::with_capacity(4);
    for _ in 0..4 {
      conn_li.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    sleep(Duration::from_millis(100)).await;
    drop(conn_li);
    Ok(())
  };

  timeout(Duration::from_secs(5), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[derive(Clone, Copy)]
struct BridgeCfg {
  pid: u32,
  idle_timeout_ms: u64,
  tenant_id: Option<TenantId>,
  deadline_rel_ms: Option<u64>,
}

struct BridgeProto {
  next_idx: Cell<usize>,
  cfg_li: Vec<BridgeCfg>,
  resume_cnt: Rc<Cell<usize>>,
}

impl ProtocolServer<PlatDriver> for BridgeProto {
  type Conn = TcpStream;
  type Idle = ReqDrivenSession;

  async fn handshake(
    &self,
    raw: RawConn<PlatDriver>,
    _abort: hio_sync::AbortToken,
  ) -> HioResult<HandshakeOutcome<Self::Conn>> {
    match raw {
      RawConn::Tcp(io, _) => Ok(HandshakeOutcome::Conn(io)),
      RawConn::Uds(_) => Err(Error::Protocol("tcp only".into())),
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: hio_sync::AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<PlatDriver, Self::Idle> {
    if abort.is_aborted() {
      return RunOutcome::Closed;
    }
    let (res, buf) = match select(abort.aborted(), conn.read(vec![0_u8; 4])).await {
      Either::Left(()) => return RunOutcome::Closed,
      Either::Right(out) => out,
    };
    let Ok(n) = res else {
      return RunOutcome::Closed;
    };
    if n == 0 || conn.write_all(buf[..n].to_vec()).await.0.is_err() || conn.flush().await.is_err() {
      return RunOutcome::Closed;
    }
    let idx = self.next_idx.get();
    self.next_idx.set(idx + 1);
    let cfg = self.cfg_li[idx];
    let deadline_ms = cfg.deadline_rel_ms.and_then(|rel| {
      try_now_ms()
        .ok()
        .map(|now| DeadlineMs::new(now.saturating_add(rel)))
    });
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: conn,
      tls: IdleTls::Plain,
      abort,
      session: ReqDrivenSession { pid: cfg.pid },
      idle_timeout_ms: cfg.idle_timeout_ms,
      deep_delay_ms: 0,
      tenant_id: cfg.tenant_id.map(TenantId::nonzero),
      deadline_ms: deadline_ms.map(DeadlineMs::get),
    }))
  }

  async fn resume(
    &self,
    idle: ResumedConn<PlatDriver, Self::Idle>,
    _abort: hio_sync::AbortToken,
  ) -> HioResult<Self::Conn> {
    self.resume_cnt.set(self.resume_cnt.get() + 1);
    Ok(idle.io)
  }
}

struct BridgeHook {
  timeout_pid_li: Rc<RefCell<Vec<u32>>>,
  closed_cnt: Rc<Cell<usize>>,
}

impl CoreHook<PlatDriver, BridgeProto> for BridgeHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> HioResult<Self::Lease> {
    Ok(())
  }

  fn conn_started(&self, _id: u64, _conn: &mut TcpStream) {}

  async fn conn_closed(&self, _id: u64) {
    self.closed_cnt.set(self.closed_cnt.get() + 1);
  }

  async fn idle_timeout(&self, conn: ResumedConn<PlatDriver, ReqDrivenSession>) {
    self.timeout_pid_li.borrow_mut().push(conn.session.pid);
  }
}

async fn send_echo(addr: SocketAddr) -> io::Result<TcpStream> {
  let mut io = TcpStream::connect(current_net_core(), addr).await?;
  io.write_all(b"ping".to_vec()).await.0?;
  let (res, buf) = io.read(vec![0_u8; 4]).await;
  let n = res?;
  assert_eq!(&buf[..n], b"ping");
  Ok(io)
}

#[hio::test]
async fn core_server_bridge_forwards_idle_timeout_tenant_and_deadline() -> io::Result<()> {
  let stop = Shutdown::new();
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;

  let t1 = TenantId::new(301).expect("tenant 301");
  let t2 = TenantId::new(302).expect("tenant 302");
  let resume_cnt = Rc::new(Cell::new(0_usize));
  let timeout_pid_li = Rc::new(RefCell::new(Vec::new()));
  let closed_cnt = Rc::new(Cell::new(0_usize));

  let proto = BridgeProto {
    next_idx: Cell::new(0),
    cfg_li: vec![
      // 0: expires via `idle_timeout_ms` alone (session returns 0)
      BridgeCfg {
        pid: 11,
        idle_timeout_ms: 30,
        tenant_id: Some(t1),
        deadline_rel_ms: None,
      },
      // 1: expires via `deadline_ms` tighter than 60 s `idle_timeout_ms`
      BridgeCfg {
        pid: 12,
        idle_timeout_ms: 60_000,
        tenant_id: Some(t2),
        deadline_rel_ms: Some(30),
      },
      // 2: unlimited, tenant t1
      BridgeCfg {
        pid: 13,
        idle_timeout_ms: 0,
        tenant_id: Some(t1),
        deadline_rel_ms: None,
      },
      // 3: unlimited, tenant t2
      BridgeCfg {
        pid: 14,
        idle_timeout_ms: 0,
        tenant_id: Some(t2),
        deadline_rel_ms: None,
      },
    ],
    resume_cnt: Rc::clone(&resume_cnt),
  };
  let hook = BridgeHook {
    timeout_pid_li: Rc::clone(&timeout_pid_li),
    closed_cnt: Rc::clone(&closed_cnt),
  };
  let cfg = CoreCfg {
    idle_park_delay: Duration::ZERO,
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  };
  let server =
    CoreServer::build(listener, proto, hook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = server.stat();
  let slots = IdleSlotHandle::from_hio(server.idle_slot_handle());
  let waker = server.idle_sweep_waker();
  let server_task = spawn_local(async move { server.run().await.map_err(io::Error::other) });

  // Park two unlimited connections first (`2` and `3`, idx 0 and 1? wait: connect sequentially!).
  // Park conn 0 (expires via idle_timeout_ms), then conn 1 (expires via deadline_ms).
  let mut c_exp1 = send_echo(addr).await?;
  let mut c_exp2 = send_echo(addr).await?;

  // Wait for both timed-out slots to close via `idle_timeout` without resuming.
  let mut tries = 0;
  while timeout_pid_li.borrow().len() < 2 && tries < 200 {
    sleep(Duration::from_millis(10)).await;
    tries += 1;
  }
  let mut got_timeout_li = timeout_pid_li.borrow().clone();
  got_timeout_li.sort_unstable();
  assert_eq!(got_timeout_li, vec![11, 12]);
  assert_eq!(resume_cnt.get(), 0, "expired connections must not resume");
  let (r1, _) = c_exp1.read(vec![0_u8; 1]).await;
  let (r2, _) = c_exp2.read(vec![0_u8; 1]).await;
  assert!(matches!(r1, Ok(0) | Err(_)));
  assert!(matches!(r2, Ok(0) | Err(_)));

  // Now park the two unlimited connections for tenant isolation checks.
  let mut c_t1 = send_echo(addr).await?;
  let _c_t2 = send_echo(addr).await?;
  let mut tries = 0;
  while stat.idle() != 2 && tries < 200 {
    sleep(Duration::from_millis(5)).await;
    tries += 1;
  }
  assert_eq!(stat.idle(), 2);
  assert_eq!(slots.slot_tenant(13), Some(t1));
  assert_eq!(slots.slot_tenant(14), Some(t2));
  assert_eq!(slots.count_tenant(t1), 1);
  assert_eq!(slots.count_tenant(t2), 1);

  // Abort only tenant `t1` and wake the core sweep; `t2` remains parked.
  assert_eq!(slots.abort_tenant(t1), 1);
  waker.wake();
  let mut tries = 0;
  while stat.idle() != 1 && tries < 200 {
    sleep(Duration::from_millis(5)).await;
    tries += 1;
  }
  assert_eq!(stat.idle(), 1);
  assert_eq!(slots.count_tenant(t1), 0);
  assert_eq!(slots.count_tenant(t2), 1);
  assert_eq!(slots.slot_tenant(14), Some(t2));
  assert_eq!(resume_cnt.get(), 1, "aborted t1 slot resumed for teardown");
  let (r3, _) = c_t1.read(vec![0_u8; 1]).await;
  assert!(matches!(r3, Ok(0) | Err(_)));

  stop.trigger();
  timeout(Duration::from_secs(3), server_task)
    .await
    .map_err(|_| io::Error::other("shutdown timeout"))?
    .map_err(io::Error::other)??;
  assert_eq!(closed_cnt.get(), 4);
  Ok(())
}
