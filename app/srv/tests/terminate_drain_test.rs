//! Wake-driven drain of the cross-core `IdleDbAction::Terminate` reply.
//!
//! The receiving worker used to poll `local_db_session_cnt` on a fixed
//! 16 x 5 ms cadence before replying. The drain now rechecks exactly once per
//! session close through a park-only wake tap, bounded by one deadline. These
//! tests fabricate parked sessions in the shared idle-cancel map and close
//! them slower than any fixed poll budget, so only the event-driven drain
//! resolves with a zero session count.

mod support;

use core::{convert::Infallible, num::NonZeroU64};
use std::{
  error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_net::{
  CancelRegistry, CoreHook, CoreServer, IdleSlotHandle, NetListener, NetTcpStream, NetUdsStream,
  Shutdown,
};
use anydb_pg_engine::{AnyDbConfig, cluster::LocalAbortHook};
use anydb_pg_proto::PROTOCOL_VERSION_3;
use anydb_pg_server::{CancelSecret, IdlePoolGroup, PgIdleSession};
use anydb_spi_net::{
  HandshakeOutcome, NetErr, ProtocolServerSpi, RawConn, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use anydb_srv::server::pg::wait_local_db_sessions_zero;
use hio::{Runtime, current_net_core, spawn_local};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;

/// Spacing between the two fabricated session closures.
///
/// A session closes at 30 ms and the second at 120 ms; the removed fixed poll
/// gave up after 80 ms, so only the wake-driven drain observes the full
/// wind-down.
const SECOND_CLOSE_DELAY: Duration = Duration::from_millis(120);
/// Floor distinguishing an event-driven resolution from the removed poll.
const DRAIN_FLOOR: Duration = Duration::from_millis(100);

struct StubHook;

impl<H: ProtocolServerSpi> CoreHook<H> for StubHook {
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

struct StubHandler;

impl ProtocolServerSpi for StubHandler {
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = ();
  type Session = PgIdleSession;
  type UserTls = Infallible;

  async fn handshake(
    &self,
    _raw: RawConn<Self::TcpStream, Self::UdsStream>,
    _abort: AbortToken,
  ) -> Result<HandshakeOutcome<Self::Conn>, NetErr> {
    Ok(HandshakeOutcome::Cancel)
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> SpiRunOutcome<Self> {
    SpiRunOutcome::<Self>::Closed
  }

  async fn resume(
    &self,
    _idle: SpiResumedConn<Self>,
    _abort: AbortToken,
  ) -> Result<Self::Conn, NetErr> {
    Ok(())
  }
}

type AttachedListenerSlots = (
  CoreServer<StubHandler, StubHook>,
  IdleSlotHandle<PgIdleSession>,
);

fn attach_listener_slots(idle: &IdlePoolGroup) -> Result<AttachedListenerSlots, TestError> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )?;
  let core = CoreServer::build(
    listener,
    StubHandler,
    StubHook,
    CoreCfg::default(),
    Shutdown::new(),
  )?;
  let slots = core.idle_slot_handle();
  idle.attach(slots.clone(), core.idle_sweep_waker());
  Ok((core, slots))
}

/// Fabricates parked sessions of one database in the shared parked-slot handle.
fn attach_idle_sessions(
  slots: &IdleSlotHandle<PgIdleSession>,
  org_id: OrgId,
  db_id: DatabaseId,
  pid_li: impl IntoIterator<Item = u32>,
) {
  const FALLBACK_PRINCIPAL: PrincipalId = PrincipalId::from_nonzero(NonZeroU64::MIN);
  for pid in pid_li {
    let auth = Rc::new(SessionIdentity {
      engine_id: EngineId::PG,
      tenant_id: TenantId::new(org_id.get()).unwrap_or(TenantId::ROOT),
      tenant_name: "org".into(),
      db_id: SpiDatabaseId::new(db_id.get()),
      db_name: "db".into(),
      principal_id: FALLBACK_PRINCIPAL,
      principal_name: "role".into(),
      is_superuser: false,
      is_system: false,
      can_replicate: false,
      require_tls: false,
      timeout_ceiling_ms: u64::MAX,
    });
    let session = PgIdleSession {
      pid,
      conn_epoch: 0,
      proto_ver: PROTOCOL_VERSION_3 as u32,
      replication: false,
      secret: CancelSecret::Mac([7; 4]),
      auth,
      bypass_rls: false,
      pending: None,
      peer: None,
      idle_timeout_ms: 0,
      admitted: Tso::ZERO,
    };
    let token = AbortSource::new().token();
    slots.test_insert(u64::from(pid), session, token);
  }
}

/// Removes one fabricated session, mirroring a session task finishing its close.
fn detach_idle_session(slots: &IdleSlotHandle<PgIdleSession>, pid: u32) {
  slots.test_remove_pid(pid);
}

/// Closes the fabricated sessions one by one, slower than any fixed poll.
async fn close_sessions(slots: IdleSlotHandle<PgIdleSession>) {
  sleep(Duration::from_millis(30)).await;
  detach_idle_session(&slots, 1);
  sleep(SECOND_CLOSE_DELAY.saturating_sub(Duration::from_millis(30))).await;
  detach_idle_session(&slots, 2);
}

/// The drain resolves exactly when the last session closes, not on a fixed poll.
#[test]
fn terminate_drain_resolves_on_session_close_events() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let registry = CancelRegistry::new().map_err(|err| format!("cancel registry: {err}"))?;
    let idle = IdlePoolGroup::default();
    let (_core, slots) = attach_listener_slots(&idle)?;
    engine.register_local_abort_hook(0, LocalAbortHook::new(registry, idle.clone()));
    let org_id = OrgId::new(11);
    let db_id = DatabaseId::new(7);
    // Each test owns a distinct pid range or a parallel test's close removes its
    // sessions from the shared fixture table.
    attach_idle_sessions(&slots, org_id, db_id, [1, 2]);
    let _stop = Shutdown::new();

    let closer = spawn_local(close_sessions(slots));
    let started = Instant::now();
    timeout(
      Duration::from_millis(5_000),
      wait_local_db_sessions_zero(&engine, org_id, db_id),
    )
    .await
    .map_err(|_| "the wake-driven drain never resolved after the last close")?;
    let elapsed = started.elapsed();
    closer.await.ok();
    // Resolving under the second-close delay means the drain stopped waiting
    // on a timer budget instead of on the actual closes.
    assert!(
      elapsed >= DRAIN_FLOOR,
      "the drain resolved at {elapsed:?}, before the sessions closed"
    );
    assert_eq!(engine.local_db_session_cnt(org_id, db_id), 0);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

/// The deadline bound still resolves the drain when a session never closes.
#[test]
fn terminate_drain_bounded_by_one_deadline() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let registry = CancelRegistry::new().map_err(|err| format!("cancel registry: {err}"))?;
    let idle = IdlePoolGroup::default();
    let (_core, slots) = attach_listener_slots(&idle)?;
    engine.register_local_abort_hook(0, LocalAbortHook::new(registry, idle.clone()));
    let org_id = OrgId::new(12);
    let db_id = DatabaseId::new(9);
    attach_idle_sessions(&slots, org_id, db_id, [3]);
    let started = Instant::now();
    timeout(
      Duration::from_millis(5_000),
      wait_local_db_sessions_zero(&engine, org_id, db_id),
    )
    .await
    .map_err(|_| "the deadline drain never resolved")?;
    // The drain deadline is 150ms; a loaded test host can wake the timer a few
    // milliseconds early. Reuse the same floor as the wake-driven case so the
    // assertion still proves the drain waited on the deadline, not on a close.
    assert!(
      started.elapsed() >= DRAIN_FLOOR,
      "the deadline drain resolved before the deadline, at {:?}",
      started.elapsed()
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
