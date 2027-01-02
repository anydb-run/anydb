//! Ordered CDC invalidation delivery across independent nodes.
//!
//! Two `support::MockEngine` nodes share only the mock cluster. The Infra core polls
//! the committed stream through `engine/cdc`, projects each change onto the
//! worker invalidation families, and the second node applies the drained events
//! without any node-to-node RPC.

use core::{num::NonZeroU64, time::Duration};
use std::{error, net::Ipv4Addr, rc::Rc};

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_net::IdleSlotHandle;
use anydb_pg_server::{CancelSecret, IdlePoolGroup, PgIdleSession};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use hio::{PlatDriver, current_net_core, tcp::TcpStream};
use hio_conn::{
  ConnDriver, CoreCfg, CoreHook, CoreServer, HandshakeOutcome, IdleConnPool, IdleParkReq,
  ListenerCfg, NetListener, ProtocolServer, RawConn, Result as HioNetResult, ResumedConn,
  RunOutcome, Shutdown,
};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};

pub(super) struct StubHook;

impl<D: ConnDriver, H: ProtocolServer<D>> CoreHook<D, H> for StubHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> HioNetResult<Self::Lease> {
    Ok(())
  }
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

pub(super) struct StubHandler;

impl ProtocolServer<PlatDriver> for StubHandler {
  type Conn = ();
  type Idle = PgIdleSession;

  async fn handshake(
    &self,
    _raw: RawConn<PlatDriver>,
    _abort: AbortToken,
  ) -> HioNetResult<HandshakeOutcome<Self::Conn>> {
    Ok(HandshakeOutcome::Cancel)
  }

  async fn run_active(
    &self,
    _conn: Self::Conn,
    _abort: AbortToken,
    _idle_park_delay: Duration,
  ) -> RunOutcome<PlatDriver, Self::Idle> {
    RunOutcome::Closed
  }

  async fn resume(
    &self,
    _idle: ResumedConn<PlatDriver, Self::Idle>,
    _abort: AbortToken,
  ) -> HioNetResult<Self::Conn> {
    Ok(())
  }
}

pub(super) type AttachedListenerSlots = (
  CoreServer<PlatDriver, StubHandler, StubHook>,
  IdleSlotHandle<PgIdleSession>,
);

pub(super) fn attach_listener_slots(
  idle: &IdlePoolGroup,
) -> Result<AttachedListenerSlots, Box<dyn error::Error>> {
  let listener = NetListener::<PlatDriver>::bind_tcp(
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
  let slots = IdleSlotHandle::from_hio(core.idle_slot_handle());
  idle.attach(slots.clone(), core.idle_sweep_waker());
  Ok((core, slots))
}

pub(super) struct ParkedFixture {
  _core: CoreServer<PlatDriver, StubHandler, StubHook>,
  _abort: AbortSource,
  pub(super) pool: IdleConnPool<PlatDriver, PgIdleSession>,
  pub(super) slots: IdleSlotHandle<PgIdleSession>,
  _clients: Vec<TcpStream>,
}

pub(super) fn build_test_session(
  pid: u32,
  org_id: OrgId,
  db_id: DatabaseId,
  admitted: Tso,
  secret: CancelSecret,
) -> PgIdleSession {
  const FALLBACK_PRINCIPAL: PrincipalId = PrincipalId::from_nonzero(NonZeroU64::MIN);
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
  PgIdleSession {
    login_role_oid: 16_431,
    foreign_key_checks: false,
    pid,
    conn_epoch: 0,
    proto_ver: anydb_pg_proto::PROTOCOL_VERSION_3 as u32,
    replication: false,
    secret,
    auth,
    bypass_rls: false,
    pending: None,
    peer: None,
    idle_timeout_ms: 0,
    admitted,
  }
}

pub(super) async fn park_real_sessions(
  idle: &IdlePoolGroup,
  sessions: Vec<PgIdleSession>,
) -> Result<ParkedFixture, Box<dyn error::Error>> {
  let (core, _) = attach_listener_slots(idle)?;
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let mut pool: IdleConnPool<PlatDriver, PgIdleSession> =
    IdleConnPool::new(current_net_core(), 64)?;
  let slots = IdleSlotHandle::from_hio(pool.slot_handle());
  idle.attach(slots.clone(), core.idle_sweep_waker());

  let count = sessions.len();
  let abort = AbortSource::new();
  let server_token = abort.token();

  let server = async move {
    for session in sessions {
      let conn = listener.accept_plain().await?;
      let transport = conn.into_idle_transport()?;
      let pid = session.pid;
      let tenant_id = Some(session.auth.tenant_id.nonzero());
      pool.park(
        u64::from(pid),
        IdleParkReq {
          io: transport.io,
          tls: transport.tls,
          abort: server_token.clone(),
          session,
          idle_timeout_ms: 0,
          deep_delay_ms: 0,
          tenant_id,
          deadline_ms: None,
        },
      )?;
    }
    Ok::<_, Box<dyn error::Error>>(pool)
  };

  let client = async move {
    let mut conns = Vec::with_capacity(count);
    for _ in 0..count {
      conns.push(TcpStream::connect(current_net_core(), addr).await?);
    }
    Ok::<_, Box<dyn error::Error>>(conns)
  };

  let (pool, clients) = timeout(Duration::from_secs(10), hio::try_join(server, client))
    .await
    .map_err(|_| "park timeout")??;

  Ok(ParkedFixture {
    _core: core,
    _abort: abort,
    pool,
    slots,
    _clients: clients,
  })
}
