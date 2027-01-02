//! Ordered CDC invalidation delivery across independent nodes.
//!
//! Two `support::MockEngine` nodes share only the mock cluster. The Infra core polls
//! the committed stream through `engine/cdc`, projects each change onto the
//! worker invalidation families, and the second node applies the drained events
//! without any node-to-node RPC.

#[path = "pg_tenant_support/cdc.rs"]
mod cdc_impl;
#[path = "pg_tenant_support/flaky_feed.rs"]
mod flaky_feed_impl;
#[path = "pg_tenant_support/simple.rs"]
mod simple_impl;
#[path = "pg_tenant_support/mod.rs"]
mod support_impl;
#[path = "pg_tenant_support/watch.rs"]
mod watch_impl;

use core::{num::NonZeroU64, time::Duration};
use std::{error, net::Ipv4Addr, rc::Rc};

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, KvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget, TimeoutCeiling,
  Tso, UserId, now_ms,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableKey};
use anydb_cdc::{InvalidationKey, WatchPayload};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_net::{CancelRegistry, IdleSlotHandle};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, CreateRoleSpec, EmbedSqlSession, Error as AnydbError,
  RuntimeInvalidation, auth::try_auth_lookup, cluster::LocalAbortHook,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::{CancelSecret, IdlePoolGroup, PgIdleSession};
use anydb_spi_tenant::{CapMask, SessionIdentity, TenantMeta};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, SqlType, TenantId};
use cdc::{rt, scalar};
use flaky_feed::FlakyFeed;
use hio::{PlatDriver, current_net_core, tcp::TcpStream};
use hio_conn::{
  ConnDriver, CoreCfg, CoreHook, CoreServer, HandshakeOutcome, IdleConnPool, IdleParkReq,
  ListenerCfg, NetListener, ProtocolServer, RawConn, Result as HioNetResult, ResumedConn,
  RunOutcome, Shutdown,
};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};
use simple::exec;
use support::SimEngine;
use watch::{drain_after_commit, drain_in_order};

use self::{
  cdc_impl as cdc, flaky_feed_impl as flaky_feed, simple_impl as simple, support_impl as support,
  watch_impl as watch,
};

pub(crate) struct StubHook;

impl<D: ConnDriver, H: ProtocolServer<D>> CoreHook<D, H> for StubHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> HioNetResult<Self::Lease> {
    Ok(())
  }
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

pub(crate) struct StubHandler;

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

pub(crate) type AttachedListenerSlots = (
  CoreServer<PlatDriver, StubHandler, StubHook>,
  IdleSlotHandle<PgIdleSession>,
);

pub(crate) fn attach_listener_slots(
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

pub(crate) struct ParkedFixture {
  _core: CoreServer<PlatDriver, StubHandler, StubHook>,
  _abort: AbortSource,
  pub(crate) pool: IdleConnPool<PlatDriver, PgIdleSession>,
  pub(crate) slots: IdleSlotHandle<PgIdleSession>,
  _clients: Vec<TcpStream>,
}

pub(crate) fn build_test_session(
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

pub(crate) async fn park_real_sessions(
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

type TestResult = Result<(), Box<dyn error::Error>>;

/// Worker cores needed to prove per-core invalidation delivery.
const WORKER_CORE_CNT: usize = 3;

fn partition_table(
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> anydb_catalog::TableMeta {
  anydb_catalog::TableMeta {
    org_id: OrgId::new(org_id),
    db_id: DatabaseId::new(db_id),
    schema_id: SchemaId::new(schema_id),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn lookup(
  auth: &anydb_pg_engine::PgOrgAuth<ScopedMemKvStore, support::TestPlane>,
  role: &str,
  database: &str,
  org: &str,
) -> Result<anydb_pg_proto::AuthLookup, anydb_spi_tenant::TenantErr> {
  let _ = (CancelRegistry::new(), CancelSecret::Mac([7; 4]));
  use anydb_spi_tenant::EngineAuthSpi;
  let abort = AbortSource::new();
  let token = abort.token();
  auth
    .resolve_auth(
      &anydb_spi_tenant::EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: role,
        database_name: database,
        tenant_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_tenant: Some(org),
      },
      None,
      &token,
    )
    .await
}

async fn bind_disabled_user_session(
  engine: &Rc<support::MockEngine>,
  instance: &mut support::MockInstance,
  org: &TenantMeta,
  db: &anydb_catalog::DatabaseMeta,
  role_name: &str,
  _user_name: &str,
) -> Result<(anydb_base::UserId, support::MockSession), Box<dyn error::Error>> {
  let role = engine
    .create_role(CreateRoleSpec::login(
      OrgId::new(org.tenant_id),
      db.db_id,
      role_name,
      false,
      CapMask::EMPTY,
      None,
    ))
    .await?;
  let auth = try_auth_lookup(org.clone(), db.clone(), role.clone())
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity;
  let user_id = UserId::new(role.role_id.get());
  let event_li = drain_after_commit(instance).await?;
  for (_, event) in event_li {
    engine.apply_invalidation(event);
  }
  let mut session = EmbedSqlSession::new(Rc::clone(engine), auth);
  exec(&mut session, "SELECT 1").await?;
  Ok((user_id, session))
}

#[path = "cdc_invalidation_test/core_cases.rs"]
mod core_cases;
#[path = "cdc_invalidation_test/scope_cases.rs"]
mod scope_cases;
#[path = "cdc_invalidation_test/user_and_gap.rs"]
mod user_and_gap;
