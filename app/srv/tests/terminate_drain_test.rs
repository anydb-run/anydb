//! Forced database drops drain their sessions through the public control path.
//!
//! `DROP DATABASE ... WITH (FORCE)` stops every local session of the target
//! database and then waits for its session count to reach zero. The drain wakes
//! once per session close instead of polling on a fixed cadence, and one short
//! deadline bounds a session that never observes its abort token. These tests
//! drive both paths through the public database-termination entry point.

mod support;

use core::num::NonZeroU64;
use std::{
  error,
  net::{Ipv4Addr, TcpListener as StdTcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::{CancelRegistry, IdleSlotHandle};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup, cluster::LocalAbortHook,
};
use anydb_pg_proto::{PROTOCOL_VERSION_3, ServerSecret, SqlSessionSpi};
use anydb_pg_server::{CancelSecret, IdlePoolGroup, PgIdleSession};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, PrincipalId, TenantId};
use anydb_srv::{config, server::serve_instance};
use clap_args::clap::Command;
use hio::{PlatDriver, Runtime, current_net_core, spawn_local, tcp::TcpStream};
use hio_conn::{
  ConnDriver, CoreCfg, CoreHook, CoreServer, HandshakeOutcome, IdleConnPool, IdleParkReq,
  ListenerCfg, NetListener, ProtocolServer, RawConn, Result as HioNetResult, ResumedConn,
  RunOutcome, Shutdown,
};
use hio_exec::sleep;
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;

/// Seed org, database and superuser role of both drain cases.
const DRAIN_ORG: &str = "drain_org";
/// Seed database the control session connects to.
const MAIN_DB: &str = "main_db";
/// Seed superuser role used by the control session.
const ADMIN_ROLE: &str = "admin";
/// Password of the seeded superuser role.
const DRAIN_PASSWORD: &str = "drain-secret";

struct StubHook;

impl<D: ConnDriver, H: ProtocolServer<D>> CoreHook<D, H> for StubHook {
  type Lease = ();

  fn conn_accept(&self, _id: u64) -> HioNetResult<Self::Lease> {
    Ok(())
  }
  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
  async fn conn_closed(&self, _id: u64) {}
}

struct StubHandler;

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

type AttachedListener = (
  CoreServer<PlatDriver, StubHandler, StubHook>,
  IdleConnPool<PlatDriver, PgIdleSession>,
);

fn attach_listener_slots(idle: &IdlePoolGroup) -> Result<AttachedListener, TestError> {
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
  let idle_pool = IdleConnPool::new(current_net_core(), 16)?;
  idle.attach(
    IdleSlotHandle::from_hio(idle_pool.slot_handle()),
    core.idle_sweep_waker(),
  );
  Ok((core, idle_pool))
}

/// Fabricates parked sessions of one database in the public idle pool.
async fn park_idle_sessions(
  pool: &mut IdleConnPool<PlatDriver, PgIdleSession>,
  org_id: OrgId,
  db_id: DatabaseId,
  pid_li: impl IntoIterator<Item = u32>,
) -> Result<Vec<TcpStream>, TestError> {
  const FALLBACK_PRINCIPAL: PrincipalId = PrincipalId::from_nonzero(NonZeroU64::MIN);
  let listener = NetListener::<PlatDriver>::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;
  let mut clients = Vec::new();
  for pid in pid_li {
    let client = TcpStream::connect(current_net_core(), addr).await?;
    let server = listener.accept_plain().await?;
    let transport = server.into_idle_transport()?;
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
      login_role_oid: 10,
      pid,
      conn_epoch: 0,
      proto_ver: PROTOCOL_VERSION_3 as u32,
      replication: false,
      secret: CancelSecret::Mac([7; 4]),
      auth,
      bypass_rls: false,
      foreign_key_checks: false,
      pending: None,
      peer: None,
      idle_timeout_ms: 0,
      admitted: Tso::ZERO,
    };
    pool.park(
      u64::from(pid),
      IdleParkReq {
        io: transport.io,
        tls: transport.tls,
        abort: AbortSource::new().token(),
        session,
        idle_timeout_ms: 0,
        deep_delay_ms: 0,
        tenant_id: None,
        deadline_ms: None,
      },
    )?;
    clients.push(client);
  }
  Ok(clients)
}

/// Reserves one ephemeral localhost listener address.
fn free_addr() -> Result<String, TestError> {
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  Ok(listener.local_addr()?.to_string())
}

/// Extracts the port of one reserved listener address.
fn port_of(addr: &str) -> Result<u16, TestError> {
  Ok(addr.rsplit(':').next().ok_or("missing port")?.parse()?)
}

/// Builds one wire client configuration against the seeded org.
fn client_cfg(port: u16, database: &str) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from(ADMIN_ROLE),
    password: String::from(DRAIN_PASSWORD),
    database: Some(database.to_owned()),
    org: Some(String::from(DRAIN_ORG)),
    keyspace: None,
    application_name: String::from("terminate-drain-test"),
    ssl: SslMode::Disable,
  }
}

/// Connects one wire client, retrying until the listener accepts it.
async fn connect_client(cfg: &ClientCfg) -> Result<PgClient, TestError> {
  let mut last_err = None;
  for _ in 0..50 {
    match PgClient::connect(cfg).await {
      Ok(client) => return Ok(client),
      Err(err) => last_err = Some(err),
    }
    sleep(Duration::from_millis(20)).await;
  }
  match last_err {
    Some(err) => Err(Box::new(err)),
    None => Err("wire client never attempted a connection".into()),
  }
}

/// A forced drop resolves promptly once its terminated session closes.
#[test]
fn terminate_drain_resolves_on_session_close_events() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let plain_addr = free_addr()?;
    let port = port_of(&plain_addr)?;
    let admin_addr = free_addr()?;
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &plain_addr,
      "--admin-listen",
      &admin_addr,
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let (org, _db, mut role) = engine
      .seed(DRAIN_ORG, MAIN_DB, ADMIN_ROLE, TimeoutCeiling::default())
      .await?;
    let secret = ServerSecret::from_password(DRAIN_PASSWORD.as_bytes(), b"drain-salt", 4096)?;
    role.scram_verifier = Some(secret.encode().into_bytes());
    engine.alter_role(&role).await?;
    let org_id = OrgId::new(org.tenant_id);

    let opener_cluster = cluster.clone();
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });

    let mut admin = connect_client(&client_cfg(port, MAIN_DB)).await?;
    let _ = admin.execute("CREATE DATABASE victim_db").await?;
    let victim_db_id = engine
      .probe()
      .kv
      .get_database_by_name(org_id, "victim_db", TimeoutBudget::empty())
      .await?
      .ok_or("victim_db must exist after CREATE DATABASE")?
      .db_id;

    let mut victim = connect_client(&client_cfg(port, "victim_db")).await?;
    let _ = victim.execute("SELECT 1").await?;
    assert!(
      engine.local_db_session_cnt(org_id, victim_db_id) >= 1,
      "the active victim session must be counted on this core"
    );
    let victim_task = spawn_local(async move { victim.query("SELECT pg_sleep(5)").await });
    sleep(Duration::from_millis(50)).await;

    let started = Instant::now();
    let _ = admin
      .execute("DROP DATABASE victim_db WITH (FORCE)")
      .await?;
    let elapsed = started.elapsed();
    assert!(
      elapsed < Duration::from_millis(450),
      "the wake-driven drain waited for its deadline, at {elapsed:?}"
    );
    assert_eq!(engine.local_db_session_cnt(org_id, victim_db_id), 0);
    let victim_res = victim_task.await.map_err(|err| err.to_string())?;
    assert!(victim_res.is_err(), "the terminated victim query must fail");
    assert!(
      PgClient::connect(&client_cfg(port, "victim_db"))
        .await
        .is_err(),
      "a dropped database must reject new sessions"
    );

    admin.close().await;
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

/// An un-swept parked slot still finishes the drop inside the drain deadline.
#[test]
fn terminate_drain_bounded_by_one_deadline() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed(DRAIN_ORG, MAIN_DB, ADMIN_ROLE, TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let identity = try_auth_lookup(org, db, role)?.identity;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), identity);
    let abort = AbortSource::new();
    let token = abort.token();
    let _ = admin
      .execute_simple(
        "CREATE DATABASE stubborn_db;",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let db_id = engine
      .probe()
      .kv
      .get_database_by_name(org_id, "stubborn_db", TimeoutBudget::empty())
      .await?
      .ok_or("stubborn_db must exist after CREATE DATABASE")?
      .db_id;

    let registry = CancelRegistry::new().map_err(|err| format!("cancel registry: {err}"))?;
    let idle = IdlePoolGroup::default();
    // No sweep loop drives `_core`, so the aborted parked slot stays unswept.
    let (_core, mut idle_pool) = attach_listener_slots(&idle)?;
    engine.register_local_abort_hook(0, LocalAbortHook::new(registry, idle.clone()));
    let _clients = park_idle_sessions(&mut idle_pool, org_id, db_id, [1]).await?;
    assert_eq!(engine.local_db_session_cnt(org_id, db_id), 1);

    let started = Instant::now();
    let _ = admin
      .execute_simple(
        "DROP DATABASE stubborn_db WITH (FORCE)",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let elapsed = started.elapsed();
    assert!(
      elapsed >= Duration::from_millis(400),
      "the drain resolved before its deadline, at {elapsed:?}"
    );
    assert!(
      elapsed < Duration::from_secs(2),
      "the drain overshot its deadline, at {elapsed:?}"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
