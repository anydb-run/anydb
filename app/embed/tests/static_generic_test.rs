//! Static generic exports and end-to-end runs of the embedded assembly.
//!
//! Every enabled protocol runs over the simulator through the `anydb` facade:
//! MariaDB SQL, Valkey `SET`/`GET` and the PostgreSQL session plus replication
//! opener are all monomorphised on `MockTiKvClient`, without the `mock` feature.

#![recursion_limit = "256"]
use std::{any::type_name, error, rc::Rc};

use anydb::{
  AnyDbConfig, AnyDbInstance, CdcFeedSpi, ClusterRuntimeOf, EmbedReplBackend, EmbedSqlSession,
  EngineCtx, KeyspaceSetOf, PgTenantAuth, SessionHandle, TikvOpener, mariadb_server,
  runtime::GrpcFeed, session_identity,
};
use anydb_base::{
  DatabaseId, EngineKind, RoleId, RoleScope, SqlDiag, TenantId, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv::TikvCluster;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::{
  MariaDbAuthPlane, MariaDbServer, MariaDbSession, MariaDbTenantStore, engine::MariaDbEngine,
  execute_sql,
};
use anydb_net::Shutdown;
use anydb_runtime_mock::MockCdcFeed;
use anydb_tenant::TiKvTenantStore;
use anydb_valkey_server::{
  SessionControl, ValkeyAuthPlane, ValkeyBootstrapReq, ValkeyServer, ValkeySession,
  ValkeyTenantStore, bootstrap_default_valkey,
};
use hio::{MockRuntime, buf::LocalBufMut, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Compile-time proof that a feed body satisfies the exported seam.
fn assert_feed<S: CdcFeedSpi>() {}

/// Administrative MariaDB identity used by the embedded SQL path.
fn mariadb_identity() -> SessionIdentity {
  SessionIdentity {
    user_id: None,
    engine: EngineKind::MariaDb,
    tenant_id: TenantId::new(1),
    tenant_name: "acme".into(),
    db_id: DatabaseId::new(1),
    db_name: "appdb".into(),
    role_id: RoleId::new(7),
    role_name: "root".into(),
    scope: RoleScope::TenantAdmin,
    is_superuser: true,
    can_replicate: false,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

/// Formats one PostgreSQL diagnostic into a boxed test error.
fn pg_err(diag: Box<SqlDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", diag.message, diag.sqlstate).into()
}

#[test]
fn facade_exports_static_generic_seams() {
  let _ = type_name::<ClusterRuntimeOf<TikvCluster>>();
  let _ = type_name::<KeyspaceSetOf<TikvCluster>>();
  let _ = assert_feed::<GrpcFeed> as fn();
  let _ = assert_feed::<MockCdcFeed> as fn();
}

#[test]
fn facade_runs_mariadb_sql_over_the_simulator() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace");
    let catalog_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let auto_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sys_store = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let engine: MariaDbEngine<MockTiKvClient> =
      MariaDbEngine::try_from_backend(catalog_client, auto_client, sys_store)
        .expect("static generic engine");
    let tenant_store: MariaDbTenantStore<MockTiKvClient> =
      TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let auth = MariaDbAuthPlane::<MockTiKvClient>::with_tikv_node(4, tenant_store, 1, 0)
      .expect("static generic auth");
    let engine = Rc::new(engine);
    let server: MariaDbServer<MockTiKvClient> =
      mariadb_server(auth).with_engine(Rc::clone(&engine));
    let _ = server.hook();

    let mut session: MariaDbSession<MockTiKvClient> =
      MariaDbSession::with_backend(mariadb_identity(), 0, None);
    session.engine = Some(engine);
    session.set_database("appdb");
    let abort = AbortSource::new();
    let token = abort.token();
    execute_sql(
      &mut session,
      "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
      &token,
    )
    .await
    .expect("create table");
    let inserted = execute_sql(&mut session, "INSERT INTO t (id, v) VALUES (1, 20)", &token)
      .await
      .expect("insert row");
    assert_eq!(inserted.affected_row_cnt, 1);
    let selected = execute_sql(&mut session, "SELECT v FROM t WHERE id = 1", &token)
      .await
      .expect("select row");
    assert_eq!(selected.row_li.len(), 1);
    assert_eq!(selected.row_li[0][0], Some(b"20".to_vec()));
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn facade_runs_valkey_set_and_get() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace");
    let keyspace_id = codec.id();
    let store: ValkeyTenantStore<MockTiKvClient> =
      TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
    let bootstrap = ValkeyBootstrapReq {
      tenant_name: "anydb",
      keyspace_id,
      password: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    bootstrap_default_valkey(&store, &bootstrap, &Shutdown::new())
      .await
      .expect("valkey bootstrap");
    let auth = ValkeyAuthPlane::<MockTiKvClient>::with_tikv_node(8, store, 1, 0)
      .expect("static generic auth");
    let server: ValkeyServer<MockTiKvClient> = ValkeyServer::new_prefix(
      Rc::new(auth),
      MockTiKvClient::new(cluster, codec),
      keyspace_id,
      "anydb",
    );

    let login = EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: "default",
      database_name: "0",
      tenant_hint: Some("anydb"),
      sni_host: None,
      is_tls: false,
      default_tenant: Some("anydb"),
    };
    let abort = AbortSource::new();
    let lookup = EngineAuthSpi::resolve_auth(
      server.auth(),
      &login,
      TimeoutBudget::empty(),
      &abort.token(),
    )
    .await
    .expect("valkey login");
    let mut session = ValkeySession::new(Default::default(), 1, [7_u8; 16], 0);
    session.authenticate(lookup);

    let set = valkey_exec(&server, &mut session, &[b"SET", b"greeting", b"hello"]).await;
    assert_eq!(set, b"+OK\r\n");
    let get = valkey_exec(&server, &mut session, &[b"GET", b"greeting"]).await;
    assert_eq!(get, b"$5\r\nhello\r\n");
    Ok::<(), Box<dyn error::Error>>(())
  })
}

/// Runs one Valkey command and returns its encoded reply.
async fn valkey_exec(
  server: &ValkeyServer<MockTiKvClient>,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> Vec<u8> {
  let owned_li: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let control = server
    .execute(session, &owned_li, &mut out, &abort.token())
    .await
    .expect("valkey command");
  assert_eq!(control, SessionControl::Continue);
  out.as_slice().to_vec()
}

#[test]
fn facade_runs_pg_session_and_generic_opener() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace");
    let engine: EngineCtx<MockTiKvClient> = EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec),
      &AnyDbConfig::default(),
    )?;
    let (tenant, database, role) = engine
      .seed("acme", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let identity = session_identity(&tenant, &database, &role);
    let engine = Rc::new(engine);

    let mut session =
      SessionHandle::<MockTiKvClient>::new(Rc::clone(&engine), identity.clone(), true);
    let out = session.execute("SELECT 1 AS one").await.map_err(pg_err)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));

    let opener: TikvOpener<MockTiKvClient, MockCdcFeed, MockCluster> =
      TikvOpener::with_gc(Rc::clone(&engine), Rc::new(cluster.clone()));
    let opened = opener.open_session(&identity, true).await.map_err(pg_err)?;
    assert_eq!(opened.auth().role_name.as_str(), "root");
    let repl = opener.open_repl(&identity).await.map_err(pg_err)?;
    drop(repl);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn facade_exports_generic_engine_handles() {
  let _: Option<EmbedSqlSession<MockTiKvClient>> = None;
  let _: Option<PgTenantAuth<MockTiKvClient>> = None;
  let _: Option<EmbedReplBackend<MockTiKvClient>> = None;
  let _: Option<AnyDbInstance<MockTiKvClient, GrpcFeed>> = None;
}
