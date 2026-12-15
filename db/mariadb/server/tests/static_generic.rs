//! Static generic instantiation over a concrete simulator client.
//!
//! The suite never names `KvBackend`: the engine, the auth plane, the listener
//! and the session are all built directly over `MockTiKvClient`, then real DDL
//! and DML statements run through the shared parser and executor.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_server::{
  MariaDbAuthPlane, MariaDbServer, MariaDbSession, MariaDbTenantStore, engine::MariaDbEngine,
  execute_sql,
};
use anydb_tenant::TiKvTenantStore;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds one session identity with administrative privileges.
fn identity() -> SessionIdentity {
  SessionIdentity {
    user_id: None,
    engine: EngineKind::MariaDb,
    tenant_id: TenantId::new(1),
    tenant_name: LocalHipStr::from("acme"),
    db_id: DatabaseId::new(1),
    db_name: LocalHipStr::from("appdb"),
    role_id: RoleId::new(7),
    role_name: LocalHipStr::from("root"),
    scope: RoleScope::TenantAdmin,
    is_superuser: true,
    can_replicate: false,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn static_generic_engine_runs_ddl_and_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let raw = cluster.add_keyspace("anydb").id.unwrap_or(1).max(1);
    let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
    let codec = KeyspaceCodec::new(keyspace_id, "anydb");
    let catalog_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let auto_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sys_client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let sys_store: MariaDbTenantStore<MockTiKvClient> = TiKvTenantStore::new(sys_client);
    let engine: MariaDbEngine<MockTiKvClient> =
      MariaDbEngine::try_from_backend(catalog_client, auto_client, sys_store)
        .expect("static generic engine");

    let tenant_store: MariaDbTenantStore<MockTiKvClient> =
      TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
    let auth =
      MariaDbAuthPlane::with_tikv_node(4, tenant_store, 1, 0).expect("static generic auth");
    let engine = Rc::new(engine);
    let server: MariaDbServer<MockTiKvClient> =
      MariaDbServer::from_shared(Rc::new(auth)).with_engine(Rc::clone(&engine));
    let _ = server.hook();

    let mut session: MariaDbSession<MockTiKvClient> =
      MariaDbSession::with_backend(identity(), 0, None);
    session.engine = Some(engine);
    session.set_database("appdb");
    let abort = AbortSource::new();

    execute_sql(
      &mut session,
      "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
      &abort.token(),
    )
    .await
    .expect("create table");

    let inserted = execute_sql(
      &mut session,
      "INSERT INTO t (id, v) VALUES (1, 20)",
      &abort.token(),
    )
    .await
    .expect("insert row");
    assert_eq!(inserted.affected_row_cnt, 1);

    let selected = execute_sql(&mut session, "SELECT v FROM t WHERE id = 1", &abort.token())
      .await
      .expect("select row");
    assert!(selected.has_row_set);
    assert_eq!(selected.row_li.len(), 1);
    assert_eq!(
      selected.row_li[0][0],
      Some(b"20".to_vec()),
      "unexpected row payload"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}
