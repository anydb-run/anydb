//! R14 end-to-end static-table regressions over a real PostgreSQL wire server.
//!
//! The suite covers three gaps left open by the R14 acceptance audit:
//! - an abrupt TCP disconnect inside an explicit transaction rolls back;
//! - a retained-storage restart keeps committed data rows and discards uncommitted ones;
//! - SQL SERIALIZABLE predicate write skew reports `40001`, and static-table writes
//!   are rejected with `42501`.

#![cfg(feature = "role-sql")]

mod support;

use core::time::Duration;
use std::{error, net::SocketAddr, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_cli::{
  cfg::SslMode,
  error::Error as CliError,
  wire::{ClientCfg, PgClient},
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgModule, PgOrgAuth, SharedEngineCfg};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::{Listener, ServerCfg};
use anydb_tenant::TenantPlane;
use hio::{JoinHandle, Runtime, current_net_core, spawn_local};
use hio_conn::TlsMode;
use hio_exec::{sleep, timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Organization seeded on every test node.
const ORG: &str = "r14_regress_org";
/// Database seeded on every test node.
const DATABASE: &str = "r14_regress_db";
/// Superuser login role seeded on every test node.
const ROLE: &str = "r14_regress_admin";
/// Login password of [`ROLE`].
const PASSWORD: &str = "r14-regress-secret";
/// Data keyspace name of the split test node.
const DATA_KEYSPACE: &str = "r14_regress_data";
/// Control-plane keyspace name of the split test node.
const SYS_KEYSPACE: &str = "r14_regress_sys";

/// One running wire node over a retained storage cluster.
struct Node {
  /// PostgreSQL wire listener address.
  addr: SocketAddr,
  /// Listener shutdown latch.
  stop: Shutdown,
  /// Server task join handle.
  task: Option<JoinHandle<()>>,
}

impl Node {
  /// Stops the node and waits for its server task to finish.
  async fn shutdown(mut self) -> TestResult {
    self.stop.trigger();
    if let Some(mut task) = self.task.take() {
      match timeout(Duration::from_secs(5), &mut task).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err(format!("server task join failed: {err}").into()),
        Err(_) => {
          task.cancel();
          let _ = timeout(Duration::from_millis(200), &mut task).await;
          return Err("server task did not stop within the deadline".into());
        }
      }
    }
    Ok(())
  }
}

/// Builds one split-backend engine over the cluster's retained keyspaces.
fn build_engine(
  cluster: &MockKvCluster,
  data_name: &str,
  sys_name: &str,
) -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let cfg = AnyDbConfig {
    shared: SharedEngineCfg {
      keyspace: data_name.to_owned(),
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  };
  let data_ks = cluster.register_keyspace(data_name)?;
  let sys_ks = cluster.register_keyspace(sys_name)?;
  let data_client = cluster.scoped(data_ks.clone());
  let sys_client = cluster.scoped(sys_ks.clone());
  let plane = Rc::new(TenantPlane::new(sys_client.clone())?);
  let engine = Rc::new(EngineCtx::from_backends_with_keyspace_and_plane(
    data_client,
    data_ks,
    sys_client,
    sys_ks,
    plane,
    &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  Ok(engine)
}

/// Seeds the organization, database, and superuser login role with one password verifier.
async fn seed_node(
  engine: &support::MockEngine,
  org: &str,
  db: &str,
  role_name: &str,
  password: &str,
) -> Result<u64, Box<dyn error::Error>> {
  let (tenant, _database, mut role) = engine
    .seed(org, db, role_name, TimeoutCeiling::default())
    .await?;
  let secret = ServerSecret::from_password(password.as_bytes(), b"r14-regress-salt", 4096)?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine.alter_role(&role).await?;
  Ok(tenant.tenant_id)
}

/// Starts one PostgreSQL wire server over an initialized engine.
fn start_node(
  engine: Rc<support::MockEngine>,
  cluster: MockKvCluster,
  org: &str,
) -> Result<Node, Box<dyn error::Error>> {
  let server_cfg = ServerCfg {
    tls_mode: TlsMode::Disabled,
    node_id: 1,
    shutdown_grace: Duration::from_millis(20),
    ..ServerCfg::default()
  };
  let net_cfg = server_cfg.listener_cfg(NetCfg::default());
  let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg)?;
  let addr = listener.tcp_addr()?;
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org));
  let server = support::MockServer::new(server_cfg, auth, None, support::hook(Rc::clone(&engine)))
    .map_err(|err| err.to_string())?;
  let opener = support::opener(Rc::clone(&engine), cluster);
  let task = spawn_local(async move {
    let _ = server.run(listener, server_stop, opener).await;
  });
  Ok(Node {
    addr,
    stop,
    task: Some(task),
  })
}

/// Opens one authenticated PostgreSQL wire connection.
async fn connect(addr: SocketAddr, org: &str, db: &str) -> Result<PgClient, CliError> {
  let cfg = ClientCfg {
    host: String::from("127.0.0.1"),
    port: addr.port(),
    user: String::from(ROLE),
    password: String::from(PASSWORD),
    database: Some(String::from(db)),
    org: Some(String::from(org)),
    keyspace: None,
    application_name: String::from("r14-regress"),
    ssl: SslMode::Disable,
  };
  PgClient::connect(&cfg).await
}

/// Executes one statement and discards its result.
async fn exec(client: &mut PgClient, sql: &str) -> TestResult {
  client
    .execute(sql)
    .await
    .map_err(|err| format!("sql `{sql}` failed: {err}"))?;
  Ok(())
}

/// Runs one query and renders every cell as text.
async fn query_rows(
  client: &mut PgClient,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let set = client
    .query(sql)
    .await
    .map_err(|err| format!("sql `{sql}` failed: {err}"))?;
  Ok(
    set
      .row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| cell.map(|raw| String::from_utf8_lossy(&raw).into_owned()))
          .collect()
      })
      .collect(),
  )
}

/// Runs one query and renders its first cell.
async fn scalar(client: &mut PgClient, sql: &str) -> Result<Option<String>, Box<dyn error::Error>> {
  let rows = query_rows(client, sql).await?;
  Ok(rows.first().and_then(|row| row.first().cloned()).flatten())
}

/// Returns the SQLSTATE carried by a PostgreSQL server error.
fn sqlstate(err: &CliError) -> Option<&str> {
  match err {
    CliError::Server(server) => Some(server.sqlstate.as_str()),
    _ => None,
  }
}

/// Requires one statement to fail with `expected` SQLSTATE.
async fn exec_denied(client: &mut PgClient, sql: &str, expected: &str) -> TestResult {
  match client.execute(sql).await {
    Ok(_) => Err(format!("sql `{sql}` must be rejected").into()),
    Err(err) => {
      assert_eq!(
        sqlstate(&err),
        Some(expected),
        "unexpected error for `{sql}`: {err}"
      );
      Ok(())
    }
  }
}

/// Formats one principal static-table insert for the seeded tenant.
fn principal_insert(user_id: u64, tenant_id: u64, name: &str) -> String {
  format!(
    "INSERT INTO anydb.db_user \
     (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
     VALUES ({user_id}, {tenant_id}, '{name}', 0, false, false, 1, 1)"
  )
}

#[test]
fn r14_abrupt_tcp_disconnect_rolls_back_uncommitted_writes() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let engine = build_engine(&cluster, DATA_KEYSPACE, SYS_KEYSPACE)?;
    let tenant_id = seed_node(&engine, ORG, DATABASE, ROLE, PASSWORD).await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let node = start_node(Rc::clone(&engine), cluster, ORG)?;

    let mut denied = connect(node.addr, ORG, DATABASE).await?;
    exec_denied(
      &mut denied,
      &principal_insert(9301, tenant_id, "r14_disconnect_denied"),
      "42501",
    )
    .await?;
    denied.close().await;

    let mut doomed = connect(node.addr, ORG, DATABASE).await?;
    exec(
      &mut doomed,
      "CREATE TABLE r14_state (id int8 PRIMARY KEY, name text)",
    )
    .await?;
    exec(&mut doomed, "BEGIN").await?;
    exec(
      &mut doomed,
      "INSERT INTO r14_state VALUES (9301, 'r14_disconnect_ghost')",
    )
    .await?;
    // The row is visible only inside its uncommitted transaction.
    assert_eq!(
      scalar(&mut doomed, "SELECT id FROM r14_state WHERE id = 9301")
        .await?
        .as_deref(),
      Some("9301")
    );
    // Drop the socket without Terminate or ROLLBACK to model an abrupt client crash.
    drop(doomed);

    let mut checker = connect(node.addr, ORG, DATABASE).await?;
    let mut released = false;
    for _ in 0..100 {
      if engine.tenant_plane().active_lease_cnt() == 1 {
        released = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      released,
      "an abrupt disconnect must release the crashed connection lease"
    );
    let leaked = query_rows(&mut checker, "SELECT id FROM r14_state WHERE id = 9301").await?;
    assert!(
      leaked.is_empty(),
      "uncommitted data write must be rolled back after disconnect: {leaked:?}"
    );
    assert!(
      query_rows(
        &mut checker,
        "SELECT db_user_id FROM anydb.db_user WHERE db_user_id = 9301"
      )
      .await?
      .is_empty(),
      "rejected static write must not leave a row"
    );
    // Reusing the same primary key proves no committed residue survived.
    exec(
      &mut checker,
      "INSERT INTO r14_state VALUES (9301, 'r14_disconnect_clean')",
    )
    .await?;
    assert_eq!(
      scalar(&mut checker, "SELECT name FROM r14_state WHERE id = 9301")
        .await?
        .as_deref(),
      Some("r14_disconnect_clean")
    );

    checker.close().await;
    node.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r14_restart_keeps_committed_rows_and_discards_uncommitted() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let engine1 = build_engine(&cluster, DATA_KEYSPACE, SYS_KEYSPACE)?;
    let tenant_id = seed_node(&engine1, ORG, DATABASE, ROLE, PASSWORD).await?;
    engine1.publish_node_lease(TimeoutBudget::empty()).await?;
    let node1 = start_node(Rc::clone(&engine1), cluster.clone(), ORG)?;

    let mut committed = connect(node1.addr, ORG, DATABASE).await?;
    exec(
      &mut committed,
      "CREATE TABLE r14_state (id int8 PRIMARY KEY, name text)",
    )
    .await?;
    exec(&mut committed, "BEGIN").await?;
    exec(
      &mut committed,
      "INSERT INTO r14_state VALUES (9401, 'r14_committed_row')",
    )
    .await?;
    exec(&mut committed, "COMMIT").await?;

    let mut pending = connect(node1.addr, ORG, DATABASE).await?;
    exec(&mut pending, "BEGIN").await?;
    exec(
      &mut pending,
      "INSERT INTO r14_state VALUES (9402, 'r14_uncommitted_row')",
    )
    .await?;
    assert_eq!(
      scalar(&mut pending, "SELECT id FROM r14_state WHERE id = 9402")
        .await?
        .as_deref(),
      Some("9402")
    );

    // Stop the node while the second transaction is still open.
    committed.close().await;
    node1.shutdown().await?;
    drop(pending);
    drop(engine1);

    // Rebuild a cold node over the same retained storage cluster and keyspaces.
    let engine2 = build_engine(&cluster, DATA_KEYSPACE, SYS_KEYSPACE)?;
    engine2.publish_node_lease(TimeoutBudget::empty()).await?;
    let node2 = start_node(Rc::clone(&engine2), cluster, ORG)?;

    let mut reader = connect(node2.addr, ORG, DATABASE).await?;
    assert_eq!(
      scalar(&mut reader, "SELECT name FROM r14_state WHERE id = 9401")
        .await?
        .as_deref(),
      Some("r14_committed_row")
    );
    let uncommitted = query_rows(&mut reader, "SELECT id FROM r14_state WHERE id = 9402").await?;
    assert!(
      uncommitted.is_empty(),
      "an uncommitted row must disappear on restart: {uncommitted:?}"
    );
    exec_denied(
      &mut reader,
      &principal_insert(9403, tenant_id, "r14_static_denied"),
      "42501",
    )
    .await?;
    // The abandoned key is writable after restart, proving no ghost row or lock remains.
    exec(
      &mut reader,
      "INSERT INTO r14_state VALUES (9402, 'r14_reused_row')",
    )
    .await?;
    assert_eq!(
      scalar(&mut reader, "SELECT name FROM r14_state WHERE id = 9402")
        .await?
        .as_deref(),
      Some("r14_reused_row")
    );

    reader.close().await;
    node2.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r14_serializable_predicate_write_skew_reports_40001() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let engine = build_engine(&cluster, DATA_KEYSPACE, SYS_KEYSPACE)?;
    let tenant_id = seed_node(&engine, ORG, DATABASE, ROLE, PASSWORD).await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let node = start_node(Rc::clone(&engine), cluster, ORG)?;

    let mut s1 = connect(node.addr, ORG, DATABASE).await?;
    exec_denied(
      &mut s1,
      &principal_insert(9500, tenant_id, "r14_static_denied"),
      "42501",
    )
    .await?;
    exec(
      &mut s1,
      "CREATE TABLE r14_skew (tenant_id int8, name text, PRIMARY KEY (tenant_id, name))",
    )
    .await?;
    let mut s2 = connect(node.addr, ORG, DATABASE).await?;
    let predicate = format!(
      "SELECT count(*) FROM r14_skew \
       WHERE tenant_id = {tenant_id} AND name LIKE 'r14_skew_%'"
    );
    exec(&mut s1, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    assert_eq!(scalar(&mut s1, &predicate).await?.as_deref(), Some("0"));
    exec(&mut s2, "BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    assert_eq!(scalar(&mut s2, &predicate).await?.as_deref(), Some("0"));
    // Both serializable transactions read the same predicate range and write
    // disjoint rows inside it: the second commit is a write skew.
    exec(
      &mut s1,
      &format!("INSERT INTO r14_skew VALUES ({tenant_id}, 'r14_skew_a')"),
    )
    .await?;
    exec(
      &mut s2,
      &format!("INSERT INTO r14_skew VALUES ({tenant_id}, 'r14_skew_b')"),
    )
    .await?;
    exec(&mut s1, "COMMIT").await?;
    let err = s2
      .execute("COMMIT")
      .await
      .err()
      .ok_or("expected the second serializable commit to fail")?;
    assert_eq!(
      sqlstate(&err),
      Some("40001"),
      "unexpected write-skew error: {err}"
    );
    let _ = s2.execute("ROLLBACK").await;

    assert_eq!(
      scalar(
        &mut s1,
        &format!(
          "SELECT count(*) FROM r14_skew \
           WHERE tenant_id = {tenant_id} AND name IN ('r14_skew_a', 'r14_skew_b')"
        )
      )
      .await?
      .as_deref(),
      Some("1")
    );
    s1.close().await;
    s2.close().await;
    node.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r14_static_write_denied_and_data_row_lock_commits() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let engine = build_engine(&cluster, DATA_KEYSPACE, SYS_KEYSPACE)?;
    let tenant_id = seed_node(&engine, ORG, DATABASE, ROLE, PASSWORD).await?;
    engine.publish_node_lease(TimeoutBudget::empty()).await?;
    let node = start_node(Rc::clone(&engine), cluster, ORG)?;

    let mut setup = connect(node.addr, ORG, DATABASE).await?;
    exec(&mut setup, "CREATE TABLE r14_lock_t (id int4 PRIMARY KEY)").await?;
    exec(&mut setup, "INSERT INTO r14_lock_t VALUES (1)").await?;
    setup.close().await;

    let mut writer = connect(node.addr, ORG, DATABASE).await?;
    exec_denied(
      &mut writer,
      &principal_insert(9601, tenant_id, "r14_lock_holder"),
      "42501",
    )
    .await?;
    exec(&mut writer, "BEGIN").await?;
    exec(
      &mut writer,
      "SELECT id FROM r14_lock_t WHERE id = 1 FOR UPDATE",
    )
    .await?;
    exec(&mut writer, "COMMIT").await?;

    let leaked = query_rows(
      &mut writer,
      "SELECT db_user_id FROM anydb.db_user WHERE db_user_id = 9601",
    )
    .await?;
    assert!(
      leaked.is_empty(),
      "a rejected static write must leave no static row: {leaked:?}"
    );
    assert_eq!(
      scalar(&mut writer, "SELECT id FROM r14_lock_t WHERE id = 1")
        .await?
        .as_deref(),
      Some("1")
    );
    writer.close().await;
    node.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
