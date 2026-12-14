//! Integration tests for idempotent MariaDB default-tenant and database bootstrap.

use std::rc::Rc;

use anydb_base::{AuthCredential, EngineKind, KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::{AuthPlugin, ColumnDefinition41};
use anydb_mariadb_server::{
  DEFAULT_MARIADB_DATABASE, DEFAULT_MARIADB_ROLE, MariaDbAuthPlane, MariaDbBootstrapReq,
  MariaDbServer, bootstrap_default_mariadb, engine::MariaDbEngine, ensure_default_database,
  mysql_native_credential,
};
use anydb_net::Shutdown;
use anydb_tenant::{DEFAULT_TENANT, TenantLoader, TiKvTenantStore};

use super::super::support::{
  client::{Client, LoginOpt},
  harness::{active_cfg, spawn_server},
  snapshot::Identity,
};

fn request<'a>(
  tenant_name: &'a str,
  keyspace_id: KeyspaceId,
  password: &'a str,
) -> MariaDbBootstrapReq<'a> {
  MariaDbBootstrapReq {
    tenant_name,
    keyspace_id,
    role_name: DEFAULT_MARIADB_ROLE,
    password,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[hio::test]
async fn bootstrap_default_mariadb_seeds_once_and_never_overwrites_existing_role() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");

  bootstrap_default_mariadb(
    &store,
    &request(DEFAULT_TENANT, keyspace_id, "secret"),
    &Shutdown::new(),
  )
  .await
  .expect("initial bootstrap");

  // Re-running with a different password must keep the persisted verifier intact.
  bootstrap_default_mariadb(
    &store,
    &request(DEFAULT_TENANT, keyspace_id, "override"),
    &Shutdown::new(),
  )
  .await
  .expect("idempotent retry");

  let snapshot = store
    .load_by_name(DEFAULT_TENANT, TimeoutBudget::empty())
    .await
    .expect("load default tenant")
    .expect("default tenant must exist");
  let role = snapshot
    .role_li
    .iter()
    .find(|role| role.engine == EngineKind::MariaDb && role.name.as_str() == DEFAULT_MARIADB_ROLE)
    .expect("default MariaDB role must exist");
  assert_eq!(role.credential, mysql_native_credential("secret"));
}

#[hio::test]
async fn bootstrap_rejects_empty_password() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let store = TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");

  let err = bootstrap_default_mariadb(
    &store,
    &request(DEFAULT_TENANT, keyspace_id, ""),
    &Shutdown::new(),
  )
  .await
  .expect_err("empty password must be rejected");
  assert_eq!(err.diag().errno, 1045);
}

#[hio::test]
async fn bootstrapped_listener_accepts_wire_login_without_tenant_hint() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let keyspace_id = codec.id();
  let client = || MockTiKvClient::new(cluster.clone(), codec.clone());
  let store = TiKvTenantStore::new(client());
  let stop = Shutdown::new();

  let tenant_id = bootstrap_default_mariadb(
    &store,
    &request(DEFAULT_TENANT, keyspace_id, "pw-maria"),
    &stop,
  )
  .await
  .expect("bootstrap tenant");

  let engine =
    Rc::new(MariaDbEngine::try_from_backend(client(), client(), store.clone()).expect("engine"));
  ensure_default_database(&engine, tenant_id, DEFAULT_MARIADB_DATABASE, &stop)
    .await
    .expect("bootstrap database");
  // Second pass must remain idempotent.
  ensure_default_database(&engine, tenant_id, DEFAULT_MARIADB_DATABASE, &stop)
    .await
    .expect("idempotent database");

  let auth = Rc::new(MariaDbAuthPlane::with_tikv_node(8, store, 1, 0).expect("auth plane"));
  let server = MariaDbServer::from_shared(auth)
    .with_engine(engine)
    .with_default_tenant(DEFAULT_TENANT);
  let handle = spawn_server(server, active_cfg()).expect("spawn listener");

  let mut wire = Client::dial(handle.addr).await.expect("dial");
  let identity = Identity {
    credential: AuthCredential::None,
    plugin: AuthPlugin::MysqlNativePassword,
    signer: None,
  };
  let opt = LoginOpt {
    user: DEFAULT_MARIADB_ROLE,
    db: DEFAULT_MARIADB_DATABASE,
    password: "pw-maria",
    claim: Some(AuthPlugin::MysqlNativePassword),
    claim_name: None,
    tenant_attr: None,
    is_tls: false,
  };
  assert_eq!(wire.login(&identity, &opt).await.expect("login"), None);

  let row_li = wire
    .query_row("SHOW DATABASES")
    .await
    .expect("SHOW DATABASES");
  let db_name_li: Vec<String> = row_li
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .map(|raw| String::from_utf8_lossy(&raw).into_owned())
    .collect();
  assert!(
    db_name_li
      .iter()
      .any(|name| name == DEFAULT_MARIADB_DATABASE),
    "expected default database in {db_name_li:?}"
  );

  // Check phpMyAdmin-style post-connect statements and column metadata.
  let set_names = wire
    .query("SET NAMES 'utf8' COLLATE 'utf8_general_ci'")
    .await
    .expect("SET NAMES");
  assert_eq!(set_names[0].first(), Some(&0x00));
  let set_locale = wire
    .query("SET lc_messages = 'zh_CN'")
    .await
    .expect("SET lc_messages");
  assert_eq!(set_locale[0].first(), Some(&0x00));

  let version_frame_li = wire
    .query("SELECT @@version, @@version_comment")
    .await
    .expect("SELECT version");
  let col_name_li: Vec<String> = version_frame_li[1..=2]
    .iter()
    .map(|frame| {
      let col = ColumnDefinition41::decode(frame).expect("column definition");
      String::from_utf8_lossy(col.name).into_owned()
    })
    .collect();
  assert_eq!(col_name_li, vec!["@@version", "@@version_comment"]);

  let user_row_li = wire
    .query_row("SELECT USER(), CURRENT_USER()")
    .await
    .expect("SELECT USER");
  let user_li: Vec<String> = user_row_li[0]
    .iter()
    .map(|cell| String::from_utf8_lossy(cell.as_deref().unwrap_or_default()).into_owned())
    .collect();
  assert_eq!(user_li, vec!["anydb@127.0.0.1", "anydb@127.0.0.1"]);

  // Queries against qualified system schemas must succeed even before selecting
  // a session database, and must render grouped `BINARY` + `CAST` strings verbatim.
  let mut no_db_wire = Client::dial(handle.addr).await.expect("dial");
  let no_db_opt = LoginOpt { db: "", ..opt };
  assert_eq!(
    no_db_wire
      .login(&identity, &no_db_opt)
      .await
      .expect("login"),
    None
  );
  let charset_rows = no_db_wire
    .query_row("SELECT CHARACTER_SET_NAME FROM information_schema.CHARACTER_SETS")
    .await
    .expect("no-db CHARACTER_SETS");
  assert!(!charset_rows.is_empty());
  let super_rows = no_db_wire
    .query_row("SELECT 1 FROM mysql.user LIMIT 1")
    .await
    .expect("no-db mysql.user");
  assert_eq!(super_rows.len(), 1);
  let grouped_dbs = no_db_wire
    .query_row(
      "SELECT *, CAST(BIN_NAME AS CHAR CHARACTER SET utf8) AS SCHEMA_NAME \
       FROM (SELECT BINARY s.SCHEMA_NAME AS BIN_NAME, s.DEFAULT_COLLATION_NAME \
             FROM information_schema.SCHEMATA s \
             GROUP BY BINARY s.SCHEMA_NAME, s.DEFAULT_COLLATION_NAME \
             ORDER BY BINARY SCHEMA_NAME ASC) a",
    )
    .await
    .expect("grouped schemata");
  let grouped_name_li: Vec<String> = grouped_dbs
    .iter()
    .map(|row| String::from_utf8_lossy(row[2].as_deref().unwrap_or_default()).into_owned())
    .collect();
  assert!(
    grouped_name_li
      .iter()
      .any(|name| name == DEFAULT_MARIADB_DATABASE),
    "expected {DEFAULT_MARIADB_DATABASE} in {grouped_name_li:?}"
  );

  for sql in [
    "SELECT CASE WHEN 1=1 THEN 'yes' ELSE 'no' END, 2 IN (1, 2, 3), IFNULL(NULL, 'ok'), IF(1=2, 'a', 'b'), DATE_FORMAT('2026-03-14 09:05:07', '%Y-%m-%d %H:%i:%s')",
    "SELECT SRS_ID FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'anydb'",
    "SELECT LAST_ALTERED, CREATED, DTD_IDENTIFIER FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'anydb'",
    "SELECT CREATED FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'anydb'",
    "SELECT PARAMETER_NAME FROM information_schema.PARAMETERS WHERE SPECIFIC_SCHEMA = 'anydb'",
    "SELECT EVENT_NAME FROM information_schema.EVENTS WHERE EVENT_SCHEMA = 'anydb'",
    "SELECT FULL_COLLATION_NAME, CHARACTER_SET_NAME FROM information_schema.COLLATION_CHARACTER_SET_APPLICABILITY",
    "SELECT *, IF(`Password` = _latin1 '', 'N', 'Y') AS 'Password' FROM `mysql`.`user` ORDER BY `User` ASC, `Host` ASC",
    "SELECT * FROM information_schema.PLUGINS ORDER BY PLUGIN_TYPE, PLUGIN_NAME",
    "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'mysql'",
    "SELECT KEY_COLUMN_USAGE.CONSTRAINT_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE KEY_COLUMN_USAGE.CONSTRAINT_SCHEMA = 'anydb'",
    "SELECT REFERENTIAL_CONSTRAINTS.TABLE_NAME FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE REFERENTIAL_CONSTRAINTS.CONSTRAINT_SCHEMA = 'anydb'",
    "SHOW VARIABLES LIKE 'version_compile_%'",
    "SHOW VARIABLES LIKE 'query_cache_%'",
    "SHOW STATUS LIKE 'Qcache_%'",
    "SHOW TABLE STATUS FROM mysql",
    "SHOW GLOBAL STATUS",
    "SHOW PROCEDURE STATUS WHERE Db = 'anydb'",
    "SHOW FUNCTION STATUS WHERE Db = 'anydb'",
    "SHOW EVENTS FROM anydb",
  ] {
    let rows = wire
      .query_row(sql)
      .await
      .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    if sql.starts_with("SELECT CASE") {
      let vals: Vec<String> = rows[0]
        .iter()
        .map(|cell| String::from_utf8_lossy(cell.as_deref().unwrap_or_default()).into_owned())
        .collect();
      assert_eq!(vals, vec!["yes", "1", "ok", "b", "2026-03-14 09:05:07"]);
    }
    if sql == "SHOW VARIABLES LIKE 'query_cache_%'" {
      assert_eq!(rows.len(), 3, "expected 3 query_cache vars: {rows:?}");
    }
    if sql == "SHOW STATUS LIKE 'Qcache_%'" {
      assert_eq!(rows.len(), 6, "expected 6 Qcache status rows: {rows:?}");
    }
    if sql == "SHOW GLOBAL STATUS" {
      let mut uptime = 0_u64;
      let mut questions = 0_u64;
      for row in &rows {
        let name = String::from_utf8_lossy(row[0].as_deref().unwrap_or_default());
        let val = String::from_utf8_lossy(row[1].as_deref().unwrap_or_default());
        if name == "Uptime" {
          uptime = val.parse().unwrap_or(0);
        } else if name == "Questions" {
          questions = val.parse().unwrap_or(0);
        }
      }
      assert!(uptime >= 1, "expected Uptime >= 1, got {uptime}");
      assert!(questions >= 1, "expected Questions >= 1, got {questions}");
    }
  }

  no_db_wire.query("USE mysql").await.expect("use mysql");
  let mysql_user = no_db_wire
    .query_row("SELECT User FROM user")
    .await
    .expect("select user inside USE mysql");
  assert!(!mysql_user.is_empty());
  let show_dbs = no_db_wire
    .query_row("SHOW DATABASES")
    .await
    .expect("SHOW DATABASES");
  let db_name_li: Vec<String> = show_dbs
    .iter()
    .map(|row| String::from_utf8_lossy(row[0].as_deref().unwrap_or_default()).into_owned())
    .collect();
  let mut unique = db_name_li.clone();
  unique.sort();
  unique.dedup();
  assert_eq!(
    db_name_li.len(),
    unique.len(),
    "duplicate databases in SHOW DATABASES: {db_name_li:?}"
  );

  handle.stop.trigger();
}
