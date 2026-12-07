//! System views, `SHOW`, session variables and account privileges.

use anydb_base::RoleScope;
use anydb_mariadb_proto::{AuthPlugin, ErrPacket};
use anydb_mariadb_server::MariaDbAuth;
use anydb_mariadb_sysview::RELATION_LI;

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{Identity, PASSWORD, snapshot_for},
};

/// Builds one login option.
fn opt(user: &'static str, tenant: &'static str, db: &'static str) -> LoginOpt<'static> {
  LoginOpt {
    user,
    db,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some(tenant),
    is_tls: false,
  }
}

/// Native errno of one error frame list.
fn errno(frame_li: &[Vec<u8>]) -> Option<u16> {
  frame_li
    .first()
    .filter(|frame| frame.first() == Some(&0xff))
    .map(|frame| ErrPacket::decode(frame).expect("error packet").code)
}

/// Text of the first column of every row.
fn first_col(frame_li: Vec<Vec<u8>>) -> Vec<String> {
  result_row(frame_li, false)
    .into_iter()
    .filter_map(|row| row.into_iter().next().flatten())
    .map(|raw| String::from_utf8_lossy(&raw).into_owned())
    .collect()
}

/// Text of one cell.
fn cell(frame_li: &[Vec<u8>], row: usize, col: usize) -> String {
  let row_li = result_row(frame_li.to_vec(), false);
  row_li
    .get(row)
    .and_then(|row| row.get(col))
    .and_then(|value| value.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Spawns the default database-scoped `alice` server.
async fn spawn_alice() -> (harness::ServerHandle, Client) {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login");
  (server, client)
}

#[hio::test]
async fn show_introspection_renders_catalog_rows() {
  let (server, mut client) = spawn_alice().await;
  client
    .query("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))")
    .await
    .expect("create table");

  assert!(
    first_col(client.query("SHOW TABLES").await.expect("tables")).contains(&String::from("users"))
  );
  assert!(
    first_col(client.query("SHOW FULL TABLES").await.expect("full tables"))
      .contains(&String::from("users"))
  );
  assert_eq!(
    first_col(
      client
        .query("SHOW COLUMNS FROM users")
        .await
        .expect("columns")
    ),
    vec![String::from("id"), String::from("name")]
  );
  assert_eq!(
    first_col(client.query("SHOW INDEX FROM users").await.expect("index")),
    vec![String::from("users")]
  );
  assert!(
    first_col(
      client
        .query("SHOW TABLE STATUS FROM appdb")
        .await
        .expect("status")
    )
    .contains(&String::from("users"))
  );
  let create = client
    .query("SHOW CREATE TABLE users")
    .await
    .expect("create table");
  assert!(cell(&create, 0, 1).contains("CREATE TABLE `users`"));
  let create_db = client
    .query("SHOW CREATE DATABASE appdb")
    .await
    .expect("create database");
  assert!(cell(&create_db, 0, 1).contains("CREATE DATABASE `appdb`"));
  assert!(
    first_col(client.query("SHOW DATABASES").await.expect("databases"))
      .contains(&String::from("appdb"))
  );
  assert_eq!(
    first_col(
      client
        .query("SHOW VARIABLES LIKE 'max_allowed_packet'")
        .await
        .expect("variables")
    )
    .len(),
    1
  );
  assert_eq!(
    first_col(
      client
        .query("SHOW STATUS LIKE 'Threads_connected'")
        .await
        .expect("status")
    )
    .len(),
    1
  );
  assert!(
    first_col(client.query("SHOW ENGINES").await.expect("engines"))
      .contains(&String::from("InnoDB"))
  );
  assert!(
    first_col(
      client
        .query("SHOW CHARACTER SET")
        .await
        .expect("character set")
    )
    .contains(&String::from("utf8mb4"))
  );
  assert!(
    first_col(client.query("SHOW COLLATION").await.expect("collation"))
      .contains(&String::from("utf8mb4_general_ci"))
  );
  assert_eq!(
    first_col(client.query("SHOW PROCESSLIST").await.expect("processlist")).len(),
    1
  );
  assert!(first_col(client.query("SHOW WARNINGS").await.expect("warnings")).is_empty());
  assert!(first_col(client.query("SHOW ERRORS").await.expect("errors")).is_empty());
  assert!(!first_col(client.query("SHOW GRANTS").await.expect("grants")).is_empty());
  server.stop.trigger();
}

#[hio::test]
async fn session_variables_answer_and_accept_assignment() {
  let (server, mut client) = spawn_alice().await;
  assert!(
    !cell(
      &client.query("SELECT @@version").await.expect("version"),
      0,
      0
    )
    .is_empty()
  );
  assert!(
    cell(
      &client.query("SELECT @@sql_mode").await.expect("sql mode"),
      0,
      0
    )
    .contains("STRICT_TRANS_TABLES")
  );
  client
    .query("SET sql_mode = 'ANSI_QUOTES'")
    .await
    .expect("set sql mode");
  assert_eq!(
    cell(
      &client.query("SELECT @@sql_mode").await.expect("sql mode"),
      0,
      0
    ),
    "ANSI_QUOTES"
  );
  client
    .query("SET autocommit = 0")
    .await
    .expect("set autocommit");
  assert_eq!(
    cell(
      &client
        .query("SELECT @@autocommit")
        .await
        .expect("autocommit"),
      0,
      0
    ),
    "OFF"
  );
  client
    .query("SET autocommit = 1")
    .await
    .expect("set autocommit");
  client
    .query("SET time_zone = '+00:00'")
    .await
    .expect("set time zone");
  assert_eq!(
    cell(
      &client.query("SELECT @@time_zone").await.expect("time zone"),
      0,
      0
    ),
    "+00:00"
  );
  client.query("SET NAMES utf8mb4").await.expect("set names");
  assert_eq!(
    cell(
      &client
        .query("SELECT @@character_set_client")
        .await
        .expect("charset"),
      0,
      0
    ),
    "utf8mb4"
  );
  client
    .query("SET max_execution_time = 123")
    .await
    .expect("set execution time");
  assert_eq!(
    cell(
      &client.query("SHOW max_execution_time").await.expect("show"),
      0,
      0
    ),
    "123"
  );
  client
    .query("SET tx_isolation = 'READ-COMMITTED'")
    .await
    .expect("set isolation");
  assert_eq!(
    cell(
      &client
        .query("SELECT @@transaction_isolation")
        .await
        .expect("isolation"),
      0,
      0
    ),
    "READ-COMMITTED"
  );
  server.stop.trigger();
}

#[hio::test]
async fn information_schema_queries_see_the_tenant_catalog() {
  let (server, mut client) = spawn_alice().await;
  client
    .query("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20), UNIQUE KEY uniq_name (name))")
    .await
    .expect("create table");

  assert!(
    first_col(
      client
        .query(
          "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = 'appdb' ORDER BY table_name"
        )
        .await
        .expect("tables")
    )
    .contains(&String::from("users"))
  );
  assert_eq!(
    first_col(
      client
        .query(
          "SELECT column_name FROM information_schema.columns \
           WHERE table_name = 'users' ORDER BY ordinal_position"
        )
        .await
        .expect("columns")
    ),
    vec![String::from("id"), String::from("name")]
  );
  assert_eq!(
    cell(
      &client
        .query(
          "SELECT index_name FROM information_schema.statistics \
           WHERE table_name = 'users' AND index_name = 'PRIMARY'"
        )
        .await
        .expect("statistics"),
      0,
      0
    ),
    "PRIMARY"
  );
  assert_eq!(
    first_col(
      client
        .query(
          "SELECT c.column_name FROM information_schema.columns AS c \
           WHERE c.table_name = 'users' ORDER BY c.ordinal_position LIMIT 1"
        )
        .await
        .expect("limit")
    ),
    vec![String::from("id")]
  );
  assert!(
    first_col(
      client
        .query("SELECT schema_name FROM information_schema.schemata")
        .await
        .expect("schemata")
    )
    .contains(&String::from("appdb"))
  );
  assert!(
    !first_col(
      client
        .query("SELECT privilege_type FROM information_schema.user_privileges")
        .await
        .expect("user privileges")
    )
    .is_empty()
  );
  assert_eq!(
    cell(
      &client
        .query("SELECT engine FROM information_schema.engines WHERE engine = 'InnoDB'")
        .await
        .expect("engines"),
      0,
      0
    ),
    "InnoDB"
  );
  assert_eq!(
    cell(
      &client
        .query(
          "SELECT collation_name FROM information_schema.collations \
           WHERE collation_name = 'utf8mb4_general_ci'"
        )
        .await
        .expect("collation"),
      0,
      0
    ),
    "utf8mb4_general_ci"
  );
  assert!(
    !cell(
      &client
        .query(
          "SELECT variable_value FROM performance_schema.session_variables \
         WHERE variable_name = 'version'"
        )
        .await
        .expect("session variables"),
      0,
      0
    )
    .is_empty()
  );
  assert_eq!(
    first_col(
      client
        .query("SELECT user FROM mysql.user")
        .await
        .expect("mysql user")
    ),
    vec![String::from("alice")]
  );
  assert!(
    !first_col(
      client
        .query(
          "SELECT t.table_name FROM information_schema.tables t \
         JOIN information_schema.columns c \
           ON t.table_schema = c.table_schema AND t.table_name = c.table_name \
         WHERE t.table_schema = 'appdb' AND t.table_name = 'users'"
        )
        .await
        .expect("join")
    )
    .is_empty()
  );
  assert_eq!(
    first_col(
      client
        .query("SELECT tenant_id FROM information_schema.anydb_database_usage")
        .await
        .expect("usage")
    )
    .len(),
    1
  );
  server.stop.trigger();
}

#[hio::test]
async fn every_virtual_relation_renders_its_columns() {
  let (server, mut client) = spawn_alice().await;
  client
    .query("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20), UNIQUE KEY uniq_name (name))")
    .await
    .expect("create table");
  for relation in RELATION_LI {
    let sql = format!("SELECT * FROM {}.{}", relation.schema, relation.name);
    let frame_li = client.query(&sql).await.expect("select");
    assert!(
      frame_li
        .first()
        .is_none_or(|frame| frame.first() != Some(&0xff)),
      "{sql} failed"
    );
  }
  server.stop.trigger();
}

#[hio::test]
async fn grants_require_admin_and_stay_inside_one_tenant() {
  let (server, mut client) = spawn_alice().await;
  assert_eq!(
    errno(
      &client
        .query("CREATE USER 'bob'@'%' IDENTIFIED BY 'pw'")
        .await
        .expect("create user")
    ),
    Some(1142)
  );
  server.stop.trigger();

  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = MariaDbAuth::local(8).expect("auth");
  auth.install_snapshot(snapshot_for(
    &identity,
    1,
    "acme",
    "alice",
    7,
    RoleScope::TenantAdmin,
  ));
  auth.install_snapshot(snapshot_for(
    &identity,
    2,
    "beta",
    "bob",
    8,
    RoleScope::DatabaseScoped,
  ));
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut admin = Client::dial(server.addr).await.expect("dial admin");
  admin
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login admin");
  assert_eq!(
    admin
      .query("CREATE USER 'shared'@'%' IDENTIFIED BY 'pw'")
      .await
      .expect("create shared")[0][0],
    0x00
  );
  assert_eq!(
    admin
      .query("GRANT SELECT ON appdb.* TO 'shared'@'%'")
      .await
      .expect("grant")[0][0],
    0x00
  );
  let grants = first_col(
    admin
      .query("SHOW GRANTS FOR 'shared'@'%'")
      .await
      .expect("show grants"),
  );
  assert!(
    grants
      .iter()
      .any(|sql| sql.contains("GRANT SELECT ON `appdb`.*"))
  );
  assert_eq!(
    errno(
      &admin
        .query("SHOW GRANTS FOR 'shared'@'localhost'")
        .await
        .expect("wrong host")
    ),
    Some(1141)
  );
  assert_eq!(
    admin
      .query("ALTER USER 'shared'@'%' IDENTIFIED BY 'pw2'")
      .await
      .expect("alter user")[0][0],
    0x00
  );
  assert_eq!(
    admin.query("FLUSH PRIVILEGES").await.expect("flush")[0][0],
    0x00
  );
  assert_eq!(
    admin
      .query("REVOKE SELECT ON appdb.* FROM 'shared'@'%'")
      .await
      .expect("revoke")[0][0],
    0x00
  );
  assert!(
    !first_col(
      admin
        .query("SHOW GRANTS FOR 'shared'@'%'")
        .await
        .expect("show grants after revoke")
    )
    .iter()
    .any(|sql| sql.contains("GRANT SELECT ON `appdb`.*"))
  );
  assert_eq!(
    admin
      .query("DROP USER IF EXISTS 'shared'@'%'")
      .await
      .expect("drop user")[0][0],
    0x00
  );
  assert_eq!(
    errno(
      &admin
        .query("SHOW GRANTS FOR 'shared'@'%'")
        .await
        .expect("show grants after drop")
    ),
    Some(1141)
  );

  let mut tenant = Client::dial(server.addr).await.expect("dial tenant");
  tenant
    .login(&identity, &opt("bob", "beta", "betadb"))
    .await
    .expect("login tenant");
  assert_eq!(
    errno(
      &tenant
        .query("SHOW GRANTS FOR 'shared'@'%'")
        .await
        .expect("cross tenant grants")
    ),
    Some(1142)
  );
  assert_eq!(
    first_col(
      tenant
        .query("SELECT user FROM mysql.user")
        .await
        .expect("users")
    ),
    vec![String::from("bob")]
  );
  assert_eq!(
    errno(
      &tenant
        .query("CREATE USER 'mallory'@'%'")
        .await
        .expect("create user")
    ),
    Some(1142)
  );
  server.stop.trigger();
}
