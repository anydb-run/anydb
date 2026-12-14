//! Host wildcard, least-privilege and `SHOW` filtering tests.

use anydb_base::RoleScope;
use anydb_mariadb_proto::{AuthPlugin, ErrPacket};

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{Identity, PASSWORD},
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

/// Spawns a tenant with an administrative and a least-privilege login.
async fn spawn_with_shared() -> (harness::ServerHandle, Client, Client) {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_roles(
    &identity,
    &[
      ("alice", 7, RoleScope::TenantAdmin),
      ("shared", 8, RoleScope::DatabaseScoped),
      ("ghost", 10, RoleScope::DatabaseScoped),
      ("bob", 11, RoleScope::TenantAdmin),
    ],
  );
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut admin = Client::dial(server.addr).await.expect("dial admin");
  admin
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login admin");
  admin
    .query("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20))")
    .await
    .expect("create table");
  admin
    .query("CREATE DATABASE otherdb")
    .await
    .expect("create other database");
  admin
    .query("CREATE USER 'shared'@'%' IDENTIFIED BY 'secret'")
    .await
    .expect("create shared");
  admin
    .query("GRANT SELECT ON appdb.users TO 'shared'@'%'")
    .await
    .expect("grant table select");
  // No `CREATE USER`: MariaDB creates the account implicitly on `GRANT`.
  admin
    .query("GRANT SELECT ON appdb.* TO 'ghost'@'%'")
    .await
    .expect("grant ghost");
  // A second administrator whose account is stored only as `'bob'@'%'`.
  admin
    .query("CREATE USER 'bob'@'%' IDENTIFIED BY 'secret'")
    .await
    .expect("create bob");
  admin
    .query("GRANT ALL ON *.* TO 'bob'@'%'")
    .await
    .expect("grant bob");
  let mut shared = Client::dial(server.addr).await.expect("dial shared");
  shared
    .login(&identity, &opt("shared", "acme", "appdb"))
    .await
    .expect("login shared");
  (server, admin, shared)
}

#[hio::test]
async fn host_wildcards_and_table_grants_limit_privileges() {
  let (server, mut admin, mut shared) = spawn_with_shared().await;

  assert_eq!(
    errno(&shared.query("SELECT * FROM users").await.expect("select")),
    None
  );
  assert_eq!(
    errno(
      &shared
        .query("SELECT * FROM appdb.users")
        .await
        .expect("qualified select")
    ),
    None
  );
  assert_eq!(
    errno(
      &shared
        .query("SELECT * FROM otherdb.secret")
        .await
        .expect("cross database select")
    ),
    Some(1142)
  );
  for sql in [
    "INSERT INTO users (id) VALUES (1)",
    "UPDATE users SET name = 'x'",
    "DELETE FROM users",
    "CREATE TABLE intruder (id INT)",
    "DROP TABLE users",
    "TRUNCATE TABLE users",
    "CREATE DATABASE rogue",
    "DROP DATABASE appdb",
    "CREATE TABLE otherdb.intruder (id INT)",
    "DROP TABLE otherdb.intruder",
    "FLUSH PRIVILEGES",
    "GRANT SELECT ON appdb.* TO 'shared'@'%'",
    "ALTER USER 'shared'@'%' IDENTIFIED BY 'other'",
    "DROP USER 'shared'@'%'",
  ] {
    assert_eq!(
      errno(&shared.query(sql).await.expect("denied statement")),
      Some(1142),
      "{sql}"
    );
  }

  assert_eq!(
    first_col(
      shared
        .query("SELECT user FROM mysql.user")
        .await
        .expect("users")
    ),
    vec![String::from("shared")]
  );
  let grant_li = first_col(shared.query("SHOW GRANTS").await.expect("grants"));
  assert!(
    grant_li
      .iter()
      .any(|sql| sql.contains("GRANT SELECT ON `appdb`.`users`"))
  );

  assert!(
    !first_col(
      shared
        .query("SHOW TABLES FROM appdb")
        .await
        .expect("tables")
    )
    .is_empty()
  );
  assert_eq!(
    errno(
      &shared
        .query("SHOW TABLES FROM otherdb")
        .await
        .expect("hidden tables")
    ),
    Some(1142)
  );

  // A grant-only account becomes visible once it logs in, without gaining an
  // implicit `ALL`.
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let mut ghost = Client::dial(server.addr).await.expect("dial ghost");
  ghost
    .login(&identity, &opt("ghost", "acme", "appdb"))
    .await
    .expect("login ghost");
  assert_eq!(
    errno(&ghost.query("SELECT * FROM users").await.expect("select")),
    None
  );
  assert_eq!(
    errno(
      &ghost
        .query("INSERT INTO users (id) VALUES (2)")
        .await
        .expect("insert")
    ),
    Some(1142)
  );
  let ghost_grant_li = first_col(
    admin
      .query("SHOW GRANTS FOR 'ghost'@'%'")
      .await
      .expect("ghost grants"),
  );
  assert!(
    ghost_grant_li
      .iter()
      .any(|sql| sql.contains("GRANT SELECT ON `appdb`.*"))
  );
  assert!(
    first_col(
      admin
        .query("SELECT user FROM mysql.user")
        .await
        .expect("users")
    )
    .contains(&String::from("ghost"))
  );

  // An administrator whose account is stored under a wildcard host can still
  // inspect its own grants without a `FOR` clause.
  let mut bob = Client::dial(server.addr).await.expect("dial bob");
  bob
    .login(&identity, &opt("bob", "acme", "appdb"))
    .await
    .expect("login bob");
  assert!(
    first_col(bob.query("SHOW GRANTS").await.expect("bob grants"))
      .iter()
      .any(|sql| sql.contains("GRANT ALL PRIVILEGES ON *.*"))
  );

  // The administrator still holds global `ALL`.
  assert_eq!(
    admin
      .query("DROP DATABASE otherdb")
      .await
      .expect("admin drop")[0][0],
    0x00
  );
  server.stop.trigger();
}

#[hio::test]
async fn qualified_ddl_rejects_an_unknown_database() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login");

  assert_eq!(
    errno(
      &client
        .query("CREATE TABLE ghost.t (id INT)")
        .await
        .expect("create in unknown database")
    ),
    Some(1049)
  );
  assert_eq!(
    errno(
      &client
        .query("DROP TABLE IF EXISTS ghost.t")
        .await
        .expect("drop in unknown database")
    ),
    Some(1049)
  );
  assert!(
    !first_col(client.query("SHOW DATABASES").await.expect("databases"))
      .contains(&String::from("ghost"))
  );
  server.stop.trigger();
}

#[hio::test]
async fn qualified_ddl_targets_the_named_database() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login");

  assert_eq!(
    client
      .query("CREATE DATABASE otherdb")
      .await
      .expect("create database")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("CREATE TABLE otherdb.created (id INT)")
      .await
      .expect("create qualified table")[0][0],
    0x00
  );
  assert!(
    first_col(
      client
        .query("SHOW TABLES FROM otherdb")
        .await
        .expect("other tables")
    )
    .contains(&String::from("created"))
  );
  assert!(
    !first_col(
      client
        .query("SHOW TABLES FROM appdb")
        .await
        .expect("app tables")
    )
    .contains(&String::from("created"))
  );
  assert_eq!(
    client
      .query("DROP TABLE otherdb.created")
      .await
      .expect("drop qualified table")[0][0],
    0x00
  );
  assert!(
    !first_col(
      client
        .query("SHOW TABLES FROM otherdb")
        .await
        .expect("other tables after drop")
    )
    .contains(&String::from("created"))
  );
  server.stop.trigger();
}

#[hio::test]
async fn cidr_host_patterns_match_the_real_peer_address() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_roles(
    &identity,
    &[
      ("alice", 7, RoleScope::TenantAdmin),
      ("cidr", 9, RoleScope::DatabaseScoped),
    ],
  );
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut admin = Client::dial(server.addr).await.expect("dial admin");
  admin
    .login(&identity, &opt("alice", "acme", "appdb"))
    .await
    .expect("login admin");
  admin
    .query("CREATE TABLE users (id INT PRIMARY KEY)")
    .await
    .expect("create table");
  admin
    .query("CREATE USER 'cidr'@'127.0.0.0/8' IDENTIFIED BY 'secret'")
    .await
    .expect("create cidr");
  admin
    .query("GRANT SELECT ON appdb.* TO 'cidr'@'127.0.0.0/8'")
    .await
    .expect("grant cidr");

  let mut cidr = Client::dial(server.addr).await.expect("dial cidr");
  cidr
    .login(&identity, &opt("cidr", "acme", "appdb"))
    .await
    .expect("login cidr");
  assert_eq!(
    errno(&cidr.query("SELECT * FROM users").await.expect("select")),
    None
  );
  assert_eq!(
    errno(
      &cidr
        .query("INSERT INTO users (id) VALUES (1)")
        .await
        .expect("insert")
    ),
    Some(1142)
  );
  assert!(
    first_col(cidr.query("SHOW GRANTS").await.expect("grants"))
      .iter()
      .any(|sql| sql.contains("GRANT SELECT ON `appdb`.*"))
  );
  server.stop.trigger();
}

#[hio::test]
async fn at_variables_are_case_insensitive_and_bad_set_keeps_the_session() {
  let (server, mut client) = spawn_alice().await;
  assert!(
    cell(
      &client
        .query("SELECT @@SQL_MODE")
        .await
        .expect("upper sql mode"),
      0,
      0
    )
    .contains("STRICT_TRANS_TABLES")
  );
  assert!(
    !cell(
      &client
        .query("SELECT @@GLOBAL.VERSION")
        .await
        .expect("global version"),
      0,
      0
    )
    .is_empty()
  );
  assert_eq!(
    cell(
      &client
        .query("SELECT @@SESSION.AUTOCOMMIT")
        .await
        .expect("session autocommit"),
      0,
      0
    ),
    "ON"
  );

  assert_eq!(
    errno(
      &client
        .query("SET max_execution_time = 'oops'")
        .await
        .expect("bad set")
    ),
    Some(1064)
  );
  assert_eq!(client.ping().await.expect("ping after bad set")[0], 0x00);

  let prepared = client
    .prepare("SET max_execution_time = 'oops'")
    .await
    .expect("prepare bad set");
  assert_eq!(
    errno(
      &client
        .execute(prepared.stmt_id, &[])
        .await
        .expect("execute bad set")
    ),
    Some(1064)
  );
  assert_eq!(
    client.ping().await.expect("ping after bad execute")[0],
    0x00
  );
  server.stop.trigger();
}

#[hio::test]
async fn show_where_clause_filters_character_sets_and_collations() {
  let (server, mut client) = spawn_alice().await;
  assert_eq!(
    first_col(
      client
        .query("SHOW CHARACTER SET WHERE Charset = 'utf8mb4'")
        .await
        .expect("charset where")
    ),
    vec![String::from("utf8mb4")]
  );
  assert_eq!(
    first_col(
      client
        .query("SHOW COLLATION WHERE Charset = 'latin1'")
        .await
        .expect("collation where")
    ),
    vec![
      String::from("latin1_swedish_ci"),
      String::from("latin1_bin"),
    ]
  );
  assert!(
    first_col(
      client
        .query("SHOW COLLATION LIKE 'utf8mb4%'")
        .await
        .expect("collation like")
    )
    .contains(&String::from("utf8mb4_general_ci"))
  );
  server.stop.trigger();
}
