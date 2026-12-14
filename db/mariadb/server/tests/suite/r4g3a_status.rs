//! Real-time process registry and status counter tests: `SHOW [FULL]
//! PROCESSLIST`, `INFORMATION_SCHEMA.PROCESSLIST` and the live `SHOW STATUS`
//! gauges (`Threads_*`, `Max_used_connections`, `Aborted_*`, `Slow_queries`,
//! `Opened_tables`).

use core::{net::SocketAddr, time::Duration};

use anydb_base::RoleScope;
use anydb_mariadb_proto::AuthPlugin;
use hio::time::sleep;

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, ROLE_ID, USER},
};

/// Builds one plaintext login option for one account name.
fn opt(user: &'static str) -> LoginOpt<'static> {
  LoginOpt {
    user,
    db: DATABASE,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
}

/// Dials and logs in as `user`, asserting the server admitted the account.
async fn dial_login(addr: SocketAddr, identity: &Identity, user: &'static str) -> Client {
  let mut client = Client::dial(addr).await.expect("dial");
  let denied = client
    .login(identity, &opt(user))
    .await
    .expect("login handshake");
  assert_eq!(denied, None, "login of {user} was denied");
  client
}

/// Decodes one result set into rows of text cells, `NULL` for SQL `NULL`.
async fn rows_of(client: &mut Client, sql: &str) -> Vec<Vec<String>> {
  let row_li = client.query_row(sql).await.expect("result rows");
  row_li
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|value| {
          value
            .as_deref()
            .map(|raw| String::from_utf8_lossy(raw).into_owned())
            .unwrap_or_else(|| String::from("NULL"))
        })
        .collect()
    })
    .collect()
}

/// Reads one `SHOW STATUS` counter of the session.
async fn status_value(client: &mut Client, name: &str) -> String {
  let row_li = rows_of(client, &format!("SHOW GLOBAL STATUS LIKE '{name}'")).await;
  row_li
    .first()
    .and_then(|row| row.get(1))
    .cloned()
    .unwrap_or_default()
}

/// Waits until one status counter reaches `want`.
async fn poll_status(client: &mut Client, name: &str, want: &str) {
  for _ in 0..300 {
    if status_value(client, name).await == want {
      return;
    }
    sleep(Duration::from_millis(10)).await;
  }
  panic!(
    "{name} never reached {want}: {}",
    status_value(client, name).await
  );
}

/// Waits until one status counter reaches at least `want` and returns it.
async fn poll_status_at_least(client: &mut Client, name: &str, want: u64) -> u64 {
  let mut value = 0_u64;
  for _ in 0..300 {
    value = status_value(client, name).await.parse().unwrap_or(0);
    if value >= want {
      return value;
    }
    sleep(Duration::from_millis(10)).await;
  }
  panic!("{name} never reached {want}: {value}");
}

/// Waits until `SHOW FULL PROCESSLIST` reports `want` rows for the viewer.
async fn poll_processlist_cnt(client: &mut Client, want: usize) -> Vec<Vec<String>> {
  for _ in 0..300 {
    let row_li = rows_of(client, "SHOW FULL PROCESSLIST").await;
    if row_li.len() == want {
      return row_li;
    }
    sleep(Duration::from_millis(10)).await;
  }
  panic!("processlist never reached {want} rows");
}

/// Waits until one processlist row carries `info` in its `Info` column.
async fn poll_processlist_info(client: &mut Client, info: &str) -> Vec<Vec<String>> {
  for _ in 0..300 {
    let row_li = rows_of(client, "SHOW FULL PROCESSLIST").await;
    if row_li.iter().any(|row| row.len() > 7 && row[7] == info) {
      return row_li;
    }
    sleep(Duration::from_millis(10)).await;
  }
  panic!("processlist never reported {info}");
}

#[hio::test]
async fn full_processlist_lists_peer_query_and_information_schema_matches() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut peer = dial_login(server.addr, &identity, USER).await;
  peer
    .send_query("SELECT sleep(3)")
    .await
    .expect("send sleep");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  let full = poll_processlist_info(&mut viewer, "SELECT sleep(3)").await;
  assert_eq!(full.len(), 2, "admin viewer sees itself and the peer");
  let peer_row = full
    .iter()
    .find(|row| row[7] == "SELECT sleep(3)")
    .expect("peer query row");
  assert_eq!(peer_row[1], USER);
  assert_eq!(peer_row[3], DATABASE);
  assert_eq!(peer_row[4], "Query");
  assert!(peer_row[0].parse::<u64>().is_ok(), "Id is numeric");

  let is_li = rows_of(
    &mut viewer,
    "SELECT ID, USER, HOST, DB, COMMAND, STATE, INFO \
     FROM information_schema.processlist",
  )
  .await;
  assert_eq!(is_li.len(), 2, "information_schema sees both sessions");
  let is_peer = is_li
    .iter()
    .find(|row| row.len() > 6 && row[6] == "SELECT sleep(3)")
    .expect("peer row in information_schema");
  assert_eq!(is_peer[0], peer_row[0], "same connection id");
  assert_eq!(is_peer[1], peer_row[1], "same user");
  assert_eq!(is_peer[2], peer_row[2], "same host");
  assert_eq!(is_peer[3], peer_row[3], "same database");
  assert_eq!(is_peer[4], peer_row[4], "same command");
  assert_eq!(is_peer[5], "NULL", "state is NULL");

  let _ = peer.recv().await.expect("sleep response");
  server.stop.trigger();
}

#[hio::test]
async fn processlist_truncates_info_without_full() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut peer = dial_login(server.addr, &identity, USER).await;
  let filler = "x".repeat(160);
  let sql = format!("SELECT sleep(3) /* {filler} */");
  peer.send_query(&sql).await.expect("send long query");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  poll_processlist_info(&mut viewer, &sql).await;
  let clipped_li = rows_of(&mut viewer, "SHOW PROCESSLIST").await;
  let clipped = clipped_li
    .iter()
    .find(|row| row.len() > 7 && row[7].starts_with("SELECT sleep(3)"))
    .expect("peer row without FULL");
  assert_eq!(
    clipped[7].chars().count(),
    100,
    "Info is clamped to PROCESS_LIST_WIDTH"
  );

  let _ = peer.recv().await.expect("sleep response");
  server.stop.trigger();
}

#[hio::test]
async fn threads_and_max_used_track_concurrency() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut viewer = dial_login(server.addr, &identity, USER).await;
  poll_status(&mut viewer, "Threads_connected", "1").await;
  poll_status(&mut viewer, "Max_used_connections", "1").await;
  poll_status(&mut viewer, "Threads_created", "1").await;

  let mut extra = dial_login(server.addr, &identity, USER).await;
  poll_status(&mut viewer, "Threads_connected", "2").await;
  poll_status(&mut viewer, "Max_used_connections", "2").await;
  // The viewer's own SHOW STATUS counts as one running thread.
  poll_status(&mut viewer, "Threads_running", "1").await;

  extra.quit().await.expect("quit");
  poll_status(&mut viewer, "Threads_connected", "1").await;
  assert_eq!(
    status_value(&mut viewer, "Max_used_connections").await,
    "2",
    "concurrency peak survives the close"
  );
  assert_eq!(status_value(&mut viewer, "Threads_created").await, "2");
  server.stop.trigger();
}

#[hio::test]
async fn aborted_connects_counts_failed_login() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  let mut bad = Client::dial(server.addr).await.expect("dial");
  let mut bad_opt = opt(USER);
  bad_opt.password = "wrong";
  let denied = bad.login(&identity, &bad_opt).await.expect("bad login");
  assert_eq!(denied, Some(1045), "wrong password is denied");
  drop(bad);

  poll_status(&mut viewer, "Aborted_connects", "1").await;
  assert_eq!(status_value(&mut viewer, "Aborted_clients").await, "0");
  server.stop.trigger();
}

#[hio::test]
async fn aborted_clients_counts_dropped_connection() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  let doomed = dial_login(server.addr, &identity, USER).await;
  drop(doomed);
  poll_status(&mut viewer, "Aborted_clients", "1").await;
  assert_eq!(status_value(&mut viewer, "Aborted_connects").await, "0");
  poll_status(&mut viewer, "Threads_connected", "1").await;
  server.stop.trigger();
}

#[hio::test]
async fn non_admin_sees_only_own_sessions() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_roles(
    &identity,
    &[
      (USER, ROLE_ID, RoleScope::TenantAdmin),
      ("bob", 8, RoleScope::DatabaseScoped),
    ],
  );
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut peer = dial_login(server.addr, &identity, USER).await;
  peer
    .send_query("SELECT sleep(3)")
    .await
    .expect("send sleep");
  let mut bob = dial_login(server.addr, &identity, "bob").await;

  // The least-privilege account sees exactly its own session even while the
  // administrator session is running a query.
  let bob_li = poll_processlist_cnt(&mut bob, 1).await;
  assert_eq!(bob_li[0][1], "bob");
  let bob_is_li = rows_of(
    &mut bob,
    "SELECT ID, USER FROM information_schema.processlist",
  )
  .await;
  assert_eq!(bob_is_li.len(), 1, "information_schema clamps for bob");
  assert_eq!(bob_is_li[0][1], "bob");

  let _ = peer.recv().await.expect("sleep response");
  let admin_li = poll_processlist_cnt(&mut peer, 2).await;
  assert!(
    admin_li.iter().any(|row| row[1] == "bob"),
    "admin sees the bob session"
  );
  assert!(
    admin_li.iter().any(|row| row[1] == USER),
    "admin sees its own session"
  );
  server.stop.trigger();
}

#[hio::test]
async fn slow_queries_counts_over_long_query_time() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  let set_li = viewer
    .query("SET SESSION long_query_time = 0")
    .await
    .expect("set long_query_time");
  assert_eq!(set_li[0][0], 0x00);
  assert_eq!(
    rows_of(&mut viewer, "SHOW SESSION VARIABLES LIKE 'long_query_time'")
      .await
      .first()
      .and_then(|row| row.get(1))
      .cloned(),
    Some(String::from("0.000000"))
  );
  viewer.query("SELECT 1").await.expect("select");
  let slow = poll_status_at_least(&mut viewer, "Slow_queries", 1).await;
  assert!(slow >= 1);
  server.stop.trigger();
}

#[hio::test]
async fn opened_tables_and_table_locks_follow_table_access() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut viewer = dial_login(server.addr, &identity, USER).await;

  viewer
    .query("CREATE DATABASE IF NOT EXISTS appdb")
    .await
    .expect("create db");
  viewer
    .query("CREATE TABLE t1 (id BIGINT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(8))")
    .await
    .expect("create table");
  viewer
    .query("INSERT INTO t1 (v) VALUES ('a')")
    .await
    .expect("insert");
  let before = poll_status_at_least(&mut viewer, "Opened_tables", 1).await;
  let locks_before = poll_status_at_least(&mut viewer, "Table_locks_immediate", 1).await;

  viewer.query("SELECT * FROM t1").await.expect("select");
  let after = status_value(&mut viewer, "Opened_tables")
    .await
    .parse()
    .unwrap_or(0);
  assert!(
    after > before,
    "Opened_tables did not grow: {before} -> {after}"
  );
  let locks_after = status_value(&mut viewer, "Table_locks_immediate")
    .await
    .parse()
    .unwrap_or(0);
  assert!(
    locks_after > locks_before,
    "Table_locks_immediate did not grow: {locks_before} -> {locks_after}"
  );
  server.stop.trigger();
}
