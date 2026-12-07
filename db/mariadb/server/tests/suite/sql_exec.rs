//! End-to-end SQL execution over the MariaDB wire: two-level namespaces,
//! implicit-commit DDL, `AUTO_INCREMENT`, multi-row inserts and prepared
//! statements.

use anydb_mariadb_proto::{AuthPlugin, BinaryValue, OkPacket};

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{Identity, PASSWORD, USER},
};

/// Builds one plaintext login option.
fn opt() -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db: "appdb",
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
}

/// Decodes the OK packet of one statement response.
fn ok(frame: &[u8]) -> OkPacket<'_> {
  if frame.first() == Some(&0xff) {
    let packet = anydb_mariadb_proto::ErrPacket::decode(frame).expect("error packet");
    panic!(
      "native errno {}: {}",
      packet.code,
      String::from_utf8_lossy(packet.message)
    );
  }
  OkPacket::decode(frame).expect("ok packet")
}

/// Runs one statement and returns the native errno when it failed.
fn errno(frame_li: &[Vec<u8>]) -> Option<u16> {
  frame_li
    .first()
    .filter(|frame| frame.first() == Some(&0xff))
    .map(|frame| {
      anydb_mariadb_proto::ErrPacket::decode(frame)
        .expect("error packet")
        .code
    })
}

#[hio::test]
async fn create_database_use_and_auto_increment_rows() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE DATABASE shop")
      .await
      .expect("create db")[0][0],
    0x00
  );
  assert_eq!(client.query("USE shop").await.expect("use")[0][0], 0x00);
  assert_eq!(
    client
      .query(
        "CREATE TABLE users (id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(32)) ENGINE=InnoDB"
      )
      .await
      .expect("create table")[0][0],
    0x00
  );

  let frame_li = client
    .query("INSERT INTO users (name) VALUES ('alice'), ('bob')")
    .await
    .expect("multi row insert");
  let packet = ok(&frame_li[0]);
  assert_eq!(packet.affected_row, 2);
  assert_eq!(packet.last_insert_id, 1);

  let last = client
    .query_row("SELECT LAST_INSERT_ID()")
    .await
    .expect("last insert id");
  assert_eq!(last, vec![vec![Some(b"1".to_vec())]]);
  let row_li = client
    .query_row("SELECT id, name FROM users ORDER BY id")
    .await
    .expect("select");
  assert_eq!(
    row_li,
    vec![
      vec![Some(b"1".to_vec()), Some(b"alice".to_vec())],
      vec![Some(b"2".to_vec()), Some(b"bob".to_vec())],
    ]
  );
  assert_eq!(
    client.query("DROP DATABASE shop").await.expect("drop db")[0][0],
    0x00
  );
  assert_eq!(
    errno(&client.query("USE shop").await.expect("use dropped")),
    Some(1049)
  );
  server.stop.trigger();
}

#[hio::test]
async fn insert_ignore_and_on_duplicate_key_update() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE items (id INT PRIMARY KEY, n INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO items (id, n) VALUES (1, 10)")
      .await
      .expect("insert")[0][0],
    0x00
  );
  let ignored = client
    .query("INSERT IGNORE INTO items (id, n) VALUES (1, 20)")
    .await
    .expect("ignore");
  assert_eq!(ok(&ignored[0]).affected_row, 0);

  let updated = client
    .query("INSERT INTO items (id, n) VALUES (1, 20) ON DUPLICATE KEY UPDATE n = VALUES(n)")
    .await
    .expect("upsert");
  assert_eq!(ok(&updated[0]).affected_row, 2);
  let row_li = client
    .query_row("SELECT n FROM items WHERE id = 1")
    .await
    .expect("select");
  assert_eq!(row_li, vec![vec![Some(b"20".to_vec())]]);

  let inserted = client
    .query("INSERT INTO items (id, n) VALUES (2, 5) ON DUPLICATE KEY UPDATE n = VALUES(n)")
    .await
    .expect("upsert new");
  assert_eq!(ok(&inserted[0]).affected_row, 1);

  let updated = client
    .query("UPDATE items SET n = n + 1 WHERE id = 2")
    .await
    .expect("update");
  assert_eq!(ok(&updated[0]).affected_row, 1);
  let deleted = client
    .query("DELETE FROM items WHERE id = 2")
    .await
    .expect("delete");
  assert_eq!(ok(&deleted[0]).affected_row, 1);
  let left = client
    .query_row("SELECT n FROM items ORDER BY id")
    .await
    .expect("select after delete");
  assert_eq!(left, vec![vec![Some(b"20".to_vec())]]);
  server.stop.trigger();
}

#[hio::test]
async fn ddl_commits_the_active_transaction_implicitly() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE kept (id INT PRIMARY KEY, v VARCHAR(16))")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(client.query("BEGIN").await.expect("begin")[0][0], 0x00);
  assert_eq!(
    client
      .query("INSERT INTO kept (id, v) VALUES (1, 'keep')")
      .await
      .expect("insert")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("CREATE TABLE marker (id INT)")
      .await
      .expect("ddl commits")[0][0],
    0x00
  );
  assert_eq!(
    client.query("ROLLBACK").await.expect("rollback")[0][0],
    0x00
  );
  let row_li = client
    .query_row("SELECT v FROM kept WHERE id = 1")
    .await
    .expect("select after implicit commit");
  assert_eq!(row_li, vec![vec![Some(b"keep".to_vec())]]);
  server.stop.trigger();
}

#[hio::test]
async fn prepared_statements_generate_identifiers_and_read_rows() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE seqs (id BIGINT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16))")
      .await
      .expect("create")[0][0],
    0x00
  );
  let insert = client
    .prepare("INSERT INTO seqs (v) VALUES (?)")
    .await
    .expect("prepare insert");
  assert_eq!(insert.param_cnt, 1);
  assert_eq!(insert.column_cnt, 0);
  let frame_li = client
    .execute(insert.stmt_id, &[BinaryValue::Raw(b"one")])
    .await
    .expect("execute first");
  assert_eq!(ok(&frame_li[0]).last_insert_id, 1);
  let frame_li = client
    .execute(insert.stmt_id, &[BinaryValue::Raw(b"two")])
    .await
    .expect("execute second");
  assert_eq!(ok(&frame_li[0]).last_insert_id, 2);

  let select = client
    .prepare("SELECT id, v FROM seqs ORDER BY id")
    .await
    .expect("prepare select");
  assert_eq!(select.column_cnt, 2);
  let frame_li = client
    .execute(select.stmt_id, &[])
    .await
    .expect("execute select");
  let row_li = result_row(frame_li, true);
  assert_eq!(
    row_li,
    vec![
      vec![Some(b"1".to_vec()), Some(b"one".to_vec())],
      vec![Some(b"2".to_vec()), Some(b"two".to_vec())],
    ]
  );
  client.stmt_close(insert.stmt_id).await.expect("close");
  client.stmt_close(select.stmt_id).await.expect("close");
  server.stop.trigger();
}

#[hio::test]
async fn unknown_database_use_reports_native_error() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let frame_li = client.query("USE missing_db").await.expect("use");
  assert_eq!(errno(&frame_li), Some(1049));
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}
