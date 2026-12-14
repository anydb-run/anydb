//! End-to-end SQL execution over the MariaDB wire: two-level namespaces,
//! implicit-commit DDL, `AUTO_INCREMENT`, multi-row inserts and prepared
//! statements.

use anydb_mariadb_proto::{
  AuthPlugin, BinaryDate, BinaryDateTime, BinaryTime, BinaryValue, ErrPacket, OkPacket,
};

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
    let packet = ErrPacket::decode(frame).expect("error packet");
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
    .map(|frame| ErrPacket::decode(frame).expect("error packet").code)
}

#[hio::test]
async fn create_database_use_and_auto_increment_rows() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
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

#[hio::test]
async fn prepared_parameters_keep_their_declared_sql_types() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query(
        "CREATE TABLE typed (id BIGINT PRIMARY KEY, d VARCHAR(40), dt VARCHAR(40), \
         tm VARCHAR(40), n INT)"
      )
      .await
      .expect("create")[0][0],
    0x00
  );
  let insert = client
    .prepare("INSERT INTO typed (id, d, dt, tm, n) VALUES (?, ?, ?, ?, ?)")
    .await
    .expect("prepare insert");
  assert_eq!(insert.param_cnt, 5);
  let frame_li = client
    .execute(
      insert.stmt_id,
      &[
        BinaryValue::Int(1),
        BinaryValue::Date(BinaryDate {
          year: 2024,
          month: 1,
          day: 2,
        }),
        BinaryValue::DateTime(BinaryDateTime {
          year: 2024,
          month: 1,
          day: 2,
          hour: 3,
          minute: 4,
          second: 5,
          micro: 123_456,
        }),
        BinaryValue::Time(BinaryTime {
          negative: false,
          day: 0,
          hour: 12,
          minute: 34,
          second: 56,
          micro: 500_000,
        }),
        BinaryValue::Null,
      ],
    )
    .await
    .expect("execute typed");
  assert_eq!(ok(&frame_li[0]).affected_row, 1);

  let select = client
    .prepare("SELECT d, dt, tm, n FROM typed WHERE id = ?")
    .await
    .expect("prepare select");
  let frame_li = client
    .execute(select.stmt_id, &[BinaryValue::Int(1)])
    .await
    .expect("execute select");
  assert_eq!(
    result_row(frame_li, true),
    vec![vec![
      Some(b"2024-01-02".to_vec()),
      Some(b"2024-01-02 03:04:05.123456".to_vec()),
      Some(b"12:34:56.500000".to_vec()),
      None,
    ]]
  );

  let insert_id = client
    .prepare("INSERT INTO typed (id, n) VALUES (?, ?)")
    .await
    .expect("prepare id insert");
  let frame_li = client
    .execute(
      insert_id.stmt_id,
      &[BinaryValue::Uint(2), BinaryValue::Int(7)],
    )
    .await
    .expect("execute unsigned id");
  assert_eq!(ok(&frame_li[0]).affected_row, 1);

  let limit = client
    .prepare("SELECT id FROM typed ORDER BY id LIMIT ?")
    .await
    .expect("prepare limit");
  let frame_li = client
    .execute(limit.stmt_id, &[BinaryValue::Int(1)])
    .await
    .expect("execute limit");
  assert_eq!(result_row(frame_li, true), vec![vec![Some(b"1".to_vec())]]);

  let float = client.prepare("SELECT ?").await.expect("prepare double");
  let frame_li = client
    .execute(float.stmt_id, &[BinaryValue::Double(2.5)])
    .await
    .expect("execute double");
  assert_eq!(
    result_row(frame_li, true),
    vec![vec![Some(b"2.5".to_vec())]]
  );
  let non_finite = client
    .execute(float.stmt_id, &[BinaryValue::Double(f64::NAN)])
    .await
    .expect("execute nan");
  assert_eq!(errno(&non_finite), Some(1210));

  let commented = client
    .prepare("INSERT INTO typed (id, n) VALUES (? /* ? */, ?) -- ?")
    .await
    .expect("prepare comment");
  assert_eq!(commented.param_cnt, 2);
  let frame_li = client
    .execute(
      commented.stmt_id,
      &[BinaryValue::Int(3), BinaryValue::Int(9)],
    )
    .await
    .expect("execute comment");
  assert_eq!(ok(&frame_li[0]).affected_row, 1);

  client.stmt_close(insert.stmt_id).await.expect("close");
  client.stmt_close(select.stmt_id).await.expect("close");
  client.stmt_close(insert_id.stmt_id).await.expect("close");
  client.stmt_close(limit.stmt_id).await.expect("close");
  client.stmt_close(float.stmt_id).await.expect("close");
  client.stmt_close(commented.stmt_id).await.expect("close");
  server.stop.trigger();
}

#[hio::test]
async fn prepared_session_functions_answer_from_the_session() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE seq_typed (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO seq_typed (v) VALUES (1)")
      .await
      .expect("insert")[0][0],
    0x00
  );
  let last = client
    .prepare("SELECT LAST_INSERT_ID()")
    .await
    .expect("prepare last id");
  let frame_li = client
    .execute(last.stmt_id, &[])
    .await
    .expect("execute last id");
  assert_eq!(result_row(frame_li, true), vec![vec![Some(b"1".to_vec())]]);
  client.stmt_close(last.stmt_id).await.expect("close");
  server.stop.trigger();
}

#[hio::test]
async fn primary_key_less_tables_support_update_delete_and_upsert() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE loose (v INT, s VARCHAR(16))")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO loose VALUES (1, 'a'), (2, 'b')")
      .await
      .expect("insert")[0][0],
    0x00
  );
  let updated = client
    .query("UPDATE loose SET s = 'z' WHERE v = 1")
    .await
    .expect("update");
  assert_eq!(ok(&updated[0]).affected_row, 1);
  let deleted = client
    .query("DELETE FROM loose WHERE v = 2")
    .await
    .expect("delete");
  assert_eq!(ok(&deleted[0]).affected_row, 1);
  let row_li = client
    .query_row("SELECT v, s FROM loose ORDER BY v")
    .await
    .expect("select");
  assert_eq!(row_li, vec![vec![Some(b"1".to_vec()), Some(b"z".to_vec())]]);

  assert_eq!(
    client
      .query("CREATE TABLE loose_unique (u VARCHAR(16) UNIQUE, n INT)")
      .await
      .expect("create unique")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO loose_unique (u, n) VALUES ('a', 1)")
      .await
      .expect("insert unique")[0][0],
    0x00
  );
  let upsert = client
    .query("INSERT INTO loose_unique (u, n) VALUES ('a', 2) ON DUPLICATE KEY UPDATE n = VALUES(n)")
    .await
    .expect("upsert");
  assert_eq!(ok(&upsert[0]).affected_row, 2);
  let row_li = client
    .query_row("SELECT n FROM loose_unique WHERE u = 'a'")
    .await
    .expect("select upsert");
  assert_eq!(row_li, vec![vec![Some(b"2".to_vec())]]);
  server.stop.trigger();
}

#[hio::test]
async fn upsert_reports_unchanged_rows_and_updates_a_row_repeatedly() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE upsert (id INT PRIMARY KEY, n INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO upsert (id, n) VALUES (1, 20)")
      .await
      .expect("insert")[0][0],
    0x00
  );
  let unchanged = client
    .query("INSERT INTO upsert (id, n) VALUES (1, 20) ON DUPLICATE KEY UPDATE n = VALUES(n)")
    .await
    .expect("unchanged");
  assert_eq!(ok(&unchanged[0]).affected_row, 0);

  let repeated = client
    .query(
      "INSERT INTO upsert (id, n) VALUES (1, 30), (1, 40) \
       ON DUPLICATE KEY UPDATE n = VALUES(n)",
    )
    .await
    .expect("repeated");
  assert_eq!(ok(&repeated[0]).affected_row, 4);
  let row_li = client
    .query_row("SELECT n FROM upsert WHERE id = 1")
    .await
    .expect("select repeated");
  assert_eq!(row_li, vec![vec![Some(b"40".to_vec())]]);
  server.stop.trigger();
}

#[hio::test]
async fn auto_increment_reports_only_inserted_rows_and_accepts_zero() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query(
        "CREATE TABLE auto_typed (id INT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
         u VARCHAR(16) UNIQUE, n INT)"
      )
      .await
      .expect("create")[0][0],
    0x00
  );
  let first = client
    .query("INSERT INTO auto_typed (u, n) VALUES ('a', 1)")
    .await
    .expect("first");
  assert_eq!(ok(&first[0]).last_insert_id, 1);

  let mixed = client
    .query(
      "INSERT INTO auto_typed (u, n) VALUES ('a', 99), ('b', 2) \
       ON DUPLICATE KEY UPDATE n = VALUES(n)",
    )
    .await
    .expect("mixed");
  let packet = ok(&mixed[0]);
  assert_eq!(packet.affected_row, 3);
  assert_eq!(packet.last_insert_id, 2);
  let last = client
    .query_row("SELECT LAST_INSERT_ID()")
    .await
    .expect("last insert id");
  assert_eq!(last, vec![vec![Some(b"2".to_vec())]]);

  let zero = client
    .query("INSERT INTO auto_typed (id, u, n) VALUES (0, 'c', 3)")
    .await
    .expect("zero id");
  assert_eq!(ok(&zero[0]).last_insert_id, 3);

  let explicit = client
    .query("INSERT INTO auto_typed (id, u, n) VALUES (100, 'd', 4)")
    .await
    .expect("explicit id");
  assert_eq!(ok(&explicit[0]).last_insert_id, 0);
  let after = client
    .query("INSERT INTO auto_typed (u, n) VALUES ('e', 5)")
    .await
    .expect("after rebase");
  assert_eq!(ok(&after[0]).last_insert_id, 101);

  let row_li = client
    .query_row("SELECT id, n FROM auto_typed ORDER BY id")
    .await
    .expect("select auto");
  assert_eq!(
    row_li,
    vec![
      vec![Some(b"1".to_vec()), Some(b"99".to_vec())],
      vec![Some(b"2".to_vec()), Some(b"2".to_vec())],
      vec![Some(b"3".to_vec()), Some(b"3".to_vec())],
      vec![Some(b"100".to_vec()), Some(b"4".to_vec())],
      vec![Some(b"101".to_vec()), Some(b"5".to_vec())],
    ]
  );
  server.stop.trigger();
}

#[hio::test]
async fn autocommit_off_keeps_a_transaction_until_commit_or_rollback() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE txn_rows (id INT PRIMARY KEY, v INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("SET autocommit = 0")
      .await
      .expect("autocommit off")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO txn_rows (id, v) VALUES (1, 1)")
      .await
      .expect("insert rolled back")[0][0],
    0x00
  );
  assert_eq!(
    client.query("ROLLBACK").await.expect("rollback")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query_row("SELECT v FROM txn_rows")
      .await
      .expect("after rollback"),
    Vec::<Vec<Option<Vec<u8>>>>::new()
  );

  assert_eq!(
    client
      .query("INSERT INTO txn_rows (id, v) VALUES (2, 2)")
      .await
      .expect("insert committed")[0][0],
    0x00
  );
  assert_eq!(client.query("COMMIT").await.expect("commit")[0][0], 0x00);
  assert_eq!(
    client
      .query("SET autocommit = 1")
      .await
      .expect("autocommit on")[0][0],
    0x00
  );
  let row_li = client
    .query_row("SELECT v FROM txn_rows")
    .await
    .expect("after commit");
  assert_eq!(row_li, vec![vec![Some(b"2".to_vec())]]);
  server.stop.trigger();
}

#[hio::test]
async fn dropping_the_current_database_requires_a_new_selection() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE before_drop (id INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client.query("DROP DATABASE appdb").await.expect("drop")[0][0],
    0x00
  );
  assert_eq!(
    errno(&client.query("SELECT 1").await.expect("select")),
    Some(1046)
  );
  assert_eq!(
    client
      .query("CREATE TABLE after_drop (id INT)")
      .await
      .expect("create")[0][0],
    0xff
  );
  server.stop.trigger();
}
