//! Command dispatch, session variables and prepared statement framing tests.

use core::time::Duration;
use std::time::Instant;

use anydb_mariadb_proto::{
  AuthPlugin, BinaryRow, BinaryValue, ColumnDefinition41, ErrPacket, MYSQL_TYPE_LONG, OkPacket,
  SERVER_STATUS_CURSOR_EXISTS, SERVER_STATUS_LAST_ROW_SENT,
};

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, USER},
};

/// Builds one plaintext login option.
fn opt() -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db: DATABASE,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
}

/// Returns the native errno of one ERR response frame.
fn errno(frame: &[u8]) -> u16 {
  ErrPacket::decode(frame).expect("error packet").code
}

/// Decodes the binary ids of one fetch batch and its terminator status.
fn fetch_batch(frame_li: &[Vec<u8>], column_li: &[ColumnDefinition41<'_>]) -> (Vec<i64>, u16) {
  let (term, row_frame_li) = frame_li.split_last().expect("fetch terminator");
  let status = OkPacket::decode(term).expect("terminator packet").status;
  let id_li = row_frame_li
    .iter()
    .map(|frame| {
      let row = BinaryRow::decode(frame, column_li).expect("binary row");
      match row.value_iter().next().expect("value").expect("value") {
        BinaryValue::Int(id) => id,
        other => panic!("unexpected value {other:?}"),
      }
    })
    .collect();
  (id_li, status)
}

#[hio::test]
async fn ping_init_db_and_reset_are_ok() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  assert_eq!(
    client
      .query("CREATE DATABASE other")
      .await
      .expect("create other")[0][0],
    0x00
  );
  assert_eq!(client.init_db("other").await.expect("init db")[0], 0x00);
  assert_eq!(
    errno(&client.init_db("missing").await.expect("init missing")),
    1049
  );
  let row_li = client
    .query_row("SELECT DATABASE()")
    .await
    .expect("database");
  assert_eq!(row_li[0][0].as_deref(), Some(b"other".as_slice()));
  assert_eq!(client.reset_connection().await.expect("reset")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn field_list_returns_an_eof_frame() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let frame = client.field_list("t").await.expect("field list");
  assert_eq!(frame.first(), Some(&0xfe));
  server.stop.trigger();
}

#[hio::test]
async fn query_select_literal_returns_a_text_row() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let row_li = client.query_row("SELECT 1").await.expect("select");
  assert_eq!(row_li.len(), 1);
  assert_eq!(row_li[0][0].as_deref(), Some(b"1".as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn query_parse_error_keeps_the_native_errno() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let frame_li = client.query("SELEC 1").await.expect("query");
  assert_eq!(frame_li.len(), 1);
  assert_eq!(errno(&frame_li[0]), 1064);
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn set_and_show_session_variable() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let frame_li = client
    .query("SET max_execution_time = 50")
    .await
    .expect("set");
  assert_eq!(frame_li.len(), 1);
  assert_eq!(frame_li[0][0], 0x00);
  let row_li = client
    .query_row("SHOW max_execution_time")
    .await
    .expect("show");
  assert_eq!(row_li[0][0].as_deref(), Some(b"50".as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn prepared_statement_frames_round_trip() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let prepared = client.prepare("SELECT ?").await.expect("prepare");
  assert_eq!(prepared.param_cnt, 1);
  assert_eq!(prepared.column_cnt, 1);

  let frame_li = client
    .execute(prepared.stmt_id, &[BinaryValue::Raw(b"hello")])
    .await
    .expect("execute");
  let row_li = result_row(frame_li, true);
  assert_eq!(row_li[0][0].as_deref(), Some(b"hello".as_slice()));

  assert_eq!(
    client
      .stmt_reset(prepared.stmt_id)
      .await
      .expect("reset statement")[0],
    0x00
  );
  let frame_li = client
    .execute(prepared.stmt_id, &[BinaryValue::Raw(b"world")])
    .await
    .expect("execute after reset");
  let row_li = result_row(frame_li, true);
  assert_eq!(row_li[0][0].as_deref(), Some(b"world".as_slice()));

  client.stmt_close(prepared.stmt_id).await.expect("close");
  let frame_li = client
    .execute(prepared.stmt_id, &[BinaryValue::Raw(b"gone")])
    .await
    .expect("execute after close");
  assert_eq!(errno(&frame_li[0]), 1243);
  server.stop.trigger();
}

#[hio::test]
async fn prepared_numeric_result_uses_the_binary_type() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let prepared = client.prepare("SELECT 1").await.expect("prepare");
  assert_eq!(prepared.column_cnt, 1);
  // The deprecate-EOF set is [column count, column definition, row, OK].
  let frame_li = client
    .execute(prepared.stmt_id, &[])
    .await
    .expect("execute");
  assert_eq!(frame_li.len(), 4);
  let column = ColumnDefinition41::decode(&frame_li[1]).expect("column definition");
  assert_eq!(column.column_type, MYSQL_TYPE_LONG);
  let column_li = [column];
  let row = BinaryRow::decode(&frame_li[2], &column_li).expect("binary row");
  let value_li = row
    .value_iter()
    .map(|value| value.expect("binary value"))
    .collect::<Vec<_>>();
  assert_eq!(value_li, [BinaryValue::Int(1)]);
  server.stop.trigger();
}

#[hio::test]
async fn prepared_cursor_fetches_rows_in_batches() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("CREATE TABLE cursor_rows (id INT PRIMARY KEY)")
      .await
      .expect("create table")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO cursor_rows VALUES (1), (2), (3), (4), (5)")
      .await
      .expect("insert rows")[0][0],
    0x00
  );
  let prepared = client
    .prepare("SELECT id FROM cursor_rows ORDER BY id")
    .await
    .expect("prepare");
  let open = client
    .execute_cursor(prepared.stmt_id, &[])
    .await
    .expect("open cursor");
  assert_eq!(open.len(), 3);
  let column_li = [ColumnDefinition41::decode(&open[1]).expect("column definition")];
  let open_status = OkPacket::decode(open.last().expect("terminator"))
    .expect("terminator packet")
    .status;
  assert_ne!(open_status & SERVER_STATUS_CURSOR_EXISTS, 0);
  assert_eq!(open_status & SERVER_STATUS_LAST_ROW_SENT, 0);

  let (id_li, status) = fetch_batch(
    &client
      .fetch(prepared.stmt_id, 2)
      .await
      .expect("first batch"),
    &column_li,
  );
  assert_eq!(id_li, [1, 2]);
  assert_eq!(status & SERVER_STATUS_LAST_ROW_SENT, 0);

  let (id_li, status) = fetch_batch(
    &client
      .fetch(prepared.stmt_id, 2)
      .await
      .expect("second batch"),
    &column_li,
  );
  assert_eq!(id_li, [3, 4]);
  assert_eq!(status & SERVER_STATUS_LAST_ROW_SENT, 0);

  let (id_li, status) = fetch_batch(
    &client.fetch(prepared.stmt_id, 2).await.expect("last batch"),
    &column_li,
  );
  assert_eq!(id_li, [5]);
  assert_ne!(status & SERVER_STATUS_LAST_ROW_SENT, 0);

  let (id_li, status) = fetch_batch(
    &client
      .fetch(prepared.stmt_id, 2)
      .await
      .expect("drained fetch"),
    &column_li,
  );
  assert!(id_li.is_empty());
  assert_ne!(status & SERVER_STATUS_LAST_ROW_SENT, 0);

  assert_eq!(
    client
      .stmt_reset(prepared.stmt_id)
      .await
      .expect("reset statement")[0],
    0x00
  );
  let frame_li = client
    .fetch(prepared.stmt_id, 2)
    .await
    .expect("fetch after reset");
  assert_eq!(errno(&frame_li[0]), 1421);
  server.stop.trigger();
}

#[hio::test]
async fn prepared_string_parameter_keeps_escape_sequences() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let prepared = client.prepare("SELECT ?").await.expect("prepare");
  let payload = b"line\nquote'back\\slash";
  let frame_li = client
    .execute(prepared.stmt_id, &[BinaryValue::Raw(payload)])
    .await
    .expect("execute");
  let row_li = result_row(frame_li, true);
  assert_eq!(row_li[0][0].as_deref(), Some(payload.as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn reset_connection_drops_prepared_statements() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let prepared = client.prepare("SELECT 1").await.expect("prepare");
  assert_eq!(client.reset_connection().await.expect("reset")[0], 0x00);
  let frame_li = client
    .execute(prepared.stmt_id, &[])
    .await
    .expect("execute after reset");
  assert_eq!(errno(&frame_li[0]), 1243);
  server.stop.trigger();
}

#[hio::test]
async fn max_execution_time_interrupts_a_long_statement() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("SET max_execution_time = 20")
      .await
      .expect("set")[0][0],
    0x00
  );
  let started = Instant::now();
  let frame_li = client.query("SELECT SLEEP(0.2)").await.expect("sleep");
  assert!(started.elapsed() < Duration::from_millis(180));
  assert_eq!(errno(&frame_li[0]), 1969);

  // The connection survives a statement timeout and accepts a new deadline.
  assert_eq!(
    client
      .query("SET max_execution_time = 0")
      .await
      .expect("clear")[0][0],
    0x00
  );
  let row_li = client
    .query_row("SELECT SLEEP(0.01)")
    .await
    .expect("short sleep");
  assert_eq!(row_li[0][0].as_deref(), Some(b"0".as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn tenant_ceiling_clamps_the_session_deadline() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(
    harness::auth_with_statement(&identity, 10),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("SET max_execution_time = 1000")
      .await
      .expect("set")[0][0],
    0x00
  );
  let started = Instant::now();
  let frame_li = client.query("SELECT SLEEP(0.1)").await.expect("sleep");
  assert!(started.elapsed() < Duration::from_millis(80));
  assert_eq!(errno(&frame_li[0]), 1969);
  server.stop.trigger();
}

#[hio::test]
async fn string_literal_that_mentions_sleep_is_not_a_call() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let started = Instant::now();
  let row_li = client
    .query_row("SELECT 'sleep('")
    .await
    .expect("literal select");
  assert_eq!(row_li[0][0].as_deref(), Some(b"sleep(".as_slice()));
  assert!(started.elapsed() < Duration::from_millis(500));
  let row_li = client
    .query_row("SELECT SLEEP(0)")
    .await
    .expect("sleep call");
  assert_eq!(row_li[0][0].as_deref(), Some(b"0".as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn session_variables_return_typed_session_values() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("SET @x = 'a,b'")
      .await
      .expect("set user variable")[0][0],
    0x00
  );
  let row_li = client.query_row("SELECT @x").await.expect("user variable");
  assert_eq!(row_li[0][0].as_deref(), Some(b"a,b".as_slice()));

  assert_eq!(
    client
      .query("SET @@session.sql_mode = 'ANSI_QUOTES'")
      .await
      .expect("set sql mode")[0][0],
    0x00
  );
  let row_li = client
    .query_row("SELECT @@session.sql_mode")
    .await
    .expect("system variable");
  assert_eq!(row_li[0][0].as_deref(), Some(b"ANSI_QUOTES".as_slice()));
  server.stop.trigger();
}

#[hio::test]
async fn quit_closes_the_connection() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  client.quit().await.expect("quit");
  harness::wait_drained(&server.stat).await;
  server.stop.trigger();
}
