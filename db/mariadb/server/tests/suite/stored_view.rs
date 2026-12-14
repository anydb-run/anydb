//! Stored view scans, correlated subqueries and literal assignment coercion.

use anydb_mariadb_proto::{AuthPlugin, ErrPacket, OkPacket};

use crate::support::{
  client::{Client, LoginOpt},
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

/// Returns the native errno of one ERR response frame.
fn errno(frame: &[u8]) -> u16 {
  ErrPacket::decode(frame).expect("error packet").code
}

#[hio::test]
async fn stored_view_scans_rows_and_nests_explicit_columns() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE base (id INT PRIMARY KEY, n INT)")
      .await
      .expect("create table")[0],
  );
  ok(
    &client
      .query("INSERT INTO base VALUES (1, 10), (2, 20)")
      .await
      .expect("insert")[0],
  );
  ok(
    &client
      .query("CREATE VIEW v AS SELECT id, n FROM base WHERE n > 10")
      .await
      .expect("create view")[0],
  );
  let row_li = client
    .query_row("SELECT id, n FROM v")
    .await
    .expect("scan view");
  assert_eq!(
    row_li,
    vec![vec![Some(b"2".to_vec()), Some(b"20".to_vec())]]
  );

  ok(
    &client
      .query("CREATE VIEW v2 (a) AS SELECT id FROM v")
      .await
      .expect("create nested view")[0],
  );
  let row_li = client
    .query_row("SELECT a FROM v2")
    .await
    .expect("scan nested view");
  assert_eq!(row_li, vec![vec![Some(b"2".to_vec())]]);

  ok(&client.query("DROP VIEW v2").await.expect("drop view")[0]);
  assert_eq!(
    errno(&client.query("SELECT a FROM v2").await.expect("gone")[0]),
    1146
  );
  server.stop.trigger();
}

#[hio::test]
async fn generic_binder_resolves_subqueries_and_correlated_exists() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE probe (id INT PRIMARY KEY, n INT)")
      .await
      .expect("create table")[0],
  );
  ok(
    &client
      .query("INSERT INTO probe VALUES (1, 10), (2, 20)")
      .await
      .expect("insert")[0],
  );

  let row_li = client
    .query_row("SELECT id FROM probe WHERE id IN (SELECT n / 10 FROM probe) ORDER BY id")
    .await
    .expect("in subquery");
  assert_eq!(
    row_li,
    vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
  );

  let row_li = client
    .query_row(
      "SELECT id FROM probe p WHERE EXISTS (SELECT 1 FROM probe q WHERE q.id = p.id) ORDER BY id",
    )
    .await
    .expect("correlated exists");
  assert_eq!(
    row_li,
    vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
  );
  server.stop.trigger();
}

#[hio::test]
async fn assignment_coercion_converts_literals_to_the_column_type() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  ok(
    &client
      .query("CREATE TABLE typed (id INT PRIMARY KEY, d DOUBLE, dt DATE, s VARCHAR(16))")
      .await
      .expect("create table")[0],
  );
  ok(
    &client
      .query("INSERT INTO typed VALUES (1, '2.5', '2024-01-02', 42)")
      .await
      .expect("insert literals")[0],
  );
  let row_li = client
    .query_row("SELECT id, d, dt, s FROM typed")
    .await
    .expect("select typed");
  assert_eq!(
    row_li,
    vec![vec![
      Some(b"1".to_vec()),
      Some(b"2.5".to_vec()),
      Some(b"2024-01-02".to_vec()),
      Some(b"42".to_vec()),
    ]]
  );

  let row_li = client
    .query_row("SELECT d + 1, s + 1 FROM typed")
    .await
    .expect("mixed operands");
  assert_eq!(
    row_li,
    vec![vec![Some(b"3.5".to_vec()), Some(b"43".to_vec())]]
  );
  server.stop.trigger();
}
