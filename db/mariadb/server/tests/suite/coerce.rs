//! Implicit operand coercion, assignment casts and NULL ordering at the wire.
//!
//! The sqllogictest corpus drives these paths through the line protocol; this
//! module keeps a Rust-level regression so a broken binder or assignment cast
//! fails `cargo test` even without the TypeScript runner.

use anydb_mariadb_proto::AuthPlugin;

use crate::support::{
  client::{Client, LoginOpt},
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

#[hio::test]
async fn mixed_operands_and_assignment_casts() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE coerce (i INT, u BIGINT, s VARCHAR(20), d DOUBLE)")
      .await
      .expect("create")[0][0],
    0x00
  );
  // The integer and the numeric literal are stored in the declared column
  // types: `d` keeps a float representation and `s` keeps text.
  assert_eq!(
    client
      .query("INSERT INTO coerce VALUES (2, 3, 42, 5)")
      .await
      .expect("insert")[0][0],
    0x00
  );

  let row_li = client
    .query_row("SELECT i + s, i + u, d, s FROM coerce")
    .await
    .expect("select");
  assert_eq!(
    row_li,
    vec![vec![
      Some(b"44".to_vec()),
      Some(b"5".to_vec()),
      Some(b"5.0".to_vec()),
      Some(b"42".to_vec()),
    ]]
  );

  let unsigned = client
    .query_row("SELECT CAST(4294967295 AS UNSIGNED) + 1")
    .await
    .expect("unsigned cast");
  assert_eq!(unsigned, vec![vec![Some(b"4294967296".to_vec())]]);

  server.stop.trigger();
}

#[hio::test]
async fn null_orders_first_ascending() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE null_order (v INT)")
      .await
      .expect("create")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("INSERT INTO null_order VALUES (2), (NULL), (1)")
      .await
      .expect("insert")[0][0],
    0x00
  );

  let ascending = client
    .query_row("SELECT v FROM null_order ORDER BY v")
    .await
    .expect("ascending");
  assert_eq!(
    ascending,
    vec![
      vec![None],
      vec![Some(b"1".to_vec())],
      vec![Some(b"2".to_vec())],
    ]
  );

  let descending = client
    .query_row("SELECT v FROM null_order ORDER BY v DESC")
    .await
    .expect("descending");
  assert_eq!(
    descending,
    vec![
      vec![Some(b"2".to_vec())],
      vec![Some(b"1".to_vec())],
      vec![None],
    ]
  );

  server.stop.trigger();
}
