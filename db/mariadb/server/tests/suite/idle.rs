//! Idle dehydration and resume tests.

use core::time::Duration;

use anydb_mariadb_proto::{AuthPlugin, BinaryValue};
use hio::time::sleep;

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

#[hio::test]
async fn open_transaction_keeps_the_session_hot() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::idle_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(client.query("BEGIN").await.expect("begin")[0][0], 0x00);
  sleep(Duration::from_millis(30)).await;
  assert_eq!(
    server.stat.idle(),
    0,
    "an open transaction must stay active"
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  assert_eq!(client.query("COMMIT").await.expect("commit")[0][0], 0x00);
  harness::wait_idle(&server.stat).await;
  client.quit().await.expect("quit");
  harness::wait_drained(&server.stat).await;
  server.stop.trigger();
}

#[hio::test]
async fn parked_session_restores_variables_and_prepared_statements() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::idle_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("SET max_execution_time = 321")
      .await
      .expect("set")[0][0],
    0x00
  );
  harness::wait_idle(&server.stat).await;
  let row_li = client
    .query_row("SHOW max_execution_time")
    .await
    .expect("show after resume");
  assert_eq!(row_li[0][0].as_deref(), Some(b"321".as_slice()));

  harness::wait_idle(&server.stat).await;
  let prepared = client.prepare("SELECT ?").await.expect("prepare");
  harness::wait_idle(&server.stat).await;
  let frame_li = client
    .execute(prepared.stmt_id, &[BinaryValue::Raw(b"hi")])
    .await
    .expect("execute after resume");
  let row_li = result_row(frame_li, true);
  assert_eq!(row_li[0][0].as_deref(), Some(b"hi".as_slice()));

  client.quit().await.expect("quit");
  harness::wait_drained(&server.stat).await;
  server.stop.trigger();
}
