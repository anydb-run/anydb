//! Idle dehydration and resume tests.

use core::time::Duration;
use std::rc::Rc;

use anydb_mariadb_proto::{AuthPlugin, BinaryValue};
use anydb_mariadb_server::MariaDbServer;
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

#[hio::test]
async fn deep_dehydration_releases_the_session_and_rebuilds_its_state() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = MariaDbServer::from_shared(Rc::new(harness::auth(&identity)))
    .with_engine(harness::engine())
    .with_deep_idle(Duration::from_millis(5));
  let handle = harness::spawn_server(server, harness::idle_cfg()).expect("server");
  let mut client = Client::dial(handle.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("SET max_execution_time = 456")
      .await
      .expect("set")[0][0],
    0x00
  );
  harness::wait_idle(&handle.stat).await;
  for _ in 0..200 {
    if handle.deep_dehydrate_cnt.get() > 0 {
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    handle.deep_dehydrate_cnt.get() > 0,
    "the parked session must release its boxed state"
  );

  let row_li = client
    .query_row("SHOW max_execution_time")
    .await
    .expect("resume after deep dehydration");
  assert_eq!(row_li[0][0].as_deref(), Some(b"456".as_slice()));

  client.quit().await.expect("quit");
  harness::wait_drained(&handle.stat).await;
  handle.stop.trigger();
}

#[hio::test]
async fn parked_sessions_share_one_interned_identity() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let handle = harness::spawn(harness::auth(&identity), harness::idle_cfg()).expect("server");
  let mut first = Client::dial(handle.addr).await.expect("dial first");
  first.login(&identity, &opt()).await.expect("login first");
  let mut second = Client::dial(handle.addr).await.expect("dial second");
  second.login(&identity, &opt()).await.expect("login second");
  assert_eq!(first.ping().await.expect("ping first")[0], 0x00);
  assert_eq!(second.ping().await.expect("ping second")[0], 0x00);
  for _ in 0..400 {
    if handle.stat.idle() == 2 {
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(handle.stat.idle(), 2, "both connections must park");

  assert_eq!(
    handle.identities.len(),
    1,
    "equal identities must share one parked handle"
  );
  first.quit().await.expect("quit first");
  second.quit().await.expect("quit second");
  harness::wait_drained(&handle.stat).await;
  handle.stop.trigger();
}
