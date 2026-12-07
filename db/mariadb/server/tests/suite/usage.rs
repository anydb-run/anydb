//! SaaS usage slice reporting test.

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_mariadb_proto::AuthPlugin;
use anydb_mariadb_server::MariaDbServer;
use anydb_usage::channel_pair;
use hio_sync::AbortSource;

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, ROLE_ID, TENANT_ID, USER},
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
async fn usage_slice_reports_the_session_delta() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let (sender, mut receiver) = channel_pair(64);
  let server = harness::spawn_server(
    MariaDbServer::new(harness::auth(&identity))
      .with_usage(sender)
      .with_node_id(9),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  let _ = client.query("SELECT 1").await.expect("query");
  client.quit().await.expect("quit");
  harness::wait_drained(&server.stat).await;

  let source = AbortSource::new();
  let mut slice = None;
  while slice.is_none() {
    if let Some(record) = receiver
      .recv(TimeoutBudget::empty(), &source.token())
      .await
      .expect("usage recv")
    {
      slice = Some(record);
    }
  }
  let slice = slice.expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::MariaDb));
  assert_eq!(slice.node_id, 9);
  assert_eq!(slice.tenant_id, TENANT_ID);
  assert_eq!(slice.role_id, ROLE_ID);
  assert!(slice.net_byte_cnt > 0);
  assert!(slice.read_op_cnt >= 1);
  server.stop.trigger();
}
