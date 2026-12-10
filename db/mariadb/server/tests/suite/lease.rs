//! Connection slot release across idle parking and shutdown drain.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_mariadb_proto::AuthPlugin;
use anydb_mariadb_server::{MariaDbServer, engine::MariaDbEngine};
use hio::time::sleep;
use hio_sync::AbortSource;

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

#[hio::test]
async fn shutdown_drain_releases_the_connection_slot() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = Rc::new(harness::auth_with_limit(&identity, 1));
  let server = harness::spawn_server(
    MariaDbServer::from_shared(Rc::clone(&auth)).with_engine_factory(MariaDbEngine::try_new),
    harness::idle_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  harness::wait_idle(&server.stat).await;

  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::MariaDb,
    role_name: USER,
    database_name: DATABASE,
    tenant_hint: Some("acme"),
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  };
  let lookup = auth
    .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
    .await
    .expect("lookup");
  assert!(
    auth
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &source.token())
      .await
      .is_err(),
    "the parked session still holds its slot"
  );

  server.stop.trigger();
  harness::wait_drained(&server.stat).await;
  let mut lease = None;
  for _ in 0..100 {
    if let Ok(acquired) = auth
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &source.token())
      .await
    {
      lease = Some(acquired);
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  let lease = lease.expect("the shutdown drain must release the slot");
  auth.release_conn_lease(lease).await.expect("release slot");
}
