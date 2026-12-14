//! TLS upgrade and SNI tenant routing tests.

use anydb_mariadb_proto::AuthPlugin;
use hio_cert::client::client_config_builder;
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, USER},
};

/// SNI host that routes to the test tenant.
const HOST: &str = "acme.db.local";

/// Builds one client configuration trusting `cert`.
fn client_cfg(cert: Vec<u8>) -> ClientConfig {
  let mut root = RootCertStore::empty();
  root
    .add(CertificateDer::from(cert))
    .expect("trusted certificate");
  client_config_builder()
    .expect("client TLS configuration")
    .with_root_certificates(root)
    .with_no_client_auth()
}

/// Builds one TLS login option.
fn opt() -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db: DATABASE,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: None,
    is_tls: true,
  }
}

#[hio::test]
async fn ssl_request_upgrades_and_routes_by_sni() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let (slot, cert) = harness::tls_acceptor(HOST).expect("tls acceptor");
  let server = harness::spawn_server(
    harness::server(harness::auth(&identity)).with_tls(slot, false),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.read_handshake().await.expect("handshake");
  let mut tls_client = client
    .start_tls(HOST, client_cfg(cert))
    .await
    .expect("tls upgrade");
  assert_eq!(
    tls_client.login(&identity, &opt()).await.expect("login"),
    None
  );
  assert_eq!(tls_client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn tls_listener_negotiates_before_the_handshake() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let (slot, cert) = harness::tls_acceptor(HOST).expect("tls acceptor");
  let server = harness::spawn_server(
    harness::server(harness::auth(&identity)).with_tls(slot, true),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial_tls(server.addr, HOST, client_cfg(cert))
    .await
    .expect("tls dial");
  assert_eq!(client.login(&identity, &opt()).await.expect("login"), None);
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}
