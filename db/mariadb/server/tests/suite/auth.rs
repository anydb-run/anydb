//! Handshake, plugin negotiation, host ACL and tenant routing tests.

use anydb_base::{AuthCredential, EngineKind, Error as BaseError, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_mariadb_proto::{AuthPlugin, verify_client_ed25519};
use anydb_mariadb_server::MariaDbServer;
use hio_sync::AbortSource;

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, USER},
};

/// Builds one plaintext login option.
fn opt<'a>(
  user: &'a str,
  db: &'a str,
  tenant: Option<&'a str>,
  claim: Option<AuthPlugin>,
) -> LoginOpt<'a> {
  LoginOpt {
    user,
    db,
    password: PASSWORD,
    claim,
    claim_name: None,
    tenant_attr: tenant,
    is_tls: false,
  }
}

#[hio::test]
async fn handshake_advertises_the_native_plugin() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.read_handshake().await.expect("handshake");
  let info = client.handshake().expect("handshake info");
  assert_eq!(info.plugin, "mysql_native_password");
  assert_eq!(info.scramble.len(), 20);
  assert!(info.connection_id >= 1);
  server.stop.trigger();
}

#[hio::test]
async fn native_password_login_succeeds() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn caching_sha2_password_login_succeeds() {
  let identity = Identity::new(AuthPlugin::CachingSha2Password);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn client_ed25519_login_succeeds() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn auth_switch_renegotiates_the_credential_plugin() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  let claimed = opt(
    USER,
    DATABASE,
    Some("acme"),
    Some(AuthPlugin::MysqlNativePassword),
  );
  assert_eq!(
    client.login(&identity, &claimed).await.expect("login"),
    None
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn wrong_password_is_rejected_with_access_denied() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  let mut denied = opt(USER, DATABASE, None, None);
  denied.password = "wrong";
  assert_eq!(
    client.login(&identity, &denied).await.expect("login"),
    Some(1045)
  );
  server.stop.trigger();
}

#[hio::test]
async fn host_acl_accepts_wildcard_and_single_byte_patterns() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_acl(&identity, &["10.0.0.%", "127.0.0._"]);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn host_acl_accepts_the_exact_peer_address() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_acl(&identity, &["127.0.0.1"]);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn host_acl_rejects_a_foreign_address() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_with_acl(&identity, &["10.0.0.%", "192.168.0.1"]);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    Some(1045)
  );
  server.stop.trigger();
}

#[hio::test]
async fn deployment_default_tenant_routes_without_a_hint() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn_server(
    MariaDbServer::new(harness::auth(&identity)).with_default_tenant("acme"),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, None, None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn compound_user_name_routes_to_the_tenant() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt("alice@acme", DATABASE, None, None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn tenant_connection_attribute_routes_to_the_tenant() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn aborted_lease_acquisition_does_not_hold_a_slot() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth(&identity);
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
    .expect("resolve");
  let aborted = AbortSource::new();
  aborted.abort();
  assert!(matches!(
    auth
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &aborted.token())
      .await,
    Err(BaseError::Canceled)
  ));
}

#[test]
fn ed25519_verifier_accepts_a_switch_scramble() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let scramble = [0xabu8; 32];
  let response = identity.sign(&scramble);
  let AuthCredential::Ed25519(public) = identity.credential else {
    panic!("expected ed25519 credential");
  };
  assert!(verify_client_ed25519(&public, &scramble, &response));
}

#[hio::test]
async fn role_without_credential_logs_in_through_an_ed25519_host_acl() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let acl_credential = identity.credential.clone();
  let auth =
    harness::auth_with_credentials(&identity, AuthCredential::None, "127.0.0.1", acl_credential);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn role_without_credential_logs_in_through_a_native_host_acl() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let acl_credential = identity.credential.clone();
  let auth =
    harness::auth_with_credentials(&identity, AuthCredential::None, "127.0.0.1", acl_credential);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn host_acl_plugin_overrides_a_native_role_plugin() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let role_credential = Identity::new(AuthPlugin::MysqlNativePassword).credential;
  let acl_credential = identity.credential.clone();
  let auth =
    harness::auth_with_credentials(&identity, role_credential, "127.0.0.1", acl_credential);
  let server = harness::spawn(auth, harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  assert_eq!(
    client
      .login(&identity, &opt(USER, DATABASE, Some("acme"), None))
      .await
      .expect("login"),
    None
  );
  server.stop.trigger();
}

#[hio::test]
async fn unknown_client_plugin_falls_back_to_an_auth_switch() {
  let identity = Identity::new(AuthPlugin::ClientEd25519);
  let server = harness::spawn(harness::auth(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  let mut claimed = opt(USER, DATABASE, Some("acme"), None);
  claimed.claim_name = Some("unsupported_plugin");
  assert_eq!(
    client.login(&identity, &claimed).await.expect("login"),
    None
  );
  assert_eq!(client.ping().await.expect("ping")[0], 0x00);
  server.stop.trigger();
}

#[hio::test]
async fn auth_rejects_a_foreign_engine() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth(&identity);
  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: USER,
    database_name: DATABASE,
    tenant_hint: Some("acme"),
    sni_host: None,
    is_tls: false,
    default_tenant: None,
  };
  assert!(
    auth
      .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
      .await
      .is_err()
  );
}
