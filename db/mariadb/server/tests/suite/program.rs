//! Persisted routines, views and triggers over the wire.

use std::rc::Rc;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::{AuthPlugin, ErrPacket, OkPacket, SERVER_STATUS_MORE_RESULTS_EXISTS};
use anydb_mariadb_server::{MariaDbServer, engine::MariaDbEngine};
use anydb_tenant::TiKvTenantStore;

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

#[hio::test]
async fn procedure_call_returns_its_result_set() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("CREATE PROCEDURE p() BEGIN SELECT 7; END")
      .await
      .expect("create procedure")[0][0],
    0x00
  );
  let row_li = client.query_row("CALL p()").await.expect("call");
  assert_eq!(row_li.len(), 1);
  assert_eq!(row_li[0][0].as_deref(), Some(b"7".as_slice()));

  let frame_li = client
    .query("CREATE PROCEDURE p() BEGIN SELECT 8; END")
    .await
    .expect("duplicate");
  assert_eq!(errno(&frame_li[0]), 1050);
  assert_eq!(
    client.query("DROP PROCEDURE p").await.expect("drop")[0][0],
    0x00
  );
  let frame_li = client.query("CALL p()").await.expect("call dropped");
  assert_eq!(errno(&frame_li[0]), 1305);
  server.stop.trigger();
}

#[hio::test]
async fn procedure_call_streams_multiple_result_sets() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("CREATE PROCEDURE two() BEGIN SELECT 1; SELECT 2; END")
      .await
      .expect("create procedure")[0][0],
    0x00
  );
  let set_li = client.query_multi("CALL two()").await.expect("call");
  assert_eq!(set_li.len(), 2);
  let first = result_row(set_li[0].clone(), false);
  let second = result_row(set_li[1].clone(), false);
  assert_eq!(first[0][0].as_deref(), Some(b"1".as_slice()));
  assert_eq!(second[0][0].as_deref(), Some(b"2".as_slice()));
  let first_status = OkPacket::decode(set_li[0].last().expect("first terminator"))
    .expect("terminator")
    .status;
  let second_status = OkPacket::decode(set_li[1].last().expect("second terminator"))
    .expect("terminator")
    .status;
  assert_ne!(first_status & SERVER_STATUS_MORE_RESULTS_EXISTS, 0);
  assert_eq!(second_status & SERVER_STATUS_MORE_RESULTS_EXISTS, 0);
  server.stop.trigger();
}

#[hio::test]
async fn procedure_parameters_bind_in_declaration_order() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("CREATE PROCEDURE noop(IN x INT) BEGIN SELECT 1; END")
      .await
      .expect("create procedure")[0][0],
    0x00
  );
  assert_eq!(
    client.query_row("CALL noop(3)").await.expect("call").len(),
    1
  );
  let frame_li = client.query("CALL noop()").await.expect("too few");
  assert_eq!(errno(&frame_li[0]), 1318);
  server.stop.trigger();
}

#[hio::test]
async fn views_and_triggers_persist_and_drop() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  assert_eq!(
    client
      .query("CREATE TABLE trg (id INT PRIMARY KEY)")
      .await
      .expect("create table")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("CREATE VIEW v AS SELECT 1")
      .await
      .expect("create view")[0][0],
    0x00
  );
  let frame_li = client
    .query("CREATE VIEW v AS SELECT 2")
    .await
    .expect("duplicate view");
  assert_eq!(errno(&frame_li[0]), 1050);
  assert_eq!(
    client.query("DROP VIEW v").await.expect("drop view")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("DROP VIEW IF EXISTS v")
      .await
      .expect("drop missing view")[0][0],
    0x00
  );

  assert_eq!(
    client
      .query("CREATE TRIGGER trg_ins BEFORE INSERT ON trg FOR EACH ROW BEGIN SELECT 1; END")
      .await
      .expect("create trigger")[0][0],
    0x00
  );
  let frame_li = client
    .query("CREATE TRIGGER trg_ins BEFORE INSERT ON trg FOR EACH ROW BEGIN SELECT 2; END")
    .await
    .expect("duplicate trigger");
  assert_eq!(errno(&frame_li[0]), 1050);
  assert_eq!(
    client
      .query("DROP TRIGGER trg_ins")
      .await
      .expect("drop trigger")[0][0],
    0x00
  );
  assert_eq!(
    client
      .query("DROP TRIGGER IF EXISTS trg_ins")
      .await
      .expect("drop missing trigger")[0][0],
    0x00
  );
  server.stop.trigger();
}

/// Builds one storage engine over a shared cluster.
fn engine_on(cluster: &MockCluster) -> Rc<MariaDbEngine<MockTiKvClient>> {
  let codec = cluster.codec("anydb").expect("keyspace");
  let sys = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
  Rc::new(
    MariaDbEngine::try_from_backend(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      MockTiKvClient::new(cluster.clone(), codec),
      sys,
    )
    .expect("storage engine"),
  )
}

/// Logs one client into a listener sharing `cluster`.
async fn login(cluster: &MockCluster, identity: &Identity) -> (harness::ServerHandle, Client) {
  let server = harness::spawn_server(
    MariaDbServer::from_shared(Rc::new(harness::auth_admin(identity)))
      .with_engine(engine_on(cluster)),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(identity, &opt()).await.expect("login");
  (server, client)
}

#[hio::test]
async fn a_peer_listener_calls_a_persisted_procedure() {
  let cluster = MockCluster::new();
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let (server_a, mut a) = login(&cluster, &identity).await;
  let (server_b, mut b) = login(&cluster, &identity).await;
  assert_eq!(
    a.query("CREATE PROCEDURE peer() BEGIN SELECT 11; END")
      .await
      .expect("create procedure")[0][0],
    0x00
  );
  let row_li = b.query_row("CALL peer()").await.expect("peer call");
  assert_eq!(row_li[0][0].as_deref(), Some(b"11".as_slice()));
  assert_eq!(
    a.query("DROP PROCEDURE peer").await.expect("drop")[0][0],
    0x00
  );
  let frame_li = b.query("CALL peer()").await.expect("peer call after drop");
  assert_eq!(errno(&frame_li[0]), 1305);
  server_a.stop.trigger();
  server_b.stop.trigger();
}
