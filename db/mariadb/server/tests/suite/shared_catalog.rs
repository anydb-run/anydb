//! Two listeners over one storage cluster see each other's committed namespace.

use std::rc::Rc;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::AuthPlugin;
use anydb_mariadb_server::{MariaDbServer, engine::MariaDbEngine};
use anydb_tenant::TiKvTenantStore;

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{Identity, PASSWORD, USER},
};

/// Builds one plaintext login option selecting `db`.
fn opt(db: &'static str) -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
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
  client.login(identity, &opt("appdb")).await.expect("login");
  (server, client)
}

#[hio::test]
async fn a_peer_listener_reads_the_committed_namespace() {
  let cluster = MockCluster::new();
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let (server_a, mut a) = login(&cluster, &identity).await;
  let (server_b, mut b) = login(&cluster, &identity).await;

  assert_eq!(
    a.query("CREATE DATABASE shared").await.expect("create db")[0][0],
    0x00
  );
  assert_eq!(a.query("USE shared").await.expect("use")[0][0], 0x00);
  assert_eq!(
    a.query("CREATE TABLE t (id BIGINT PRIMARY KEY, v INT)")
      .await
      .expect("create table")[0][0],
    0x00
  );
  assert_eq!(
    a.query("INSERT INTO t VALUES (1, 10)")
      .await
      .expect("insert")[0][0],
    0x00
  );

  // The second listener loads the peer's database and table from the cluster.
  assert_eq!(
    b.query("USE shared").await.expect("use peer db")[0][0],
    0x00
  );
  assert_eq!(
    b.query_row("SELECT id, v FROM t ORDER BY id")
      .await
      .expect("select"),
    vec![vec![Some(b"1".to_vec()), Some(b"10".to_vec())]]
  );
  assert_eq!(
    b.query("INSERT INTO t VALUES (2, 20)")
      .await
      .expect("peer insert")[0][0],
    0x00
  );

  // The first listener observes the row the peer committed.
  assert_eq!(
    a.query_row("SELECT id, v FROM t ORDER BY id")
      .await
      .expect("select"),
    vec![
      vec![Some(b"1".to_vec()), Some(b"10".to_vec())],
      vec![Some(b"2".to_vec()), Some(b"20".to_vec())],
    ]
  );

  // Table identifiers come from the shared allocator, so a table the peer
  // creates first is still visible and writable here.
  assert_eq!(
    b.query("CREATE TABLE t2 (id INT PRIMARY KEY)")
      .await
      .expect("peer table")[0][0],
    0x00
  );
  assert_eq!(
    a.query("INSERT INTO t2 VALUES (7)")
      .await
      .expect("insert into peer table")[0][0],
    0x00
  );
  assert_eq!(
    b.query_row("SELECT id FROM t2").await.expect("peer select"),
    vec![vec![Some(b"7".to_vec())]]
  );

  server_a.stop.trigger();
  server_b.stop.trigger();
}
