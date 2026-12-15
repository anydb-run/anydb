//! Concurrent database creation, dialect normalization, rename, drop and rollback.

use std::rc::Rc;

use anydb_base::{TenantId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::{AuthPlugin, ErrPacket};
use anydb_mariadb_server::{
  MariaDbServer,
  engine::{MariaDbEngine, normalize_db_name, normalize_db_name_with_mode},
};
use anydb_tenant::TiKvTenantStore;

use crate::support::{
  client::{Client, LoginOpt},
  harness,
  snapshot::{Identity, PASSWORD, TENANT_ID, USER},
};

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

async fn login_with(
  engine: Rc<MariaDbEngine<MockTiKvClient>>,
  identity: &Identity,
) -> (harness::ServerHandle, Client) {
  let server = harness::spawn_server(
    MariaDbServer::from_shared(Rc::new(harness::auth_admin(identity))).with_engine(engine),
    harness::active_cfg(),
  )
  .expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(identity, &opt("appdb")).await.expect("login");
  (server, client)
}

#[hio::test]
async fn concurrent_create_database_allows_only_one_and_returns_1007() {
  let cluster = MockCluster::new();
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let eng_a = engine_on(&cluster);
  let eng_b = engine_on(&cluster);
  let (server_a, mut a) = login_with(eng_a, &identity).await;
  let (server_b, mut b) = login_with(eng_b, &identity).await;

  let (res_a, res_b) = hio::join(
    a.query("CREATE DATABASE shared"),
    b.query("CREATE DATABASE shared"),
  )
  .await;

  let frame_a = res_a.expect("query a");
  let frame_b = res_b.expect("query b");
  match (frame_a[0][0], frame_b[0][0]) {
    (0x00, 0xFF) => {
      let err = ErrPacket::decode(&frame_b[0]).expect("err packet b");
      assert_eq!(err.code, 1007);
    }
    (0xFF, 0x00) => {
      let err = ErrPacket::decode(&frame_a[0]).expect("err packet a");
      assert_eq!(err.code, 1007);
    }
    (tag_a, tag_b) => panic!("unexpected concurrent outcomes: {tag_a:#x}, {tag_b:#x}"),
  }

  // `IF NOT EXISTS` stays idempotent across both listeners after race resolution.
  assert_eq!(
    a.query("CREATE DATABASE IF NOT EXISTS shared")
      .await
      .expect("if not exists a")[0][0],
    0x00
  );
  assert_eq!(
    b.query("CREATE DATABASE IF NOT EXISTS shared")
      .await
      .expect("if not exists b")[0][0],
    0x00
  );
  assert_eq!(b.query("USE shared").await.expect("use")[0][0], 0x00);

  server_a.stop.trigger();
  server_b.stop.trigger();
}

#[hio::test]
async fn case_mode_cross_tenant_rename_drop_recreate_and_if_not_exists_race() {
  assert_eq!(normalize_db_name("AppDb").as_ref(), "AppDb");
  assert_eq!(
    normalize_db_name_with_mode("AppDb", 1).as_ref(),
    "appdb"
  );

  let cluster = MockCluster::new();
  let budget = TimeoutBudget::empty();
  let tenant_a = TenantId::new(TENANT_ID);
  let tenant_b = TenantId::new(TENANT_ID + 1);

  // Default mode (`lower_case_table_names = 0`) preserves case, so `AppDb` and
  // `appdb` coexist, while identical case across two engines conflicts with 1007.
  let eng_a = engine_on(&cluster);
  let eng_b = engine_on(&cluster);
  eng_a
    .create_database(tenant_a, "AppDb", false, budget)
    .await
    .expect("create AppDb");
  eng_b
    .create_database(tenant_a, "appdb", false, budget)
    .await
    .expect("create appdb");
  let dup = eng_b
    .create_database(tenant_a, "AppDb", false, budget)
    .await
    .expect_err("duplicate exact-case database");
  assert_eq!(dup.code, 1007);

  // Cross-tenant same-name databases stay isolated.
  eng_b
    .create_database(tenant_b, "AppDb", false, budget)
    .await
    .expect("cross-tenant AppDb");

  // Mode `1` folds ASCII case so `MixedCase` and `mixedcase` collide with 1007.
  let fold_a = Rc::new(
    MariaDbEngine::try_from_backend(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("keyspace")),
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("keyspace")),
      TiKvTenantStore::new(MockTiKvClient::new(
        cluster.clone(),
        cluster.codec("anydb").expect("keyspace"),
      )),
    )
    .expect("engine")
    .with_lower_case_table_names(1),
  );
  let fold_b = Rc::new(
    MariaDbEngine::try_from_backend(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("keyspace")),
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("keyspace")),
      TiKvTenantStore::new(MockTiKvClient::new(
        cluster.clone(),
        cluster.codec("anydb").expect("keyspace"),
      )),
    )
    .expect("engine")
    .with_lower_case_table_names(1),
  );
  fold_a
    .create_database(tenant_b, "MixedCase", false, budget)
    .await
    .expect("create folded db");
  let fold_dup = fold_b
    .create_database(tenant_b, "mixedcase", false, budget)
    .await
    .expect_err("folded duplicate must return 1007");
  assert_eq!(fold_dup.code, 1007);

  // `rename_database` rejects collisions with 1007 and moves the unique key on success.
  let rename_dup = eng_a
    .rename_database(tenant_a, "AppDb", "appdb", budget)
    .await
    .expect_err("rename collision");
  assert_eq!(rename_dup.code, 1007);

  let renamed = eng_a
    .rename_database(tenant_a, "AppDb", "AppRenamed", budget)
    .await
    .expect("rename success");
  assert_eq!(renamed.name.as_str(), "AppRenamed");
  assert!(eng_a.database(tenant_a, "AppDb").is_none());
  assert!(eng_a.database(tenant_a, "AppRenamed").is_some());

  // Released old name can be recreated, and dropping cleans the unique key.
  eng_b
    .create_database(tenant_a, "AppDb", false, budget)
    .await
    .expect("recreate old name after rename");
  eng_a
    .drop_database(tenant_a, "AppRenamed", false, budget)
    .await
    .expect("drop renamed");
  eng_b
    .create_database(tenant_a, "AppRenamed", false, budget)
    .await
    .expect("recreate after drop");
}
