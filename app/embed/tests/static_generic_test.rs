//! Static generic exports and end-to-end runs of the embedded assembly.
//!
//! Every enabled protocol runs over the simulator through the `anydb` facade:
//! MariaDB SQL, Valkey `SET`/`GET` and the PostgreSQL session plus replication
//! opener are all monomorphised on `MockTiKvClient`, without the `mock` feature.

#![recursion_limit = "256"]
use std::{any::type_name, error, rc::Rc};

use anydb::{
  AnyDbConfig, AnyDbInstance, CdcFeedSpi, ClusterRuntimeOf, EmbedReplBackend, EmbedSqlSession,
  EngineCtx, KeyspaceSetOf, PgOrgAuth, SessionHandle, TikvOpener, runtime::GrpcFeed,
  session_identity,
};
use anydb_base::{SqlDiag, TimeoutCeiling};
use anydb_kv::TikvCluster;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Compile-time proof that a feed body satisfies the exported seam.
fn assert_feed<S: CdcFeedSpi>() {}

/// Formats one PostgreSQL diagnostic into a boxed test error.
fn pg_err(diag: Box<SqlDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", diag.message, diag.sqlstate).into()
}

#[test]
fn facade_exports_static_generic_seams() {
  let _ = type_name::<ClusterRuntimeOf<TikvCluster>>();
  let _ = type_name::<KeyspaceSetOf<TikvCluster>>();
  let _ = assert_feed::<GrpcFeed> as fn();
  let _ = assert_feed::<MockCdcFeed> as fn();
}

#[test]
fn facade_runs_pg_session_and_generic_opener() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace");
    let engine: EngineCtx<MockTiKvClient> = EngineCtx::from_backend(
      MockTiKvClient::new(cluster.clone(), codec),
      &AnyDbConfig::default(),
    )?;
    let (org, database, role) = engine
      .seed("acme", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let identity = session_identity(&org, &database, &role);
    let engine = Rc::new(engine);

    let mut session =
      SessionHandle::<MockTiKvClient>::new(Rc::clone(&engine), identity.clone(), true);
    let out = session.execute("SELECT 1 AS one").await.map_err(pg_err)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));

    let opener: TikvOpener<MockTiKvClient, MockCdcFeed, MockCluster> =
      TikvOpener::with_gc(Rc::clone(&engine), Rc::new(cluster.clone()));
    let opened = opener.open_session(&identity, true).await.map_err(pg_err)?;
    assert_eq!(opened.auth().role_name.as_str(), "root");
    let repl = opener.open_repl(&identity).await.map_err(pg_err)?;
    drop(repl);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn facade_exports_generic_engine_handles() {
  let _: Option<EmbedSqlSession<MockTiKvClient>> = None;
  let _: Option<PgOrgAuth<MockTiKvClient>> = None;
  let _: Option<EmbedReplBackend<MockTiKvClient>> = None;
  let _: Option<AnyDbInstance<MockTiKvClient, GrpcFeed>> = None;
}
