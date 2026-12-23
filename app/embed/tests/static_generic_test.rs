//! Static generic exports and end-to-end runs of the embedded assembly.

#![recursion_limit = "256"]
use std::{error, rc::Rc};

use anydb_base::{SqlDiag, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig as PgConfig, AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, KvOpener,
  PgOrgAuth, SessionHandle, cdc_feed::BackgroundCdcFeed as PgBackgroundCdcFeed, session_identity,
};
use anydb_runtime::{BackgroundCdcFeed, CdcFeedSpi, CoreClusterRuntime, CoreKeyspaceSet};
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
  let _ = assert_feed::<BackgroundCdcFeed> as fn();
  let _ = assert_feed::<MockCdcFeed> as fn();
  let _: Option<CoreClusterRuntime<ScopedMemKvStore, BackgroundCdcFeed>> = None;
  let _: Option<CoreKeyspaceSet<ScopedMemKvStore>> = None;
}

#[test]
fn facade_runs_pg_session_and_generic_opener() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let engine: EngineCtx<ScopedMemKvStore> =
      EngineCtx::from_backend(store, &PgConfig::default())?;
    let (org, database, role) = engine
      .seed("acme", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let identity = session_identity(&org, &database, &role);
    let engine = Rc::new(engine);

    let mut session =
      SessionHandle::<ScopedMemKvStore>::new(Rc::clone(&engine), identity.clone(), true);
    let out = session.execute("SELECT 1 AS one").await.map_err(pg_err)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));

    let opener: KvOpener<ScopedMemKvStore, PgBackgroundCdcFeed> =
      KvOpener::new(Rc::clone(&engine))?;
    let opened = opener.open_session(&identity, true).await.map_err(pg_err)?;
    assert_eq!(opened.auth().principal_name.as_ref(), "root");
    let repl = opener.open_repl(&identity).await.map_err(pg_err)?;
    drop(repl);
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn facade_exports_generic_engine_handles() {
  let _: Option<EmbedSqlSession<ScopedMemKvStore>> = None;
  let _: Option<PgOrgAuth<ScopedMemKvStore>> = None;
  let _: Option<EmbedReplBackend<ScopedMemKvStore, PgBackgroundCdcFeed>> = None;
  let _: Option<AnyDbInstance<ScopedMemKvStore, PgBackgroundCdcFeed>> = None;
}
