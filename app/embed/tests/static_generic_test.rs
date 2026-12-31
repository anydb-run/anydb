//! Static generic exports and end-to-end runs of the embedded assembly.

#![cfg(feature = "pg")]
#![recursion_limit = "256"]
use std::{error, rc::Rc, time::Duration};

use anydb::open_protocol_server;
use anydb_base::{SqlDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig as PgConfig, EmbedSqlSession, EngineCtx, KvOpener, SessionHandle,
  auth::try_session_identity, cdc_feed::BackgroundCdcFeed as PgBackgroundCdcFeed,
};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::ServerCfg;
use anydb_tenant::TenantPlane;
use hio::{MockRuntime, Runtime};
use hio_exec::sleep;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Formats one PostgreSQL diagnostic into a boxed test error.
fn pg_err(diag: Box<SqlDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", diag.message, diag.sqlstate).into()
}

#[test]
fn facade_runs_pg_session_and_generic_opener() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    let engine: EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>> =
      EngineCtx::from_backend_with_plane(store, plane, &PgConfig::default())?;
    let (org, database, role) = engine
      .seed("acme", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let identity = try_session_identity(&org, &database, &role)
      .expect("session identity requires non-zero tenant and role ids");
    let engine = Rc::new(engine);

    let mut session = SessionHandle::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>::new(
      Rc::clone(&engine),
      identity.clone(),
      true,
    );
    let out = session.execute("SELECT 1 AS one").await.map_err(pg_err)?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"1".as_slice()));

    let opener: KvOpener<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, PgBackgroundCdcFeed> =
      KvOpener::new(Rc::clone(&engine));
    let opened = opener.open_session(&identity, true).await.map_err(pg_err)?;
    assert_eq!(opened.auth().principal_name.as_ref(), "root");
    let repl = opener.open_repl(&identity).await.map_err(pg_err)?;
    drop(repl);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn facade_verifies_write_read_cancel_and_shutdown() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    let engine: EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>> =
      EngineCtx::from_backend_with_plane(store, plane, &PgConfig::default())?;
    let instance = AnyDbBuilder::new(PgConfig::default())
      .build_with_engine::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, PgBackgroundCdcFeed>(
        engine,
        Tso::ZERO,
      )
      .await?;
    let eng = instance.engine_handle();
    let _srv =
      open_protocol_server::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, PgBackgroundCdcFeed>(
        Rc::clone(&eng),
        Some("anydb"),
        ServerCfg::default(),
        NetCfg::default(),
      )?;
    let (org, database, role) = eng
      .seed("acme", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let identity =
      try_session_identity(&org, &database, &role).map_err(|_| "missing session identity")?;

    let mut writer = SessionHandle::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>::new(
      Rc::clone(&eng),
      identity.clone(),
      true,
    );
    writer
      .execute("CREATE TABLE items (id int8 PRIMARY KEY, val text)")
      .await
      .map_err(pg_err)?;
    writer
      .execute("INSERT INTO items VALUES (1, 'ok')")
      .await
      .map_err(pg_err)?;

    let mut reader = SessionHandle::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>::new(
      Rc::clone(&eng),
      identity.clone(),
      true,
    );
    let out = reader
      .execute("SELECT val FROM items WHERE id = 1")
      .await
      .map_err(pg_err)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"ok".as_slice()));

    let abort = AbortSource::new();
    let token = abort.token();
    let mut sleeper = EmbedSqlSession::new(Rc::clone(&eng), identity.clone());
    let cancel = hio::spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      abort.abort();
    });
    let diag = sleeper
      .execute_simple("SELECT pg_sleep(5)", TimeoutBudget::empty(), &token)
      .await
      .err()
      .ok_or("expected statement cancellation")?;
    assert_eq!(diag.sqlstate, "57014");
    let _ = cancel.await;

    // Release the old sessions, protocol server and engine handle before shutdown
    // so no reference keeps a stale session or engine alive across the restart.
    drop((sleeper, reader, writer, _srv, eng));

    instance.shutdown().await?;

    // Reassembling the instance proves shutdown released the process singleton slot.
    let reopened_store = cluster.scoped_by_name("anydb")?;
    let reopened_plane = Rc::new(TenantPlane::new(reopened_store.clone())?);
    let reopened: EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>> =
      EngineCtx::from_backend_with_plane(reopened_store, reopened_plane, &PgConfig::default())?;
    let reopened_instance = AnyDbBuilder::new(PgConfig::default())
      .with_seed(false)
      .build_with_engine::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, PgBackgroundCdcFeed>(
        reopened,
        Tso::ZERO,
      )
      .await?;
    let reopened_eng = reopened_instance.engine_handle();
    let reopened_srv =
      open_protocol_server::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, PgBackgroundCdcFeed>(
        Rc::clone(&reopened_eng),
        Some("anydb"),
        ServerCfg::default(),
        NetCfg::default(),
      )?;
    let mut persisted = SessionHandle::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>::new(
      Rc::clone(&reopened_eng),
      identity,
      true,
    );
    let out = persisted
      .execute("SELECT val FROM items WHERE id = 1")
      .await
      .map_err(pg_err)?;
    assert_eq!(out.row_li[0][0].as_deref(), Some(b"ok".as_slice()));
    drop((persisted, reopened_srv, reopened_eng));
    reopened_instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
