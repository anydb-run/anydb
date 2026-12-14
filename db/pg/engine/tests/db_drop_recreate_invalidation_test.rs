//! Regression tests for delayed `DatabaseDropped` invalidations arriving
//! after a same-name database with deterministic `DatabaseId` is recreated.

mod support;
use std::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::Poll,
};

use anydb_base::{DatabaseId, EngineKind, TenantId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, PgTenantAuth, RuntimeInvalidation, engine::seed_id,
};
use anydb_pg_proto::{PgResult, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn exec_all(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  batch: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn login(
  auth: &PgTenantAuth<MockTiKvClient>,
  tenant: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn poll_once<F: Future>(mut fut: Pin<&mut F>) -> Poll<F::Output> {
  poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await
}

async fn poll_ready<F: Future>(mut fut: Pin<&mut F>) -> F::Output {
  poll_fn(|cx| fut.as_mut().poll(cx)).await
}

async fn setup_recreated_site_db(
  tenant_name: &str,
) -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    TenantId,
    DatabaseId,
    Tso,
    PgTenantAuth<MockTiKvClient>,
  ),
  String,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  let (tenant, .., admin_role) = engine
    .seed(tenant_name, "postgres", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let tenant_id = tenant.tenant_id;
  let db_id = DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), "site$0"));

  let _ = engine
    .create_database(tenant_id, "site$0", admin_role.role_id)
    .await
    .map_err(|e| e.to_string())?;
  let drop_ts = engine
    .probe()
    .kv
    .delete_database_ts(tenant_id, db_id, TimeoutBudget::empty())
    .await
    .map_err(|e| e.to_string())?;
  engine
    .probe()
    .dir
    .borrow_mut()
    .drop_database(tenant_id, db_id);
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::DatabaseDropped { tenant_id, db_id },
    drop_ts,
  ));

  let recreated = engine
    .create_database(tenant_id, "site$0", admin_role.role_id)
    .await
    .map_err(|e| e.to_string())?;
  assert_eq!(recreated.db_id, db_id);
  let auth =
    PgTenantAuth::new(Rc::clone(&engine), 0, Some(tenant_name)).map_err(|e| e.to_string())?;
  Ok((engine, tenant_id, db_id, drop_ts, auth))
}

#[test]
fn stale_database_dropped_after_recreate_keeps_public_schema() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, tenant_id, db_id, drop_ts, auth) =
      setup_recreated_site_db("drop_recreate_keep").await?;
    let site_id = login(&auth, "drop_recreate_keep", "admin", "site$0").await?;
    let mut site_sess = EmbedSqlSession::new(Rc::clone(&engine), site_id);
    // The server opener loads the database scope after SCRAM; a direct test
    // session performs the same deferred load before its first statement.
    engine
      .ensure_db_loaded(tenant_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert!(engine.db_loaded(tenant_id, db_id));

    // Delayed CDC DatabaseDropped from before recreation arrives mid-DDL.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { tenant_id, db_id },
      drop_ts,
    ));

    assert!(engine.db_loaded(tenant_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(tenant_id, db_id, "public")
        .is_some(),
      "stale DatabaseDropped must not evict public schema of recreated DB"
    );
    exec_all(
      &mut site_sess,
      "CREATE TABLE t1(id bigint PRIMARY KEY);
       CREATE FUNCTION fn1() RETURNS bigint LANGUAGE sql AS $$ SELECT 7 $$;",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn stale_database_dropped_during_inflight_reload_allows_recreated_db() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, tenant_id, db_id, drop_ts, _auth) =
      setup_recreated_site_db("drop_recreate_inflight").await?;
    // Simulate a worker core that saw the drop (or starts cold) and loads the recreated DB.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { tenant_id, db_id },
      drop_ts,
    ));
    let mut load = pin!(engine.ensure_db_loaded(tenant_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(load.as_mut()).await.is_pending());

    // Delayed DatabaseDropped (drop_ts < read_ts of recreated load) arrives mid-load.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { tenant_id, db_id },
      drop_ts,
    ));
    assert!(poll_ready(load.as_mut()).await.map_err(|e| e.to_string())?);
    assert!(engine.db_loaded(tenant_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .schema(tenant_id, db_id, "public")
        .is_some(),
      "post-drop snapshot with read_ts > drop_ts must publish public schema"
    );
    Ok(())
  })
}

#[test]
fn newer_database_dropped_still_evicts_and_blocks_resurrection() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let (engine, tenant_id, db_id, _old_drop_ts, auth) =
      setup_recreated_site_db("drop_recreate_real").await?;
    let site_id = login(&auth, "drop_recreate_real", "admin", "site$0").await?;
    let mut site_sess = EmbedSqlSession::new(Rc::clone(&engine), site_id);
    exec_all(&mut site_sess, "CREATE TABLE items(id bigint PRIMARY KEY)").await?;

    let pre_drop_gen = engine.db_inv_gen(tenant_id, db_id);
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Database { tenant_id, db_id },
      Tso::new(pre_drop_gen + 10),
    ));
    let mut stale_load = pin!(engine.ensure_db_loaded(tenant_id, db_id, TimeoutBudget::empty()));
    assert!(poll_once(stale_load.as_mut()).await.is_pending());

    let newer_drop_ts = engine
      .probe()
      .kv
      .delete_database_ts(tenant_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { tenant_id, db_id },
      newer_drop_ts,
    ));
    assert!(!engine.db_loaded(tenant_id, db_id));
    let _ = poll_ready(stale_load.as_mut())
      .await
      .map_err(|e| e.to_string())?;
    assert!(!engine.db_loaded(tenant_id, db_id));
    assert!(
      engine
        .probe()
        .dir
        .borrow()
        .table(tenant_id, db_id, "items")
        .is_none(),
      "pre-drop snapshot with read_ts <= drop_ts must not resurrect dropped DB"
    );
    Ok(())
  })
}
