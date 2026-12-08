//! Regression coverage for the scoped lazy catalog and unified advisory locks.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup};
use anydb_base::{RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use hio::{MockRuntime, time::sleep};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn try_exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, anydb::own_output),
  )
}

async fn exec(session: &mut EmbedSqlSession, query: &str) -> TestResult {
  try_exec(session, query)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn query_text(
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}

fn session_for(engine: &Rc<EngineCtx>, auth: &SessionIdentity) -> EmbedSqlSession {
  EmbedSqlSession::new(Rc::clone(engine), auth.clone())
}

#[test]
fn tenant_ddl_leaves_a_peer_tenant_caches_untouched() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant_a, db_a, role_a) = engine
      .seed("iso_a", "iso_a_db", "iso_a_u", TimeoutCeiling::default())
      .await?;
    let (tenant_b, db_b, role_b) = engine
      .seed("iso_b", "iso_b_db", "iso_b_u", TimeoutCeiling::default())
      .await?;
    let mut sess_a = session_for(&engine, &auth_lookup(tenant_a, db_a, role_a).identity);
    let mut sess_b = session_for(
      &engine,
      &auth_lookup(tenant_b.clone(), db_b.clone(), role_b).identity,
    );

    exec(&mut sess_b, "CREATE TABLE b_probe (id int8)").await?;
    exec(&mut sess_b, "INSERT INTO b_probe VALUES (1)").await?;
    exec(&mut sess_a, "CREATE TABLE a_probe (id int8)").await?;

    let epoch_b = engine.db_epoch(tenant_b.tenant_id, db_b.db_id);
    let table_b_li = engine
      .dir
      .borrow()
      .table_id_li(tenant_b.tenant_id, db_b.db_id);
    let store_b_li: Vec<_> = engine.table_store.borrow().keys().copied().collect();
    assert!(engine.db_loaded(tenant_b.tenant_id, db_b.db_id));

    // A single-table DDL of tenant A must not advance tenant B's epoch, evict
    // its resident tables, or close its table stores.
    exec(&mut sess_a, "CREATE TABLE a_probe_2 (id int8)").await?;
    assert_eq!(
      engine.db_epoch(tenant_b.tenant_id, db_b.db_id),
      epoch_b,
      "tenant A must not advance tenant B's database epoch"
    );
    assert_eq!(
      engine
        .dir
        .borrow()
        .table_id_li(tenant_b.tenant_id, db_b.db_id),
      table_b_li,
      "tenant B's resident tables must survive tenant A's DDL"
    );
    let after_store_li: Vec<_> = engine.table_store.borrow().keys().copied().collect();
    assert_eq!(
      after_store_li, store_b_li,
      "tenant A's DDL must not evict tenant B's open table stores"
    );
    assert!(
      engine.db_loaded(tenant_b.tenant_id, db_b.db_id),
      "tenant B must stay loaded"
    );

    // The cached plan and rows of tenant B keep working without a reload.
    assert_eq!(
      query_text(&mut sess_b, "SELECT count(*) FROM b_probe").await?,
      "1"
    );
    assert_eq!(engine.db_epoch(tenant_b.tenant_id, db_b.db_id), epoch_b);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scoped_reload_preserves_role_defaults_and_extensions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, db, role) = engine
      .seed(
        "preserve_t",
        "preserve_db",
        "preserve_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let target = engine
      .create_role(
        tenant.tenant_id,
        db.db_id,
        "preserve_target",
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let auth = auth_lookup(tenant.clone(), db.clone(), role).identity;
    let mut session = session_for(&engine, &auth);

    exec(
      &mut session,
      &format!(
        "ALTER ROLE \"{}\" IN DATABASE \"{}\" SET role TO \"{}\"",
        auth.role_name, auth.db_name, target.name
      ),
    )
    .await?;
    exec(&mut session, "CREATE EXTENSION pg_trgm").await?;
    assert_eq!(
      query_text(
        &mut session,
        "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'"
      )
      .await?,
      "1"
    );

    // A scoped CDC-style reload of exactly this database must preserve the
    // tenant-wide startup role default and the installed extension.
    engine
      .reload_db(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await?;

    let mut reloaded = session_for(&engine, &auth);
    assert_eq!(
      query_text(&mut reloaded, "SELECT current_user").await?,
      "preserve_target",
      "ALTER ROLE ... IN DATABASE ... SET role must survive a scoped reload"
    );
    assert_eq!(
      query_text(
        &mut reloaded,
        "SELECT count(*) FROM pg_extension WHERE extname = 'pg_trgm'"
      )
      .await?,
      "1",
      "CREATE EXTENSION must survive a scoped reload"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn blocking_shared_advisory_acquire_wakes_without_polling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, db, role) = engine
      .seed("wake_t", "wake_db", "wake_u", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, db, role).identity;
    let mut holder = session_for(&engine, &auth);
    let mut waiter = session_for(&engine, &auth);

    exec(&mut holder, "SELECT pg_advisory_lock_shared(91)").await?;
    assert_eq!(
      query_text(&mut waiter, "SELECT pg_try_advisory_lock(91)").await?,
      "f"
    );

    let release = async {
      sleep(Duration::from_millis(10)).await;
      exec(&mut holder, "SELECT pg_advisory_unlock_shared(91)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let acquire = async {
      exec(&mut waiter, "SELECT pg_advisory_lock(91)").await?;
      exec(&mut waiter, "SELECT pg_advisory_unlock(91)").await?;
      Ok::<(), Box<dyn error::Error>>(())
    };
    let (release_res, acquire_res) = hio::join(release, acquire).await;
    release_res?;
    acquire_res?;
    assert_eq!(engine.advisory.held_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
