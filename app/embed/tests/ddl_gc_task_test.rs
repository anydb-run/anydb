//! Dropped table and index ranges are queued for safe-point destruction.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_catalog::TableExtList;
use anydb_ddl::physical_range_li;
use anydb_index::index_prefix;
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session()
-> Result<(Rc<EngineCtx>, EmbedSqlSession, TenantId, DatabaseId), Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await?;
  let tenant_id = tenant.tenant_id;
  let db_id = database.db_id;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session, tenant_id, db_id))
}

async fn run(session: &mut EmbedSqlSession, text: &str) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn stale_plan_commit_is_rejected_by_the_schema_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8)").await?;
    let mut meta = engine
      .dir
      .borrow()
      .table(tenant, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    // A remote node commits the next descriptor version; this core keeps the
    // old snapshot until CDC invalidates it.
    meta.table_version = meta.table_version.saturating_add(1);
    engine
      .catalog
      .put_table_with_ext(
        &meta,
        engine.catalog_epoch(),
        &TableExtList::default(),
        TimeoutBudget::empty(),
      )
      .await?;
    let err = run(&mut session, "INSERT INTO t (id) VALUES (1)")
      .await
      .expect_err("stale plan must be fenced");
    assert!(
      err.to_string().contains("40001"),
      "unexpected diagnostic: {err}"
    );
    Ok(())
  })
}

#[test]
fn dropped_index_and_table_ranges_reach_the_gc_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant, db) = new_session().await?;
    run(&mut session, "CREATE TABLE t (id int8, v int8)").await?;
    run(&mut session, "CREATE INDEX t_v ON t (v)").await?;
    run(&mut session, "INSERT INTO t (id, v) VALUES (1, 10)").await?;

    let table_meta = engine
      .dir
      .borrow()
      .table(tenant, db, "t")
      .ok_or("table missing")?
      .meta
      .clone();
    let phys_table_id = table_meta.phys_table_id;
    let index_id = table_meta.index_li.first().ok_or("index missing")?.index_id;

    run(&mut session, "DROP INDEX t_v").await?;
    let pending = engine
      .gc_queue()
      .borrow()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    let index_prefix = index_prefix(phys_table_id, index_id, None)?;
    assert!(
      pending.iter().any(|task| task
        .range_li
        .iter()
        .any(|(start, _)| start == &index_prefix)),
      "dropped index range was not queued"
    );

    run(&mut session, "DROP TABLE t").await?;
    let pending = engine
      .gc_queue()
      .borrow()
      .pending_li(&engine.kv_backend(), TimeoutBudget::empty())
      .await?;
    assert!(
      pending
        .iter()
        .any(|task| task.range_li.contains(&physical_range_li(phys_table_id)[0])),
      "dropped table range was not queued"
    );
    Ok(())
  })
}
