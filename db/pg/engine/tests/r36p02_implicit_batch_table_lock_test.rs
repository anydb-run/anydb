//! Regression coverage for table locks in implicit pipelines and simple batches.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling, hlc_to_tso_u64};
use anydb_catalog::{
  Catalog, SYS_ADVISORY_LOCK, TableLockHolderId, TableLockScope, parse_table_lock_holder_key,
  table_boundary, table_prefix_with,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_tenant::TenantPlaneSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeMetric, ProbeStore};

#[path = "r36p02_implicit_batch_table_lock_test/cancel_finalize.rs"]
mod cancel_finalize;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ok<T>(res: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn run_result<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> anydb_pg_proto::PgResult<()> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
}

async fn run<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  ok(run_result(session, sql).await)
}

async fn simple_err<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<PgDiag, Box<dyn error::Error>> {
  match run_result(session, sql).await {
    Ok(()) => Err("expected SQL error, got Ok".into()),
    Err(diag) => Ok(*diag),
  }
}

async fn lock_rows<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn error::Error>> {
  let begin = table_prefix_with(SYS_ADVISORY_LOCK, 0);
  let end = table_boundary(SYS_ADVISORY_LOCK + 1);
  let txn = catalog.backend().begin(None).await?;
  let ts = hlc_to_tso_u64(txn.start_ts())?;
  let _ = txn.rollback().await;
  let (rows, _) = catalog
    .scan_page_at(begin, end, ts, 64, TimeoutBudget::empty())
    .await?;
  Ok(rows)
}

async fn holder_rows<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn error::Error>> {
  Ok(
    lock_rows(catalog)
      .await?
      .into_iter()
      .filter(|(key, _)| parse_table_lock_holder_key(key).is_some())
      .collect(),
  )
}

async fn other_can_lock<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  other: &mut EmbedSqlSession<B, P>,
  table: &str,
) -> Result<bool, Box<dyn error::Error>> {
  run(other, "BEGIN").await?;
  let abort = AbortSource::new();
  let token = abort.token();
  let sql = format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT");
  let locked = other
    .execute_simple(&sql, TimeoutBudget::empty(), &token)
    .await
    .is_ok();
  run(other, "ROLLBACK").await?;
  Ok(locked)
}

async fn bind_portal<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  stmt: &str,
  portal: &str,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  ok(
    session
      .parse(stmt, sql, &[], TimeoutBudget::empty(), &token)
      .await,
  )?;
  ok(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await,
  )?;
  Ok(())
}

async fn portal_rows<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  portal: &str,
  max_row: u32,
) -> Result<(usize, bool), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let out = ok(
    session
      .execute_portal(portal, max_row, TimeoutBudget::empty(), &token)
      .await,
  )?;
  match out {
    ExecOutput::RowSet(row_set) => Ok((row_set.row_li.len(), row_set.suspended)),
    _ => Err("expected a row set".into()),
  }
}

async fn portal_err<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  portal: &str,
  max_row: u32,
) -> Result<PgDiag, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_portal(portal, max_row, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err("expected portal error, got Ok".into()),
    Err(diag) => Ok(*diag),
  }
}

async fn extended_insert<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  stmt: &str,
  portal: &str,
  sql: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  ok(
    session
      .parse(stmt, sql, &[], TimeoutBudget::empty(), &token)
      .await,
  )?;
  ok(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &[],
        param_val_li: &[],
        result_format_li: &[],
      })
      .await,
  )?;
  ok(
    session
      .execute_portal(portal, 0, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn probe_setup(
  suffix: &str,
) -> Result<
  (
    Rc<ProbeMetric>,
    Rc<EngineCtx<ProbeStore, MockTenantPlane>>,
    EmbedSqlSession<ProbeStore, MockTenantPlane>,
    EmbedSqlSession<ProbeStore, MockTenantPlane>,
    Catalog<ProbeStore>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let probe = store.clone();
  let plane = MockTenantPlane::new();
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store,
    keyspace,
    Rc::new(plane),
    &cfg,
  )?);
  let org_name = format!("r36p02_{suffix}_org");
  let db_name = format!("r36p02_{suffix}_db");
  let (org, database, role) = engine
    .seed(&org_name, &db_name, "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)?.identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let other = EmbedSqlSession::new(Rc::clone(&engine), auth);
  let catalog = Catalog::new(probe)?;
  Ok((metric, engine, session, other, catalog))
}

#[test]
fn r36p02_extended_pipeline_releases_and_guards_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = cluster.scoped(keyspace.clone());
    let probe = client.clone();
    let plane = MockTenantPlane::new();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      client,
      keyspace,
      Rc::new(plane),
      &cfg,
    )?);
    let (org, database, role) = engine
      .seed(
        "r36p02_org",
        "r36p02_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, role)?.identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let catalog = Catalog::new(probe)?;
    run(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY)").await?;

    // Extended-query pipeline holds its lock until Sync commits the implicit txn.
    let abort = AbortSource::new();
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    extended_insert(&mut session, "ins1", "p1", "INSERT INTO t VALUES (1)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t").await?);
    ok(session.sync(true).await)?;
    assert!(
      lock_rows(&catalog).await?.is_empty(),
      "Sync must release all durable table-lock rows"
    );
    assert!(
      other_can_lock(&mut other, "t").await?,
      "the next session must take the exclusive lock immediately"
    );

    // Removing the durable holder before Sync must make the commit assertion fail.
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    extended_insert(&mut session, "ins2", "p2", "INSERT INTO t VALUES (2)").await?;
    for (key, _) in holder_rows(&catalog).await? {
      let (org_id, db_id, table_id, owner_id, holder_id, mode, _) =
        parse_table_lock_holder_key(&key).ok_or("holder key")?;
      let _ = catalog
        .release_table_lock(
          TableLockScope {
            org_id,
            db_id,
            table_id,
          },
          TableLockHolderId {
            holder_id,
            owner_id,
          },
          mode,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    assert!(
      session.sync(true).await.is_err(),
      "the commit must abort when its holder row disappeared"
    );
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36p02_simple_batch_releases_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let client = cluster.scoped(keyspace.clone());
    let probe = client.clone();
    let plane = MockTenantPlane::new();
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      client,
      keyspace,
      Rc::new(plane),
      &cfg,
    )?);
    let (org, database, role) = engine
      .seed(
        "r36p02_s_org",
        "r36p02_s_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, database, role)?.identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut other = EmbedSqlSession::new(Rc::clone(&engine), auth);
    let catalog = Catalog::new(probe)?;
    run(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY)").await?;

    let abort = AbortSource::new();
    ok(
      session
        .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    run(&mut session, "INSERT INTO t VALUES (10)").await?;
    run(&mut session, "INSERT INTO t VALUES (11)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t").await?);
    ok(session.end_simple_batch(true).await)?;
    assert!(
      lock_rows(&catalog).await?.is_empty(),
      "ending a simple batch must release durable table-lock rows"
    );
    assert!(other_can_lock(&mut other, "t").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36p02_simple_statement_lock_finalization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, _engine, mut session, mut other, catalog) = probe_setup("simple").await?;
    let prefix = table_prefix_with(SYS_ADVISORY_LOCK, 0);
    run(&mut session, "CREATE TABLE t (id int4 PRIMARY KEY)").await?;

    // (a) Successful autocommit statement releases its durable lock.
    run(&mut session, "INSERT INTO t VALUES (1)").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);

    // (b) Failed autocommit statement rolls back and releases its lock.
    let diag = simple_err(&mut session, "INSERT INTO t VALUES (1)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);

    // (c) Release failure on success propagates the release error.
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let before = metric.delete_prefix_fail_cnt.get();
    assert!(
      run_result(&mut session, "INSERT INTO t VALUES (2)")
        .await
        .is_err()
    );
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);

    // (d) Double failure keeps the original execution error over the release error.
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let before = metric.delete_prefix_fail_cnt.get();
    let diag = simple_err(&mut session, "INSERT INTO t VALUES (2)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);

    // (e) Explicit transaction boundaries preserve the lock until commit or rollback.
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO t VALUES (3)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t").await?);
    let diag = simple_err(&mut session, "INSERT INTO t VALUES (3)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t").await?);
    run(&mut session, "ROLLBACK").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);

    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO t VALUES (4)").await?;
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t").await?);
    run(&mut session, "COMMIT").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36p02_streaming_cursor_lock_finalization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, _engine, mut session, mut other, catalog) = probe_setup("cursor").await?;
    let prefix = table_prefix_with(SYS_ADVISORY_LOCK, 0);
    run(&mut session, "CREATE TABLE t_cur (id int4 PRIMARY KEY)").await?;
    run(
      &mut session,
      "INSERT INTO t_cur SELECT g FROM generate_series(1, 1050) AS g",
    )
    .await?;

    // (a) Suspended cursor keeps its lock; exhaustion releases it.
    bind_portal(
      &mut session,
      "s_ok",
      "p_ok",
      "SELECT id FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_ok", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cur").await?);
    let (rows_mid, suspended_mid) = portal_rows(&mut session, "p_ok", 1).await?;
    assert_eq!(rows_mid, 1);
    assert!(suspended_mid);
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cur").await?);
    let (rows, suspended) = portal_rows(&mut session, "p_ok", 0).await?;
    assert_eq!(rows, 1048);
    assert!(!suspended);
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    // (b) First-batch failure and resumed-stream failure both release the lock.
    bind_portal(
      &mut session,
      "s_fail1",
      "p_fail1",
      "SELECT 10 / (1 - id) FROM t_cur FOR UPDATE",
    )
    .await?;
    let diag = portal_err(&mut session, "p_fail1", 1).await?;
    assert_eq!(diag.sqlstate, "22012");
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    bind_portal(
      &mut session,
      "s_fail2",
      "p_fail2",
      "SELECT 10 / (1050 - id) FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_fail2", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    let diag = portal_err(&mut session, "p_fail2", 0).await?;
    assert_eq!(diag.sqlstate, "22012");
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    // (c) Release failure on cursor exhaustion propagates and leaves the holder.
    bind_portal(
      &mut session,
      "s_rel",
      "p_rel",
      "SELECT id FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_rel", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    let before = metric.delete_prefix_fail_cnt.get();
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let rel_diag = portal_err(&mut session, "p_rel", 0).await?;
    assert!(!rel_diag.message.is_empty());
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    // (d) Double failure preserves 22012 across first-batch and resumed failures.
    bind_portal(
      &mut session,
      "s_dbl1",
      "p_dbl1",
      "SELECT 10 / (1 - id) FROM t_cur FOR UPDATE",
    )
    .await?;
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let before = metric.delete_prefix_fail_cnt.get();
    let diag = portal_err(&mut session, "p_dbl1", 1).await?;
    assert_eq!(diag.sqlstate, "22012");
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    bind_portal(
      &mut session,
      "s_dbl2",
      "p_dbl2",
      "SELECT 10 / (1050 - id) FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_dbl2", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let before = metric.delete_prefix_fail_cnt.get();
    let diag = portal_err(&mut session, "p_dbl2", 0).await?;
    assert_eq!(diag.sqlstate, "22012");
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    // (e) Explicit transaction cursors keep the lock until commit or rollback.
    run(&mut session, "BEGIN").await?;
    bind_portal(
      &mut session,
      "s_exp",
      "p_exp",
      "SELECT id FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_exp", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cur").await?);
    let (_, suspended) = portal_rows(&mut session, "p_exp", 0).await?;
    assert!(!suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cur").await?);
    run(&mut session, "COMMIT").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);

    run(&mut session, "BEGIN").await?;
    bind_portal(
      &mut session,
      "s_exp_fail",
      "p_exp_fail",
      "SELECT 10 / (1050 - id) FROM t_cur FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_exp_fail", 1).await?;
    assert_eq!(rows, 1);
    assert!(suspended);
    assert!(!holder_rows(&catalog).await?.is_empty());
    let diag = portal_err(&mut session, "p_exp_fail", 0).await?;
    assert_eq!(diag.sqlstate, "22012");
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cur").await?);
    run(&mut session, "ROLLBACK").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cur").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36p02_prepared_and_nonstream_portal_lock_finalization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, _engine, mut session, mut other, catalog) = probe_setup("prep").await?;
    let prefix = table_prefix_with(SYS_ADVISORY_LOCK, 0);
    run(&mut session, "CREATE TABLE t_prep (id int4 PRIMARY KEY)").await?;
    run(
      &mut session,
      "INSERT INTO t_prep SELECT g FROM generate_series(100, 1150) AS g",
    )
    .await?;
    run(
      &mut session,
      "PREPARE ins_prep (int4) AS INSERT INTO t_prep VALUES ($1)",
    )
    .await?;

    // Prepared EXECUTE: success, exec failure, release failure, double failure, explicit txn.
    run(&mut session, "EXECUTE ins_prep(1)").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_prep").await?);

    let diag = simple_err(&mut session, "EXECUTE ins_prep(1)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_prep").await?);

    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    assert!(
      run_result(&mut session, "EXECUTE ins_prep(2)")
        .await
        .is_err()
    );
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    let diag = simple_err(&mut session, "EXECUTE ins_prep(2)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    run(&mut session, "BEGIN").await?;
    run(&mut session, "EXECUTE ins_prep(3)").await?;
    assert!(!other_can_lock(&mut other, "t_prep").await?);
    run(&mut session, "ROLLBACK").await?;
    assert!(other_can_lock(&mut other, "t_prep").await?);

    // Non-streaming DML portal: success, release failure, double failure preserves 23505.
    extended_insert(&mut session, "sp1", "pp1", "INSERT INTO t_prep VALUES (10)").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_prep").await?);

    *metric.fail_delete_prefix.borrow_mut() = Some(prefix.clone());
    assert!(
      extended_insert(&mut session, "sp2", "pp2", "INSERT INTO t_prep VALUES (11)")
        .await
        .is_err()
    );
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    bind_portal(&mut session, "sp3", "pp3", "INSERT INTO t_prep VALUES (11)").await?;
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix);
    let diag = portal_err(&mut session, "pp3", 0).await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    // DEALLOCATE on a suspended SQL-prepared cursor releases its durable table lock.
    run(
      &mut session,
      "PREPARE s_dealloc AS SELECT id FROM t_prep FOR UPDATE",
    )
    .await?;
    let abort = AbortSource::new();
    ok(
      session
        .bind(BindReq {
          portal: "p_dealloc",
          stmt: "s_dealloc",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await,
    )?;
    let (rows, suspended) = portal_rows(&mut session, "p_dealloc", 1).await?;
    assert_eq!((rows, suspended), (1, true));
    assert!(!other_can_lock(&mut other, "t_prep").await?);
    run(&mut session, "DEALLOCATE s_dealloc").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_prep").await?);
    let _ = abort;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r36p02_cancel_after_first_fetch_rolls_back_before_release() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, _engine, mut session, mut other, catalog) = probe_setup("cancel").await?;
    let event_li = Rc::new(RefCell::new(Vec::new()));
    *metric.rollback_event_li.borrow_mut() = Some(Rc::clone(&event_li));
    run(&mut session, "CREATE TABLE t_cancel (id int4 PRIMARY KEY)").await?;
    run(
      &mut session,
      "INSERT INTO t_cancel SELECT g FROM generate_series(1, 1050) AS g",
    )
    .await?;

    // Failed simple statement rolls back before releasing table locks, even on release error.
    let prefix = table_prefix_with(SYS_ADVISORY_LOCK, 0);
    event_li.borrow_mut().clear();
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix);
    let diag = simple_err(&mut session, "INSERT INTO t_cancel VALUES (1)").await?;
    assert_eq!(diag.sqlstate, "23505");
    assert!(
      !event_li.borrow().is_empty() && event_li.borrow().iter().all(|&e| e == "rollback_ok"),
      "failed statement must roll back cleanly before release failure"
    );
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());

    // Suspended cursor cancelled after first fetch rolls back and releases its durable lock.
    bind_portal(
      &mut session,
      "s_cancel",
      "p_cancel",
      "SELECT id FROM t_cancel FOR UPDATE",
    )
    .await?;
    let (rows, suspended) = portal_rows(&mut session, "p_cancel", 1).await?;
    assert_eq!((rows, suspended), (1, true));
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cancel").await?);
    event_li.borrow_mut().clear();
    let abort = AbortSource::new();
    abort.abort();
    let cancel_diag = match session
      .execute_portal("p_cancel", 0, TimeoutBudget::empty(), &abort.token())
      .await
    {
      Ok(_) => return Err("cancelled cursor must fail".into()),
      Err(err) => err.sqlstate,
    };
    assert_eq!(cancel_diag, "57014");
    assert!(
      !event_li.borrow().is_empty() && event_li.borrow().iter().all(|&e| e == "rollback_ok"),
      "cancelled cursor must roll back cleanly before releasing table locks"
    );
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cancel").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
