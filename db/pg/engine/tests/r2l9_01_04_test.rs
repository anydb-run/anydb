//! Regression tests for `R2L9_01` (extension DDL undo ordering, cascade
//! drop atomicity, update rollback, corrupt `SYS_META_EXT` decoding) and
//! `R2L9_04` (single-txn `cron` upsert convergence, unified cron store run units,
//! integer overflow and database-name diagnostics).

use std::{error, rc::Rc};

#[cfg(feature = "cron")]
use anydb_base::DatabaseId;
use anydb_base::{OrgId, PgDiag, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{CatalogNameKind, DatabaseMeta, MetaKind, meta_name_key, meta_object_key};
#[cfg(feature = "cron")]
use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
  engine::PgRoleRecord,
};
#[cfg(feature = "cron")]
use anydb_pg_err::{SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_UNDEFINED_DATABASE};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plugin_core::InstalledExtension;
#[cfg(feature = "cron")]
use anydb_spi_cron::{CronClaimReq, CronRunStatus, CronStore};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_tenant::TenantMeta;
#[cfg(feature = "cron")]
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};
use hio::MockRuntime;
#[cfg(feature = "cron")]
use hio::try_spawn_local;
use hio_sync::AbortSource;
use probe_store::{ProbeCdcFeed, ProbeFault, ProbeMetric, ProbeStore};

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type Row = Vec<Option<Vec<u8>>>;

fn diag_str(err: Box<PgDiag>) -> String {
  format!("{} ({})", err.message, err.sqlstate)
}

async fn exec<B: KvStore + Clone + 'static, P: anydb_spi_tenant::TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<Row>, Box<PgDiag>> {
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> String {
  rows[row][col].as_deref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

async fn setup_probe(
  db_name: &str,
) -> Result<
  (
    ProbeStore,
    Rc<ProbeMetric>,
    AnyDbInstance<ProbeStore, MockTenantPlane, ProbeCdcFeed>,
    Rc<EngineCtx<ProbeStore, MockTenantPlane>>,
    (TenantMeta, DatabaseMeta, PgRoleRecord),
    EmbedSqlSession<ProbeStore, MockTenantPlane>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (probe, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = MockTenantPlane::new();
  let engine =
    EngineCtx::from_backend_with_keyspace_and_plane(probe.clone(), keyspace, Rc::new(plane), &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  let handle = instance.engine_handle();
  let (org, db, role) = handle
    .seed("r2l9_org", db_name, "alice", TimeoutCeiling::default())
    .await?;
  let sess = EmbedSqlSession::new(
    Rc::clone(&handle),
    try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity,
  );
  Ok((probe, metric, instance, handle, (org, db, role), sess))
}

fn link_hstore_requires_trgm(
  engine: &EngineCtx<ProbeStore, MockTenantPlane>,
  org: &TenantMeta,
  db: &DatabaseMeta,
) -> TestResult {
  let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
  let mut reg = engine.probe().plugin_reg.borrow_mut();
  let existing = reg
    .installed_in(scope, "hstore")
    .ok_or("hstore missing from plugin registry")?
    .clone();
  let mut updated = InstalledExtension {
    require_li: Rc::from(vec![String::from("pg_trgm")]),
    ..existing
  };
  updated.name = String::from("hstore");
  reg.record_installed_in(scope, updated)?;
  Ok(())
}

#[test]
fn r2l9_01_cascade_drop_rollback_lifo_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("ext_lifo_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;
    exec(&mut sess, "CREATE EXTENSION hstore;")
      .await
      .map_err(diag_str)?;
    link_hstore_requires_trgm(&engine, &org, &db)?;

    exec(&mut sess, "BEGIN;").await.map_err(diag_str)?;
    exec(&mut sess, "DROP EXTENSION pg_trgm CASCADE;")
      .await
      .map_err(diag_str)?;
    exec(&mut sess, "ROLLBACK;").await.map_err(diag_str)?;

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    {
      let reg = engine.probe().plugin_reg.borrow();
      assert!(reg.is_installed_in(scope, "pg_trgm"));
      assert!(reg.is_installed_in(scope, "hstore"));
      let hstore_snap = reg
        .installed_snapshot_in(scope, "hstore")
        .ok_or("hstore snapshot lost after ROLLBACK")?;
      assert_eq!(
        hstore_snap.ext.require_li.to_vec(),
        vec![String::from("pg_trgm")]
      );
    }
    let no_cascade_err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .expect_err("dependent hstore restored in LIFO order must block non-CASCADE drop");
    assert_eq!(no_cascade_err.sqlstate, "2BP01");

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&sim, 0, 0), "t");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l9_01_implicit_cascade_drop_failure_no_split_brain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("ext_split_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;
    exec(&mut sess, "CREATE EXTENSION hstore;")
      .await
      .map_err(diag_str)?;
    link_hstore_requires_trgm(&engine, &org, &db)?;

    metric
      .fault_q
      .borrow_mut()
      .push_back(ProbeFault::CommitErr(KvErr::Internal(Box::from(
        "simulated cascade delete commit failure",
      ))));

    let err = exec(&mut sess, "DROP EXTENSION pg_trgm CASCADE;")
      .await
      .expect_err("injected commit failure must abort DROP EXTENSION CASCADE");
    assert!(!err.sqlstate.is_empty());

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    {
      let reg = engine.probe().plugin_reg.borrow();
      assert!(reg.is_installed_in(scope, "pg_trgm"));
      assert!(reg.is_installed_in(scope, "hstore"));
    }

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let rows = exec(
      &mut fresh,
      "SELECT extname FROM pg_extension WHERE extname IN ('pg_trgm', 'hstore') ORDER BY extname;",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell(&rows, 0, 0), "hstore");
    assert_eq!(cell(&rows, 1, 0), "pg_trgm");
    let sim = exec(&mut fresh, "SELECT similarity('abc', 'abd') > 0;")
      .await
      .map_err(diag_str)?;
    assert_eq!(cell(&sim, 0, 0), "t");

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l9_01_alter_extension_update_failure_preserves_version_and_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("ext_upd_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;
    let before_rows = exec(
      &mut sess,
      "SELECT extversion FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_str)?;
    let before_ver = cell(&before_rows, 0, 0);

    metric
      .fault_q
      .borrow_mut()
      .push_back(ProbeFault::GetErr(KvErr::Internal(Box::from(
        "simulated persist_extension_record failure",
      ))));
    let err = exec(&mut sess, "ALTER EXTENSION pg_trgm UPDATE TO '1.6';")
      .await
      .expect_err("injected get failure during UPDATE must abort");
    assert!(!err.sqlstate.is_empty());

    let scope = engine.try_plugin_scope(OrgId::new(org.tenant_id), db.db_id)?;
    let snap = engine
      .probe()
      .plugin_reg
      .borrow()
      .installed_snapshot_in(scope, "pg_trgm")
      .ok_or("pg_trgm snapshot missing after failed UPDATE")?;
    assert_eq!(snap.ext.version, before_ver);

    let mut fresh = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let after_rows = exec(
      &mut fresh,
      "SELECT extversion FROM pg_extension WHERE extname = 'pg_trgm';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(cell(&after_rows, 0, 0), before_ver);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r2l9_01_corrupt_sys_meta_ext_row_returns_decode_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, _role), mut sess) =
      setup_probe("ext_corrupt_db").await?;

    exec(&mut sess, "CREATE EXTENSION pg_trgm;")
      .await
      .map_err(diag_str)?;
    let org_id = OrgId::new(org.tenant_id);
    let name_key = meta_name_key(
      org_id.get(),
      db.db_id.get(),
      0,
      CatalogNameKind::Extension,
      "pg_trgm",
    );
    let raw_loc = engine
      .probe()
      .kv
      .get_raw(&name_key, TimeoutBudget::empty())
      .await?
      .ok_or("pg_trgm name locator missing in KV")?;
    assert_eq!(raw_loc.len(), 16);
    let schema_id = u64::from_be_bytes(raw_loc[..8].try_into()?);
    let object_id = u64::from_be_bytes(raw_loc[8..16].try_into()?);
    let row_key = meta_object_key(
      MetaKind::Extension.table_id(),
      org_id.get(),
      db.db_id.get(),
      schema_id,
      object_id,
    );
    engine
      .probe()
      .kv
      .put_raw(&row_key, b"corrupt_meta_bytes", TimeoutBudget::empty())
      .await?;

    let drop_err = exec(&mut sess, "DROP EXTENSION pg_trgm;")
      .await
      .expect_err("corrupt SYS_META_EXT row must return decode error instead of silent success");
    assert!(!drop_err.sqlstate.is_empty());

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[cfg(feature = "cron")]
#[test]
fn r2l9_04_concurrent_same_name_cron_schedule_converges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, metric, instance, engine, (org, db, role), mut sess_a) =
      setup_probe("cron_race_db").await?;
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );

    metric.yield_each_call.set(true);
    let t_a = try_spawn_local(async move {
      let res = exec(
        &mut sess_a,
        "SELECT cron.schedule('dup_job', '* * * * *', 'SELECT 1');",
      )
      .await
      .map_err(diag_str)
      .and_then(|rows| cell(&rows, 0, 0).parse::<u64>().map_err(|e| e.to_string()));
      (sess_a, res)
    })?;
    let t_b = try_spawn_local(async move {
      exec(
        &mut sess_b,
        "SELECT cron.schedule('dup_job', '* * * * *', 'SELECT 1');",
      )
      .await
      .map_err(diag_str)
      .and_then(|rows| cell(&rows, 0, 0).parse::<u64>().map_err(|e| e.to_string()))
    })?;
    let (mut sess_a, res_a) = t_a.await?;
    let id_a = res_a?;
    let id_b = t_b.await??;
    metric.yield_each_call.set(false);
    assert_eq!(
      id_a, id_b,
      "concurrent same-name schedules must converge to one job_id"
    );

    let jobs = exec(
      &mut sess_a,
      "SELECT jobid FROM cron.job WHERE jobname = 'dup_job';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(cell(&jobs, 0, 0).parse::<u64>()?, id_a);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[cfg(feature = "cron")]
#[test]
fn r2l9_04_cron_store_run_units_in_job_run_details() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (probe, _metric, instance, _engine, (org, _db, _role), mut sess) =
      setup_probe("cron_unit_db").await?;
    let sched = exec(
      &mut sess,
      "SELECT cron.schedule('unit_job', '* * * * *', 'SELECT 1');",
    )
    .await
    .map_err(diag_str)?;
    let job_id: u64 = cell(&sched, 0, 0).parse()?;
    let store = KvCronStore::new(probe);
    let tenant = TenantId::new(org.tenant_id).ok_or("org tenant id must be non-zero")?;
    let job = JobId::new(job_id).ok_or("scheduled job id must be non-zero")?;
    let meta = store
      .get_job(tenant, job)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("scheduled cron job missing")?;
    let fire_sec = meta.next_fire_sec;
    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job,
        fire_sec,
        next_fire_sec: fire_sec + 60,
        now_ms: u64::try_from(fire_sec.saturating_mul(1000))
          .map_err(|_| "fire_sec must be non-negative")?,
        lease_ms: 60_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .map_err(|err| err.to_string())?
      .ok_or("due cron job must be claimable")?;
    store
      .complete_run(&claim, fire_sec + 5, CronRunStatus::Succeeded, None)
      .await
      .map_err(|err| err.to_string())?;

    let runs = exec(
      &mut sess,
      "SELECT runid, CAST(EXTRACT(EPOCH FROM start_time) AS bigint), CAST(EXTRACT(EPOCH FROM end_time) AS bigint) FROM cron.job_run_details ORDER BY runid;",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(runs.len(), 1);
    assert_eq!(cell(&runs, 0, 0).parse::<i64>()?, fire_sec);
    assert_eq!(cell(&runs, 0, 1).parse::<i64>()?, fire_sec);
    assert_eq!(cell(&runs, 0, 2).parse::<i64>()?, fire_sec + 5);

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[cfg(feature = "cron")]
#[test]
fn r2l9_04_unschedule_overflow_and_db_name_without_postgres_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_probe, _metric, instance, engine, (org, db, role), mut sess) =
      setup_probe("tenant_app_db").await?;

    let overflow_err = exec(
      &mut sess,
      "SELECT cron.unschedule(99999999999999999999999);",
    )
    .await
    .expect_err("integer overflow in cron.unschedule must return 22023");
    assert_eq!(overflow_err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);

    exec(&mut sess, "SELECT cron.schedule('* * * * *', 'SELECT 1');")
      .await
      .map_err(diag_str)?;
    let jobs = exec(&mut sess, "SELECT database FROM cron.job;")
      .await
      .map_err(diag_str)?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(cell(&jobs, 0, 0), "tenant_app_db");

    // A real non-"postgres" database session must record its own database name.
    exec(&mut sess, "CREATE DATABASE isolated_custom_db;")
      .await
      .map_err(diag_str)?;
    let custom_db = engine
      .ensure_database(
        OrgId::new(org.tenant_id),
        "isolated_custom_db",
        role.role_id,
      )
      .await?;
    let mut custom_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), custom_db, role.clone())
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    exec(
      &mut custom_sess,
      "SELECT cron.schedule('isolated_custom_db_job', '* * * * *', 'SELECT 2');",
    )
    .await
    .map_err(diag_str)?;
    let custom_jobs = exec(
      &mut custom_sess,
      "SELECT database FROM cron.job WHERE jobname = 'isolated_custom_db_job';",
    )
    .await
    .map_err(diag_str)?;
    assert_eq!(custom_jobs.len(), 1);
    assert_eq!(cell(&custom_jobs, 0, 0), "isolated_custom_db");

    // A session whose db_id is missing from the catalog must keep reporting its
    // own db_name and fail with 3D000 instead of falling back to "postgres".
    let mut uncataloged = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    uncataloged.db_id = DatabaseId::new(9_999_999);
    uncataloged.db_name = Box::from("isolated_custom_db");
    let mut uncataloged_sess = EmbedSqlSession::new(Rc::clone(&engine), uncataloged);
    let missing_err = exec(
      &mut uncataloged_sess,
      "SELECT cron.schedule('* * * * *', 'SELECT 3');",
    )
    .await
    .expect_err("missing catalog db_id must return 3D000");
    assert_eq!(missing_err.sqlstate, SQLSTATE_UNDEFINED_DATABASE);
    assert!(
      missing_err.message.contains("isolated_custom_db"),
      "diagnostic must keep auth.db_name instead of falling back to postgres"
    );

    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
