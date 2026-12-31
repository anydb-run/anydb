//! LA5_60 regression tests: cron shard-fence error conversion points.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use anydb_rel_sys::CRON_JOB_IDX_NAME;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::{ShardKey, index_prefix, row_prefix};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use hio::Runtime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, seed_mock_tenant_row};
use probe_store::{ProbeFault, ProbeMetric, ProbeStore};
use simple::{exec, try_exec};
use support::TestPlane;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn setup_probe_engine()
-> Result<(Rc<EngineCtx<ProbeStore, TestPlane>>, Rc<ProbeMetric>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store,
    keyspace,
    Rc::new(TestPlane::new()),
    &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok((engine, metric))
}

#[test]
fn gv3_50_cron_missing_shard_fence_returns_epoch_fenced() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_cron_org",
        "gv3_50_cron_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    let first = exec(
      &mut sess,
      "SELECT cron.schedule('fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&first, 0, 0).parse()?;
    let shard = ShardKey::from_u64(tid.get());
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?;
    exec(&mut sess, "BEGIN").await?;
    metric.reset();
    metric.push_fault(ProbeFault::ShardFenceErr(
      prefix.clone(),
      KvErr::Unavailable("injected missing shard fence".into()),
    ));
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT cron.schedule('fenced_job', '*/10 * * * *', 'SELECT 2')",
    )
    .await
    else {
      return Err("missing shard fence must fail cron schedule".into());
    };
    assert_eq!(diag.sqlstate, "40001");
    // The index lookup observes the index key and the row read observes the
    // injected row prefix, so the read path is the second fence call.
    assert_eq!(metric.shard_fence_req_cnt.get(), 2);
    assert_eq!(metric.shard_fence_fault_hit_cnt.get(), 1);
    {
      let hit_key_li = metric.shard_fence_fault_key_li.borrow();
      assert_eq!(hit_key_li.len(), 1);
      assert!(hit_key_li[0].starts_with(&prefix));
    }
    exec(&mut sess, "ROLLBACK").await?;
    let after = exec(
      &mut sess,
      "SELECT jobid, schedule, command FROM cron.job WHERE jobname = 'fenced_job'",
    )
    .await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0).parse::<u64>()?, job_id);
    assert_eq!(cell(&after, 0, 1), "*/5 * * * *");
    assert_eq!(cell(&after, 0, 2), "SELECT 1");
    let retry = exec(
      &mut sess,
      "SELECT cron.schedule('fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&retry, 0, 0).parse::<u64>()?, job_id);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_cron_index_lookup_missing_shard_fence_returns_epoch_fenced() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_cron_index_org",
        "gv3_50_cron_index_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    let first = exec(
      &mut sess,
      "SELECT cron.schedule('index_fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&first, 0, 0).parse()?;
    let shard = ShardKey::from_u64(tid.get());
    let prefix = index_prefix(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      CRON_JOB_IDX_NAME,
    )?;
    exec(&mut sess, "BEGIN").await?;
    metric.reset();
    metric.push_fault(ProbeFault::ShardFenceErr(
      prefix.clone(),
      KvErr::Unavailable("injected missing index shard fence".into()),
    ));
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT cron.schedule('index_fenced_job', '*/10 * * * *', 'SELECT 2')",
    )
    .await
    else {
      return Err("missing index shard fence must fail cron schedule".into());
    };
    assert_eq!(diag.sqlstate, "40001");
    assert_eq!(metric.shard_fence_req_cnt.get(), 1);
    assert_eq!(metric.shard_fence_fault_hit_cnt.get(), 1);
    {
      let hit_key_li = metric.shard_fence_fault_key_li.borrow();
      assert_eq!(hit_key_li.len(), 1);
      assert!(hit_key_li[0].starts_with(&prefix));
    }
    exec(&mut sess, "ROLLBACK").await?;
    let after = exec(
      &mut sess,
      "SELECT jobid, schedule, command FROM cron.job WHERE jobname = 'index_fenced_job'",
    )
    .await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0).parse::<u64>()?, job_id);
    assert_eq!(cell(&after, 0, 1), "*/5 * * * *");
    assert_eq!(cell(&after, 0, 2), "SELECT 1");
    let retry = exec(
      &mut sess,
      "SELECT cron.schedule('index_fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&retry, 0, 0).parse::<u64>()?, job_id);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_cron_explicit_shard_fence_missing_returns_epoch_fenced() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_cron_explicit_org",
        "gv3_50_cron_explicit_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    let first = exec(
      &mut sess,
      "SELECT cron.schedule('explicit_fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&first, 0, 0).parse()?;
    let shard = ShardKey::from_u64(tid.get());
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?;
    exec(&mut sess, "BEGIN").await?;
    metric.reset();
    metric.push_fault(ProbeFault::ShardFenceErrAfter {
      prefix: prefix.clone(),
      skip: 1,
      err: KvErr::Unavailable("injected missing explicit shard fence".into()),
    });
    let Err(diag) = try_exec(
      &mut sess,
      "SELECT cron.schedule('explicit_fenced_job', '*/10 * * * *', 'SELECT 2')",
    )
    .await
    else {
      return Err("missing explicit shard fence must fail cron schedule".into());
    };
    assert_eq!(diag.sqlstate, "40001");
    // Index lookup and row read precede the explicit row fence read.
    assert_eq!(metric.shard_fence_req_cnt.get(), 3);
    assert_eq!(metric.shard_fence_fault_hit_cnt.get(), 1);
    {
      let hit_key_li = metric.shard_fence_fault_key_li.borrow();
      assert_eq!(hit_key_li.len(), 1);
      assert!(hit_key_li[0].starts_with(&prefix));
    }
    exec(&mut sess, "ROLLBACK").await?;
    let after = exec(
      &mut sess,
      "SELECT jobid, schedule, command FROM cron.job WHERE jobname = 'explicit_fenced_job'",
    )
    .await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0).parse::<u64>()?, job_id);
    assert_eq!(cell(&after, 0, 1), "*/5 * * * *");
    assert_eq!(cell(&after, 0, 2), "SELECT 1");
    let retry = exec(
      &mut sess,
      "SELECT cron.schedule('explicit_fenced_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&retry, 0, 0).parse::<u64>()?, job_id);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_50_cron_ordinary_storage_errors_stay_unfenced() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;
    let (org, db, admin) = engine
      .seed(
        "gv3_50_cron_storage_org",
        "gv3_50_cron_storage_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, admin)?.identity,
    );
    let first = exec(
      &mut sess,
      "SELECT cron.schedule('storage_error_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&first, 0, 0).parse()?;
    let shard = ShardKey::from_u64(tid.get());
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?;
    for (fault, expected_fence_hits) in [
      (
        ProbeFault::GetErr(KvErr::Unavailable("injected ordinary get failure".into())),
        0,
      ),
      (
        ProbeFault::ScanErr(KvErr::Unavailable("injected ordinary scan failure".into())),
        0,
      ),
      // A non-unavailable fence backend failure keeps its KV identity and
      // must not be reclassified as a missing-fence serialization error.
      (
        ProbeFault::ShardFenceErr(
          prefix.clone(),
          KvErr::Internal("injected ordinary fence failure".into()),
        ),
        1,
      ),
    ] {
      metric.reset();
      metric.push_fault(fault);
      let Err(diag) = try_exec(
        &mut sess,
        "SELECT cron.schedule('storage_error_job', '*/10 * * * *', 'SELECT 2')",
      )
      .await
      else {
        return Err("ordinary storage failure must fail cron schedule".into());
      };
      assert_eq!(diag.sqlstate, "XX000");
      assert_eq!(metric.shard_fence_fault_hit_cnt.get(), expected_fence_hits);
    }
    let after = exec(
      &mut sess,
      "SELECT jobid, schedule, command FROM cron.job WHERE jobname = 'storage_error_job'",
    )
    .await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0).parse::<u64>()?, job_id);
    assert_eq!(cell(&after, 0, 1), "*/5 * * * *");
    assert_eq!(cell(&after, 0, 2), "SELECT 1");
    let retry = exec(
      &mut sess,
      "SELECT cron.schedule('storage_error_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    assert_eq!(cell(&retry, 0, 0).parse::<u64>()?, job_id);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
