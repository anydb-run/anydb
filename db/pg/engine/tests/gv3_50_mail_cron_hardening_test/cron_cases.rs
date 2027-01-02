use anydb_pg_engine::{EmbedSqlSession, EngineCtx, QueryOutcome};
use anydb_rel_sys::{CronJobRow, CronJobRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

use super::{ProbeMetric, ProbeStore, TestPlane, TestResult, assert_scan_limit_budget, exec};

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

pub(super) async fn seed_cron_rows(
  engine: &EngineCtx<ProbeStore, TestPlane>,
  tid: TenantId,
  base_ms: u64,
) -> TestResult {
  let mut cron_txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::CRON_JOB,
    )
    .await?;
  for idx in 1..=10_000_u64 {
    CronJobRow::put(
      &mut cron_txn,
      &CronJobRow {
        job_id: idx,
        tenant_id: tid.get(),
        name: format!("cjob{idx:05}"),
        expr: String::from("*/5 * * * *"),
        tz_offset_sec: 0,
        action: Vec::new(),
        enabled: true,
        next_fire_sec: 0,
        owner_epoch: 1,
        lease_until_ms: 0,
        created_ms: base_ms,
        updated_ms: base_ms,
        engine_kind: 1,
        username: String::from("admin"),
        db_name: String::new(),
        command: String::new(),
      },
    )
    .await?;
  }
  cron_txn.commit().await?;
  let mut orphan_txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::CRON_JOB,
    )
    .await?;
  CronJobRow::put(
    &mut orphan_txn,
    &CronJobRow {
      job_id: 10_001,
      tenant_id: tid.get(),
      name: String::from("cjob_orphan"),
      expr: String::from("*/5 * * * *"),
      tz_offset_sec: 0,
      action: Vec::new(),
      enabled: true,
      next_fire_sec: 0,
      owner_epoch: 1,
      lease_until_ms: 0,
      created_ms: base_ms,
      updated_ms: base_ms,
      engine_kind: 1,
      username: String::new(),
      db_name: String::new(),
      command: String::from("SELECT 7"),
    },
  )
  .await?;
  orphan_txn.commit().await?;
  Ok(())
}

pub(super) async fn check_cron_scan_budget(
  engine: &EngineCtx<ProbeStore, TestPlane>,
  tid: TenantId,
  sess: &mut EmbedSqlSession<ProbeStore, TestPlane>,
  metric: &ProbeMetric,
  prefixes: &[Vec<u8>],
) -> TestResult {
  let before_rows = exec(sess, "SELECT count(*) FROM cron.job").await?;
  assert_eq!(cell(&before_rows, 0, 0), "10001");
  metric.reset();
  let out = exec(
    sess,
    "SELECT cron.schedule('cjob05000', '*/5 * * * *', 'SELECT 1')",
  )
  .await?;
  assert_eq!(cell(&out, 0, 0), "5000");
  assert_scan_limit_budget(metric, prefixes)?;
  metric.reset();
  let out = exec(
    sess,
    "SELECT cron.schedule('cjob05000', '*/5 * * * *', 'SELECT 1')",
  )
  .await?;
  assert_eq!(cell(&out, 0, 0), "5000");
  assert_scan_limit_budget(metric, prefixes)?;
  let after_same_user = exec(sess, "SELECT count(*) FROM cron.job").await?;
  assert_eq!(cell(&after_same_user, 0, 0), "10001");

  // An empty-username row is a different owner even with the same job name.
  metric.reset();
  let out = exec(
    sess,
    "SELECT cron.schedule('cjob_orphan', '*/5 * * * *', 'SELECT 1')",
  )
  .await?;
  assert_eq!(cell(&out, 0, 0), "10002");
  assert_scan_limit_budget(metric, prefixes)?;
  let after_other_user = exec(sess, "SELECT count(*) FROM cron.job").await?;
  assert_eq!(cell(&after_other_user, 0, 0), "10002");
  let txn = engine
    .rel_catalog()
    .begin(tid, DatabaseId::new(1), SchemaId::new(1), CronJobRow::TABLE)
    .await?;
  let original = CronJobRow::get(
    &txn,
    &CronJobRowKey {
      tenant_id: tid.get(),
      job_id: 10_001,
    },
  )
  .await?
  .ok_or("missing orphan cron row")?;
  let _ = txn.rollback().await;
  assert_eq!(original.job_id, 10_001);
  assert_eq!(original.name, "cjob_orphan");
  assert!(original.username.is_empty());
  assert_eq!(original.command, "SELECT 7");
  Ok(())
}
