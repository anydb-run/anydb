use std::slice;

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_cron::MockCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{CRON_JOB_SCHEMA, CronJobRow, CronJobRowKey};
use anydb_spi_cron::{CronAction, CronEngineKind, CronErr, CronJobMeta, CronStore};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, JobId, NodeId, SchemaId, TenantId};
use anydb_store::KvRelEngine;

use super::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

fn job(id: u64, tz_offset_sec: i32) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(id).unwrap(),
    tenant_id: TenantId::new(id + 10).unwrap(),
    username: Box::from(""),
    name: "zone".into(),
    expr: "* * * * *".into(),
    tz_offset_sec,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: "test".into(),
      cmd: "SELECT 1".into(),
    },
    enabled: true,
    next_fire_sec: 100,
  }
}

async fn check_offsets(store: impl CronStore) -> Vec<CronJobMeta> {
  for offset in [-43_201, 50_401, i32::MIN, i32::MAX] {
    assert_eq!(
      store.upsert_job(job(1, offset)).await,
      Err(CronErr::InvalidTz)
    );
  }
  let missing = job(1, 0);
  assert_eq!(
    store
      .get_job(missing.tenant_id, missing.job_id)
      .await
      .unwrap(),
    None
  );
  assert!(store.poll_due(100, 10).await.unwrap().is_empty());
  let mut accepted = Vec::new();
  for offset in [-43_200, 0, 50_400] {
    let valid = job(1, offset);
    store.upsert_job(valid.clone()).await.unwrap();
    let mut invalid = job(1, 50_401);
    invalid.enabled = false;
    assert_eq!(store.upsert_job(invalid).await, Err(CronErr::InvalidTz));
    assert_eq!(
      store.poll_due(100, 10).await.unwrap(),
      slice::from_ref(&valid)
    );
    accepted.push(valid);
  }
  accepted
}

#[test]
fn if261_reject_out_of_range_offsets_before_insert_or_update() {
  block_on(box_fut(async {
    let kv_accepted = check_offsets(KvCronStore::new(MemKvStore::new())).await;
    let mock_accepted = check_offsets(MockCronStore::new()).await;
    assert_eq!(
      kv_accepted
        .iter()
        .map(|meta| meta.tz_offset_sec)
        .collect::<Vec<_>>(),
      vec![-43_200, 0, 50_400]
    );
    assert_eq!(mock_accepted, kv_accepted);
  }));
}

// Reproduces a row persisted behind the write validation layer.
async fn corrupt_row(kv: MemKvStore, target: &CronJobMeta, edit: impl FnOnce(&mut CronJobRow)) {
  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&CRON_JOB_SCHEMA);
  rel.register_table(CRON_JOB_SCHEMA.to_table_meta());
  let mut txn = rel
    .begin(
      target.tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .unwrap();
  let key = CronJobRowKey {
    tenant_id: target.tenant_id.get(),
    job_id: target.job_id.get(),
  };
  let mut row = CronJobRow::get(&txn, &key).await.unwrap().unwrap();
  edit(&mut row);
  CronJobRow::put(&mut txn, &row).await.unwrap();
  txn.commit().await.unwrap();
}

fn assert_corrupt_row(err: CronErr, detail: &str) {
  assert!(
    matches!(&err, CronErr::Store(msg) if msg.contains("corrupt cron_job row") && msg.contains(detail)),
    "unexpected err: {err:?}"
  );
}

#[test]
fn gv4_68_invalid_expression_rejected_before_insert_or_update() {
  block_on(box_fut(async {
    let store = KvCronStore::new(MemKvStore::new());
    let mut bad = job(1, 0);
    bad.expr = "not a cron".into();
    assert!(matches!(
      store.upsert_job(bad.clone()).await,
      Err(CronErr::InvalidExpr(_))
    ));
    assert_eq!(
      store.get_job(bad.tenant_id, bad.job_id).await.unwrap(),
      None
    );
    assert!(store.poll_due(100, 10).await.unwrap().is_empty());

    let valid = job(1, 0);
    store.upsert_job(valid.clone()).await.unwrap();
    assert!(matches!(
      store.upsert_job(bad).await,
      Err(CronErr::InvalidExpr(_))
    ));
    assert_eq!(
      store.get_job(valid.tenant_id, valid.job_id).await.unwrap(),
      Some(valid)
    );
  }));
}

#[test]
fn gv4_68_corrupt_tz_offset_rejected_on_decode() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    let store = KvCronStore::new(kv.clone());
    for id in 1..=3 {
      store.upsert_job(job(id, 0)).await.unwrap();
    }
    let bad = job(2, 0);
    corrupt_row(kv, &bad, |row| row.tz_offset_sec = 50_401).await;

    assert_corrupt_row(
      store.get_job(bad.tenant_id, bad.job_id).await.unwrap_err(),
      "timezone offset",
    );
    assert_corrupt_row(
      store.list_job(bad.tenant_id).await.unwrap_err(),
      "timezone offset",
    );
    assert_corrupt_row(
      store.poll_due(100, 10).await.unwrap_err(),
      "timezone offset",
    );

    let target = RecordingTarget::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      target.clone(),
      RecordingErrorSink::default(),
    );
    assert_corrupt_row(sched.tick(100, 3).await.unwrap_err(), "timezone offset");
    assert!(target.fired.borrow().is_empty());

    store.upsert_job(bad).await.unwrap();
    assert_eq!(sched.tick(100, 3).await.unwrap().succeeded, 3);
  }));
}

#[test]
fn gv4_68_corrupt_expression_rejected_on_decode() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    let store = KvCronStore::new(kv.clone());
    let bad = job(1, 0);
    store.upsert_job(bad.clone()).await.unwrap();
    corrupt_row(kv, &bad, |row| row.expr = String::from("not a cron")).await;

    assert_corrupt_row(
      store.get_job(bad.tenant_id, bad.job_id).await.unwrap_err(),
      "invalid cron expression",
    );
    assert_corrupt_row(
      store
        .get_job_by_name(bad.tenant_id, &bad.username, &bad.name)
        .await
        .unwrap_err(),
      "invalid cron expression",
    );
    assert_corrupt_row(
      store.list_job(bad.tenant_id).await.unwrap_err(),
      "invalid cron expression",
    );
    assert_corrupt_row(
      store.poll_due(100, 10).await.unwrap_err(),
      "invalid cron expression",
    );
  }));
}
