//! Regression tests for R3L10_05 (`mark_removed_job_orphans` cursor-paginated index scan).

use core::cell::{Cell, RefCell};
use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  CRON_JOB_SCHEMA, CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED,
  CronJobRow, CronRunRow, CronRunRowKey, schema_to_table_meta,
};
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronRunStatus, CronStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, JobId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

const PAGE_LIMIT_BOUND: usize = 256;

#[derive(Clone)]
struct SleepWake;

impl RemoteWake for SleepWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct SleepDriver;

impl IoDriver for SleepDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

fn block_on<F: Future>(fut: F) -> F::Output {
  Executor::new(Rc::new(SleepDriver)).block_on(fut)
}

#[derive(Default)]
struct ScanStats {
  scan_cnt: Cell<usize>,
  max_limit: Cell<usize>,
  limit_li: RefCell<Vec<usize>>,
}

impl ScanStats {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.max_limit.set(0);
    self.limit_li.borrow_mut().clear();
  }

  fn record(&self, range: &KeyRange) {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    if range.limit > self.max_limit.get() {
      self.max_limit.set(range.limit);
    }
    self.limit_li.borrow_mut().push(range.limit);
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: Rc<ScanStats>,
}

impl CountingKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      stats: Rc::new(ScanStats::default()),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: Rc<ScanStats>,
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.stats.record(range);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.record(range);
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.stats.record(range);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.record(range);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingKvTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

fn build_rel(kv: CountingKvStore) -> KvRelEngine<CountingKvStore> {
  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&CRON_JOB_SCHEMA);
  rel.register_table(schema_to_table_meta(&CRON_JOB_SCHEMA));
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(schema_to_table_meta(&CRON_RUN_SCHEMA));
  rel
}

#[test]
fn remove_job_paginates_thousand_running_cron_runs_without_unbounded_scan() {
  block_on(async {
    let kv = CountingKvStore::new(10);
    let stats = Rc::clone(&kv.stats);
    let store = KvCronStore::with_tenants(kv.clone(), vec![TenantId::new(9).expect("tenant")]);
    let rel = build_rel(kv);
    let tenant_id = TenantId::new(9).expect("tenant");
    let target_job = JobId::new(101).expect("target job");
    let keep_job = JobId::new(202).expect("keep job");

    store
      .upsert_job(CronJobMeta {
        job_id: target_job,
        tenant_id,
        name: Box::from("target-job"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: "app".into(),
          cmd: "select 1".into(),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .expect("upsert target job");
    store
      .upsert_job(CronJobMeta {
        job_id: keep_job,
        tenant_id,
        name: Box::from("keep-job"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: "app".into(),
          cmd: "select 2".into(),
        },
        enabled: true,
        next_fire_sec: 200,
      })
      .await
      .expect("upsert keep job");

    // Seed 1,000 active `CRON_RUN_RUNNING` rows (600 target + 400 bystander) including
    // duplicate `lease_until_ms` ties straddling the 256-row page boundary, plus 150
    // completed history rows that must be untouched.
    for batch_idx in 0..10_i64 {
      let mut txn = rel
        .begin(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          sys_table_id::CRON_RUN,
        )
        .await
        .expect("begin seed txn");
      for offset in 0..100_i64 {
        let seq = batch_idx * 100 + offset;
        let job_id = if seq % 5 < 3 {
          target_job.get()
        } else {
          keep_job.get()
        };
        let row = CronRunRow {
          job_id,
          fire_sec: seq + 1,
          tenant_id: tenant_id.get(),
          node_id: 1,
          state: CRON_RUN_RUNNING,
          claim_gen: 1,
          lease_until_ms: 10_000 + u64::try_from(seq / 12).expect("non-negative") * 50,
          attempt: 1,
          finished_sec: 0,
          err_msg: None,
        };
        CronRunRow::put(&mut txn, &row)
          .await
          .expect("put running row");
      }
      txn.commit().await.expect("commit running batch");
    }

    let mut hist_txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .expect("begin history txn");
    for idx in 0..150_i64 {
      let row = CronRunRow {
        job_id: target_job.get(),
        fire_sec: -(idx + 1),
        tenant_id: tenant_id.get(),
        node_id: 1,
        state: CRON_RUN_SUCCEEDED,
        claim_gen: 1,
        lease_until_ms: 0,
        attempt: 1,
        finished_sec: 50,
        err_msg: None,
      };
      CronRunRow::put(&mut hist_txn, &row)
        .await
        .expect("put history row");
    }
    hist_txn.commit().await.expect("commit history");

    stats.reset();
    let removed = store
      .remove_job(tenant_id, target_job)
      .await
      .expect("remove job");
    assert!(removed);
    assert!(
      stats.max_limit.get() <= PAGE_LIMIT_BOUND,
      "index range scan must stay bounded to <= {PAGE_LIMIT_BOUND}, observed {}",
      stats.max_limit.get()
    );
    assert!(
      stats.scan_cnt.get() >= 4,
      "1,000 running rows must paginate across >= 4 bounded index scans, got {}",
      stats.scan_cnt.get()
    );
    assert!(
      stats
        .limit_li
        .borrow()
        .iter()
        .all(|&lim| lim <= PAGE_LIMIT_BOUND),
      "every scan request limit must be <= {PAGE_LIMIT_BOUND}: {:?}",
      stats.limit_li.borrow()
    );

    let check_txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .expect("begin verify txn");
    for seq in 0..1_000_i64 {
      let job_id = if seq % 5 < 3 {
        target_job.get()
      } else {
        keep_job.get()
      };
      let expected_state = if seq % 5 < 3 {
        CRON_RUN_ORPHANED
      } else {
        CRON_RUN_RUNNING
      };
      let key = CronRunRowKey {
        tenant_id: tenant_id.get(),
        job_id,
        fire_sec: seq + 1,
      };
      let row = CronRunRow::get(&check_txn, &key)
        .await
        .expect("get running row")
        .expect("running row present");
      assert_eq!(
        row.state, expected_state,
        "seq={seq} job_id={job_id} orphan state mismatch"
      );
    }
    for idx in 0..150_i64 {
      let key = CronRunRowKey {
        tenant_id: tenant_id.get(),
        job_id: target_job.get(),
        fire_sec: -(idx + 1),
      };
      let row = CronRunRow::get(&check_txn, &key)
        .await
        .expect("get history row")
        .expect("history row present");
      assert_eq!(
        row.state, CRON_RUN_SUCCEEDED,
        "completed history row must remain untouched"
      );
    }
    check_txn.rollback().await.expect("rollback verify txn");

    // Expired run polling retires orphaned runs of `target_job` while
    // surfacing `keep_job`'s live runs cleanly.
    let expired = store
      .poll_expired_run(200_000, 64)
      .await
      .expect("poll expired");
    assert!(!expired.is_empty());
    assert!(
      expired.iter().all(|r| r.job_id == keep_job),
      "removed job's orphaned runs must never resurface as live"
    );
    let after_runs = store
      .list_run(tenant_id, target_job, None, 1_000)
      .await
      .expect("list target runs");
    let failed_cnt = after_runs
      .iter()
      .filter(|r| r.status == CronRunStatus::Failed)
      .count();
    assert!(failed_cnt > 0);
    assert_eq!(after_runs.len(), 750);
  });
}

#[test]
fn row_to_run_rejects_unknown_state_99_and_corrupt_cron_action_header() {
  block_on(async {
    let kv = CountingKvStore::new(1);
    let store = KvCronStore::with_tenants(kv.clone(), vec![TenantId::new(11).expect("tenant")]);
    let rel = build_rel(kv);
    let tenant_id = TenantId::new(11).expect("tenant");
    let job_id = JobId::new(77).expect("job");

    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .expect("begin run txn");
    let bad_run = CronRunRow {
      job_id: job_id.get(),
      fire_sec: 1_700_000_000,
      tenant_id: tenant_id.get(),
      node_id: 1,
      state: 99,
      claim_gen: 1,
      lease_until_ms: 0,
      attempt: 1,
      finished_sec: 1_700_000_001,
      err_msg: None,
    };
    CronRunRow::put(&mut txn, &bad_run)
      .await
      .expect("put corrupt run");
    txn.commit().await.expect("commit corrupt run");

    let err = store
      .list_run(tenant_id, job_id, None, 10)
      .await
      .expect_err("unknown state = 99 must fail closed instead of defaulting");
    assert!(matches!(err, CronErr::Store(_)), "unexpected err: {err:?}");

    let mut job_txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .expect("begin job txn");
    let bad_job = CronJobRow {
      job_id: job_id.get(),
      tenant_id: tenant_id.get(),
      name: String::from("bad-action"),
      expr: String::from("* * * * *"),
      tz_offset_sec: 0,
      action: b"CRA\x09corrupt".to_vec(),
      enabled: true,
      next_fire_sec: 100,
      owner_epoch: 1,
      lease_until_ms: 0,
      created_ms: 1,
      updated_ms: 1,
    };
    CronJobRow::put(&mut job_txn, &bad_job)
      .await
      .expect("put bad job");
    job_txn.commit().await.expect("commit bad job");

    let job_err = store
      .get_job(tenant_id, job_id)
      .await
      .expect_err("bad CronWireAction header version must be rejected");
    assert!(
      matches!(job_err, CronErr::Store(_)),
      "unexpected err: {job_err:?}"
    );
  });
}
