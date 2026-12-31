use std::{cell::Cell, future::pending, rc::Rc};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CronRunRow};
use anydb_spi_cron::{CronAction, CronClaimReq, CronJobMeta, CronStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, JobId, NodeId, SchemaId, TenantId};
use anydb_store::{KvRelEngine, rel_table_range};
use hlc_clock::HlcTs;

use super::{
  common::{RecordingErrorSink, RecordingTarget, block_on, box_fut},
  lock_faults::{LockAt, TxnLock, with_txn_lock},
};

#[derive(Clone, Default)]
struct ScanLimitTracker {
  max_limit: Rc<Cell<usize>>,
}

impl ScanLimitTracker {
  fn reset(&self) {
    self.max_limit.set(0);
  }

  fn record(&self, range: &KeyRange) {
    if range.limit > self.max_limit.get() {
      self.max_limit.set(range.limit);
    }
  }
}

#[derive(Clone)]
struct ScanBoundKvStore {
  inner: MemKvStore,
  tracker: ScanLimitTracker,
}

impl ScanBoundKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      tracker: ScanLimitTracker::default(),
    }
  }
}

struct ScanBoundKvTxn<T> {
  inner: T,
  tracker: ScanLimitTracker,
}

impl<T: KvTxn> KvTxn for ScanBoundKvTxn<T> {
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
    self.tracker.record(range);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.tracker.record(range);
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

impl KvStore for ScanBoundKvStore {
  type Txn = ScanBoundKvTxn<<MemKvStore as KvStore>::Txn>;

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
    self.tracker.record(range);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.tracker.record(range);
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
    Ok(ScanBoundKvTxn {
      inner: self.inner.begin(deadline).await?,
      tracker: self.tracker.clone(),
    })
  }
}

fn make_worker_job(
  tenant_id: TenantId,
  job_id: JobId,
  next_fire_sec: i64,
  payload_len: usize,
  fill: u8,
) -> CronJobMeta {
  CronJobMeta {
    tenant_id,
    username: Box::from(""),
    job_id,
    name: Box::from(format!("j-{}-{}", tenant_id.get(), job_id.get())),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::WorkerFn {
      target: Box::from("queue/run"),
      payload: vec![fill; payload_len],
    },
    enabled: true,
    next_fire_sec,
  }
}

#[test]
fn if248_zero_limit_and_empty_directory_skip_scans_and_dispatch() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);

    // 1. Empty tenant directory returns empty results without error.
    let empty_dir = KvCronStore::new(kv.clone());
    assert_eq!(empty_dir.next_wake_ms().await.unwrap(), None);
    assert!(empty_dir.poll_due(i64::MAX, 16).await.unwrap().is_empty());
    assert!(
      empty_dir
        .poll_expired_run(u64::MAX, 16)
        .await
        .unwrap()
        .is_empty()
    );
    let empty_dir_sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      empty_dir,
      RecordingTarget::default(),
      RecordingErrorSink::default(),
    );
    assert_eq!(
      empty_dir_sched.tick(1_000, 16).await.unwrap(),
      TickStats::default()
    );
    assert_eq!(
      empty_dir_sched.tick(1_000, 0).await.unwrap(),
      TickStats::default()
    );

    // 2. Populated store with an explicit empty tenant scope performs zero scans across scheduler entrypoints.
    let active = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(10).unwrap();
    active
      .upsert_job(make_worker_job(tenant, JobId::new(1).unwrap(), 50, 8, 1))
      .await
      .unwrap();
    active
      .upsert_job(make_worker_job(tenant, JobId::new(2).unwrap(), 40, 8, 2))
      .await
      .unwrap();
    active
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: JobId::new(2).unwrap(),
        fire_sec: 40,
        next_fire_sec: 100,
        now_ms: 40_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .unwrap()
      .unwrap();

    let empty_scope = KvCronStore::with_tenants(kv.clone(), Vec::new());
    let empty_target = RecordingTarget::default();
    let scoped_sched = ShardCronSched::routed(
      NodeId::new(2),
      empty_scope.clone(),
      empty_target.clone(),
      RecordingErrorSink::default(),
    );
    let scans_before = kv.scan_call_cnt();
    assert_eq!(empty_scope.next_wake_ms().await.unwrap(), None);
    assert_eq!(
      scoped_sched.tick(200, 16).await.unwrap(),
      TickStats::default()
    );
    assert_eq!(
      scoped_sched.tick_at(200_000, 16).await.unwrap(),
      TickStats::default()
    );
    assert_eq!(
      scoped_sched
        .tick_with_timeout(200, 16, |_| pending::<()>())
        .await
        .unwrap(),
      TickStats::default()
    );
    assert_eq!(kv.scan_call_cnt(), scans_before);
    assert!(empty_target.fired.borrow().is_empty());

    // 3. Zero-limit calls on an active scheduler exit early with zero KV scans and without advancing cursors.
    let active_target = RecordingTarget::default();
    let active_sched = ShardCronSched::new(
      1,
      NodeId::new(3),
      active.clone(),
      active_target.clone(),
      RecordingErrorSink::default(),
    );
    let scans_zero = kv.scan_call_cnt();
    assert!(active.poll_due(i64::MAX, 0).await.unwrap().is_empty());
    assert!(
      active
        .poll_expired_run(u64::MAX, 0)
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(
      active_sched.tick(200, 0).await.unwrap(),
      TickStats::default()
    );
    assert_eq!(
      active_sched.tick_at(200_000, 0).await.unwrap(),
      TickStats::default()
    );
    assert_eq!(
      active_sched
        .tick_with_timeout(200, 0, |_| pending::<()>())
        .await
        .unwrap(),
      TickStats::default()
    );
    assert_eq!(kv.scan_call_cnt(), scans_zero);
    assert!(active_target.fired.borrow().is_empty());

    // At t=200s, the expired run (job 2 at 40s) and both due jobs (job 1 at 50s, job 2 at 100s) fire.
    let stats = active_sched.tick(200, 4).await.unwrap();
    assert_eq!(
      stats,
      TickStats {
        polled: 3,
        succeeded: 3,
        failed: 0,
      }
    );
    assert_eq!(
      active_target.fired.borrow().as_slice(),
      &[(2, 40, true), (1, 50, true), (2, 100, true)]
    );
  }));
}

#[test]
fn if248_expired_tie_break_on_fire_sec_and_large_payload_scan_bounds() {
  block_on(box_fut(async {
    const LIMIT: usize = 4;
    let kv = ScanBoundKvStore::new(1);
    let tenant_li = [30_u64, 20, 10]
      .into_iter()
      .map(|id| TenantId::new(id).unwrap())
      .collect::<Vec<_>>();
    let store = KvCronStore::with_tenants(kv.clone(), tenant_li.clone());

    for &tenant_id in &tenant_li {
      let tid = tenant_id.get();
      let p1 = if tid == 10 || tid == 30 { 64 * 1024 } else { 8 };
      let p2 = if tid == 20 { 64 * 1024 } else { 8 };
      store
        .upsert_job(make_worker_job(
          tenant_id,
          JobId::new(1).unwrap(),
          500,
          p1,
          0xAA,
        ))
        .await
        .unwrap();
      store
        .upsert_job(make_worker_job(
          tenant_id,
          JobId::new(2).unwrap(),
          500,
          p2,
          0xBB,
        ))
        .await
        .unwrap();
    }

    // Seed multiple running rows sharing (lease_until_ms, tenant_id, job_id) across signed fire_sec values.
    let rel = KvRelEngine::new(kv.clone());
    rel.register_static_table(&CRON_RUN_SCHEMA);
    rel.register_table(CRON_RUN_SCHEMA.to_table_meta());
    let seeded_runs = [
      (30_u64, 2_u64, 99_i64, 40_000_u64),
      (30, 1, 10, 50_000),
      (30, 1, -30, 50_000),
      (20, 1, 20, 50_000),
      (20, 1, -10, 50_000),
      (10, 1, 30, 50_000),
      (10, 1, -5, 50_000),
      (10, 1, -40, 50_000),
      (10, 1, 5, 50_000),
    ];
    for &(tid_raw, jid_raw, fire_sec, lease_until_ms) in &seeded_runs {
      let tid = TenantId::new(tid_raw).unwrap();
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(0),
          SchemaId::new(0),
          sys_table_id::CRON_RUN,
        )
        .await
        .unwrap();
      CronRunRow::put(
        &mut txn,
        &CronRunRow {
          job_id: jid_raw,
          fire_sec,
          tenant_id: tid_raw,
          node_id: 1,
          state: CRON_RUN_RUNNING,
          claim_gen: 1,
          lease_until_ms,
          attempt: 1,
          finished_sec: 0,
          err_msg: None,
          engine_kind: 1,
          username: String::new(),
          db_name: String::new(),
          command: String::new(),
          job_pid: 0,
          return_message: String::new(),
        },
      )
      .await
      .unwrap();
      txn.commit().await.unwrap();
    }

    kv.tracker.reset();
    let due_li = store.poll_due(1_000, LIMIT).await.unwrap();
    assert!(
      kv.tracker.max_limit.get() <= LIMIT,
      "due scan limit must stay <= {LIMIT}, got {}",
      kv.tracker.max_limit.get()
    );
    assert_eq!(
      due_li
        .iter()
        .map(|job| (job.next_fire_sec, job.tenant_id.get(), job.job_id.get()))
        .collect::<Vec<_>>(),
      vec![(500, 10, 1), (500, 10, 2), (500, 20, 1), (500, 20, 2)]
    );
    assert!(
      matches!(&due_li[0].action, CronAction::WorkerFn { payload, .. } if payload.len() == 64 * 1024 && payload[0] == 0xAA)
    );
    assert!(
      matches!(&due_li[3].action, CronAction::WorkerFn { payload, .. } if payload.len() == 64 * 1024 && payload[0] == 0xBB)
    );

    kv.tracker.reset();
    let expired_li = store.poll_expired_run(60_000, LIMIT).await.unwrap();
    assert!(
      kv.tracker.max_limit.get() <= 64,
      "expired scan limit must stay bounded <= 64, got {}",
      kv.tracker.max_limit.get()
    );
    assert_eq!(
      expired_li
        .iter()
        .map(|run| (run.tenant_id.get(), run.job_id.get(), run.fire_sec))
        .collect::<Vec<_>>(),
      vec![(30, 2, 99), (10, 1, -40), (10, 1, -5), (10, 1, 5)]
    );
  }));
}

#[test]
fn if248_thousand_tenants_limit_16_lock_isolation_and_recovery() {
  block_on(box_fut(async {
    const LIMIT: usize = 16;
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let blocked_tid = TenantId::new(7).unwrap();
    let prefix_li = [sys_table_id::CRON_JOB, sys_table_id::CRON_RUN]
      .into_iter()
      .map(|table| {
        rel_table_range(true, &blocked_tid.get().to_be_bytes(), table)
          .unwrap()
          .0
      })
      .collect();
    let lock = Rc::new(TxnLock {
      at: LockAt::Scan,
      prefix_li,
      active: Cell::new(false),
      hits: Cell::new(0),
    });
    let tenant_li = (1..=1_000_u64)
      .rev()
      .map(|id| TenantId::new(id).unwrap())
      .collect::<Vec<_>>();
    let store = KvCronStore::with_tenants(with_txn_lock(kv, Rc::clone(&lock)), tenant_li.clone());

    let mut due_all = Vec::with_capacity(2_000);
    let mut expired_all = Vec::with_capacity(2_000);
    for tenant_id in tenant_li {
      let tid = tenant_id.get();
      for id in [2_u64, 1] {
        let job_id = JobId::new(id).unwrap();
        let next_fire_sec = i64::try_from(1_000 + tid % 7 + id % 3).unwrap();
        let deadline = 10_000 + tid % 7 + id % 2;
        let fire_sec = i64::try_from(id).unwrap();
        let size = if (tid == 7 && id == 1) || (tid == 14 && id == 1) || (tid == 999 && id == 2) {
          64 * 1024
        } else {
          8
        };
        store
          .upsert_job(make_worker_job(tenant_id, job_id, fire_sec, size, 0x5A))
          .await
          .unwrap();
        store
          .claim_due(CronClaimReq {
            tenant_id,
            job_id,
            fire_sec,
            next_fire_sec,
            now_ms: 1,
            lease_ms: deadline - 1,
            owner_node: NodeId::new(222),
            owner_epoch: Epoch::new(1),
          })
          .await
          .unwrap()
          .unwrap();
        due_all.push((next_fire_sec, tid, id));
        expired_all.push((deadline, tid, id, fire_sec));
      }
    }
    due_all.sort_unstable();
    expired_all.sort_unstable();

    let due_unlocked = due_all
      .iter()
      .copied()
      .filter(|&(_, tid, _)| tid != blocked_tid.get())
      .take(LIMIT)
      .collect::<Vec<_>>();
    let expired_unlocked = expired_all
      .iter()
      .copied()
      .filter(|&(_, tid, ..)| tid != blocked_tid.get())
      .take(LIMIT)
      .collect::<Vec<_>>();

    lock.active.set(true);
    let job_li = store.poll_due(i64::MAX, LIMIT).await.unwrap();
    assert_eq!(lock.hits.get(), 1);
    assert_eq!(job_li.len(), LIMIT);
    assert!(job_li.iter().all(|job| job.tenant_id != blocked_tid));
    assert!(
      matches!(&job_li[0].action, CronAction::WorkerFn { payload, .. } if payload.len() == 64 * 1024)
    );
    assert_eq!(
      job_li
        .iter()
        .map(|job| (job.next_fire_sec, job.tenant_id.get(), job.job_id.get()))
        .collect::<Vec<_>>(),
      due_unlocked
    );

    lock.hits.set(0);
    let run_li = store.poll_expired_run(u64::MAX, LIMIT).await.unwrap();
    assert_eq!(lock.hits.get(), 1);
    assert_eq!(run_li.len(), LIMIT);
    assert!(run_li.iter().all(|run| run.tenant_id != blocked_tid));
    assert_eq!(
      run_li
        .iter()
        .map(|run| (run.tenant_id.get(), run.job_id.get(), run.fire_sec))
        .collect::<Vec<_>>(),
      expired_unlocked
        .iter()
        .map(|&(_, tid, id, fire)| (tid, id, fire))
        .collect::<Vec<_>>()
    );

    lock.active.set(false);
    let recovered_due = store.poll_due(i64::MAX, LIMIT).await.unwrap();
    assert_eq!(recovered_due[0].tenant_id, blocked_tid);
    assert!(
      matches!(&recovered_due[0].action, CronAction::WorkerFn { payload, .. } if payload.len() == 64 * 1024)
    );
    assert_eq!(
      recovered_due
        .iter()
        .map(|job| (job.next_fire_sec, job.tenant_id.get(), job.job_id.get()))
        .collect::<Vec<_>>(),
      due_all.into_iter().take(LIMIT).collect::<Vec<_>>()
    );

    let recovered_expired = store.poll_expired_run(u64::MAX, LIMIT).await.unwrap();
    assert_eq!(recovered_expired[0].tenant_id, blocked_tid);
    assert_eq!(
      recovered_expired
        .iter()
        .map(|run| (run.tenant_id.get(), run.job_id.get(), run.fire_sec))
        .collect::<Vec<_>>(),
      expired_all
        .into_iter()
        .take(LIMIT)
        .map(|(_, tid, id, fire)| (tid, id, fire))
        .collect::<Vec<_>>()
    );
  }));
}
