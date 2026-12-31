use std::{cell::Cell, rc::Rc};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronRunStatus, CronStore,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TableId, TenantId};
use anydb_store::rel_table_range;
use hlc_clock::HlcTs;

use super::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

#[path = "run_loop_lock.rs"]
mod run_loop_lock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LockAt {
  Scan,
  Get,
}

pub(super) struct TxnLock {
  pub(super) at: LockAt,
  pub(super) prefix_li: Vec<Vec<u8>>,
  pub(super) active: Cell<bool>,
  pub(super) hits: Cell<usize>,
}

impl TxnLock {
  fn blocks(&self, at: LockAt, key: &[u8]) -> bool {
    if self.active.get() && self.at == at && self.prefix_li.iter().any(|p| key.starts_with(p)) {
      self.hits.set(self.hits.get() + 1);
      true
    } else {
      false
    }
  }
}

// Shared lock predicate for both transaction and LATEST reads: `lock_reads`
// fails every read, while `txn_lock` follows `LsmKvStore` semantics where a
// LATEST read also observes a locked key or an unresolved intent.
fn read_locked(
  lock_reads: &Rc<Cell<bool>>,
  txn_lock: Option<&Rc<TxnLock>>,
  at: LockAt,
  key: &[u8],
) -> bool {
  lock_reads.get() || txn_lock.is_some_and(|lock| lock.blocks(at, key))
}

fn read_keys_locked(
  lock_reads: &Rc<Cell<bool>>,
  txn_lock: Option<&Rc<TxnLock>>,
  key_li: &[&[u8]],
) -> bool {
  lock_reads.get()
    || txn_lock.is_some_and(|lock| key_li.iter().any(|key| lock.blocks(LockAt::Get, key)))
}

pub(super) fn with_txn_lock(inner: MemKvStore, lock: Rc<TxnLock>) -> impl KvStore + Clone {
  KeyLockedKvStore {
    inner,
    lock_reads: Rc::default(),
    txn_lock: Some(lock),
  }
}

#[derive(Clone)]
struct KeyLockedKvStore {
  inner: MemKvStore,
  lock_reads: Rc<Cell<bool>>,
  txn_lock: Option<Rc<TxnLock>>,
}

struct KeyLockedKvTxn<T> {
  inner: T,
  lock_reads: Rc<Cell<bool>>,
  txn_lock: Option<Rc<TxnLock>>,
}

impl<T: KvTxn> KvTxn for KeyLockedKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if read_keys_locked(&self.lock_reads, self.txn_lock.as_ref(), key_li) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
    }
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

impl KvStore for KeyLockedKvStore {
  type Txn = KeyLockedKvTxn<<MemKvStore as KvStore>::Txn>;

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
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if read_keys_locked(&self.lock_reads, self.txn_lock.as_ref(), key_li) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
    }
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
    Ok(KeyLockedKvTxn {
      inner: self.inner.begin(deadline).await?,
      lock_reads: Rc::clone(&self.lock_reads),
      txn_lock: self.txn_lock.clone(),
    })
  }
}

#[test]
fn if107_kv_key_locked_preserves_retryable_cron_err_variant() {
  block_on(box_fut(async {
    let lock_reads = Rc::new(Cell::new(false));
    let kv = KeyLockedKvStore {
      inner: MemKvStore::new(),
      lock_reads: Rc::clone(&lock_reads),
      txn_lock: None,
    };
    kv.inner.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("locked"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();

    lock_reads.set(true);
    for res in [
      store.get_job(tenant, job_id).await.map(|_| ()),
      store.list_job(tenant).await.map(|_| ()),
      store.list_run(tenant, job_id, None, 5).await.map(|_| ()),
      store.poll_due(200, 5).await.map(|_| ()),
      store.poll_expired_run(200_000, 5).await.map(|_| ()),
      store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 30_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(1),
        })
        .await
        .map(|_| ()),
    ] {
      let err = res.expect_err("locked store read must surface CronErr::KeyLocked");
      assert_eq!(err, CronErr::KeyLocked);
      assert!(err.is_retryable());
    }

    lock_reads.set(false);
    assert_eq!(
      store
        .get_job(tenant, job_id)
        .await
        .unwrap()
        .map(|j| j.job_id),
      Some(job_id)
    );
  }));
}

#[test]
fn if198_kv_cron_store_over_64_orphans_starvation_and_write_key_locked() {
  block_on(box_fut(async {
    // 1. Over 64 expired orphans (> EXPIRED_SCAN_BATCH_MIN = 64) in tenant_low must retire
    //    without starving tenant_high's live expired run even at limit = 1.
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant_low = TenantId::new(1001).unwrap();
    let tenant_high = TenantId::new(1002).unwrap();

    for idx in 1..=150_u64 {
      let jid = JobId::new(idx).unwrap();
      store
        .upsert_job(CronJobMeta {
          job_id: jid,
          tenant_id: tenant_low,
          username: Box::from(""),
          name: Box::from(format!("orphan-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 100,
        })
        .await
        .unwrap();
      let _ = store
        .claim_due(CronClaimReq {
          tenant_id: tenant_low,
          job_id: jid,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 10_000 + idx,
          lease_ms: 1_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(1),
        })
        .await
        .unwrap()
        .unwrap();
      assert!(store.remove_job(tenant_low, jid).await.unwrap());
    }

    let live_high = JobId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: live_high,
        tenant_id: tenant_high,
        username: Box::from(""),
        name: Box::from("live-high"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 2"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant_high,
        job_id: live_high,
        fire_sec: 100,
        next_fire_sec: 160,
        now_ms: 50_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(2),
        owner_epoch: Epoch::new(1),
      })
      .await
      .unwrap()
      .unwrap();

    let polled = store.poll_expired_run(100_000, 1).await.unwrap();
    assert_eq!(polled.len(), 1);
    assert_eq!(polled[0].tenant_id, tenant_high);
    assert_eq!(polled[0].job_id, live_high);

    // 2. KeyLocked on upsert_job and remove_job also surfaces retryable CronErr::KeyLocked.
    let lock_reads = Rc::new(Cell::new(false));
    let locked_kv = KeyLockedKvStore {
      inner: MemKvStore::new(),
      lock_reads: Rc::clone(&lock_reads),
      txn_lock: None,
    };
    locked_kv.inner.set_epoch(1);
    let locked_store = KvCronStore::new(locked_kv);
    let j_meta = CronJobMeta {
      job_id: JobId::new(7).unwrap(),
      tenant_id: tenant_low,
      username: Box::from(""),
      name: Box::from("lock-w"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::EngineCmd {
        engine: CronEngineKind::Pg,
        db_name: Box::from("ops"),
        cmd: Box::from("SELECT 1"),
      },
      enabled: true,
      next_fire_sec: 100,
    };
    locked_store.upsert_job(j_meta.clone()).await.unwrap();
    lock_reads.set(true);
    let up_err = locked_store.upsert_job(j_meta).await.unwrap_err();
    assert_eq!(up_err, CronErr::KeyLocked);
    assert!(up_err.is_retryable());
    let rm_err = locked_store
      .remove_job(tenant_low, JobId::new(7).unwrap())
      .await
      .unwrap_err();
    assert_eq!(rm_err, CronErr::KeyLocked);
    assert!(rm_err.is_retryable());
  }));
}

async fn locked_store(
  at: LockAt,
  table: TableId,
  blocked: &[u64],
  takeover: bool,
) -> (
  KvCronStore<impl KvStore + Clone>,
  Rc<TxnLock>,
  KvCronStore<MemKvStore>,
) {
  let kv = MemKvStore::new();
  kv.set_epoch(4);
  let tenant_li = [31, 32, 33].map(|id| TenantId::new(id).unwrap());
  let lock = Rc::new(TxnLock {
    at,
    prefix_li: tenant_li
      .iter()
      .filter(|tid| blocked.contains(&tid.get()))
      .map(|tid| {
        rel_table_range(true, &tid.get().to_be_bytes(), table)
          .unwrap()
          .0
      })
      .collect(),
    active: Cell::new(false),
    hits: Cell::new(0),
  });
  let verifier = KvCronStore::new(kv.clone());
  let store = KvCronStore::with_tenants(
    with_txn_lock(kv, Rc::clone(&lock)),
    tenant_li.into_iter().rev().collect(),
  );
  for tenant_id in tenant_li {
    let job_id = JobId::new(tenant_id.get()).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id,
        username: Box::from(""),
        name: "due".into(),
        expr: "* * * * *".into(),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: "ops".into(),
          cmd: "SELECT 1".into(),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();
    if takeover && tenant_id == tenant_li[0] {
      store
        .claim_due(CronClaimReq {
          tenant_id,
          job_id,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 1_000,
          owner_node: NodeId::new(4),
          owner_epoch: Epoch::new(4),
        })
        .await
        .unwrap()
        .unwrap();
    }
  }
  lock.active.set(true);
  (store, lock, verifier)
}

async fn if259_tick(
  at: LockAt,
  table: TableId,
  block_all: bool,
  takeover: bool,
) -> Vec<(u64, i64, bool)> {
  let tenant_li = [31, 32, 33].map(|id| TenantId::new(id).unwrap());
  let blocked: &[u64] = if block_all { &[31, 32, 33] } else { &[32] };
  let (store, lock, verifier) = locked_store(at, table, blocked, takeover).await;
  let target = RecordingTarget::default();
  let sched = ShardCronSched::routed(
    NodeId::new(9),
    store,
    target.clone(),
    RecordingErrorSink::default(),
  )
  .with_max_concurrency(1);
  let first = sched.tick(105, 3).await;
  assert_eq!(
    lock.hits.get(),
    if block_all { 3 } else { 1 },
    "transaction fault was not hit at {at:?}"
  );
  let expected: &[u64] = match (block_all, takeover) {
    (true, false) => &[],
    (true, true) => &[31],
    (false, _) => &[31, 33],
  };
  if expected.is_empty() {
    let err = first.unwrap_err();
    assert_eq!(err, CronErr::KeyLocked);
    assert!(err.is_retryable());
  } else {
    let tick = first.unwrap();
    assert_eq!(
      (tick.polled, tick.succeeded, tick.failed),
      (expected.len(), expected.len(), 0)
    );
  }
  assert!(
    target
      .fired
      .borrow()
      .iter()
      .map(|(id, ..)| *id)
      .eq(expected.iter().copied())
  );
  for tid in tenant_li {
    let run_li = verifier
      .list_run(tid, JobId::new(tid.get()).unwrap(), None, 2)
      .await
      .unwrap();
    if expected.contains(&tid.get()) {
      assert_eq!(run_li.len(), 1);
      assert_eq!(run_li[0].status, CronRunStatus::Succeeded);
      assert_eq!(run_li[0].node_id, NodeId::new(9));
      assert_eq!(
        run_li[0].attempt,
        if takeover && tid == tenant_li[0] {
          2
        } else {
          1
        }
      );
    } else {
      assert!(run_li.is_empty());
    }
  }
  lock.active.set(false);
  assert_eq!(
    sched.tick(105, 3).await.unwrap().succeeded,
    3 - expected.len()
  );
  assert_eq!(sched.tick(105, 3).await.unwrap().polled, 0);
  let mut fired = target.fired.borrow().clone();
  fired.sort_unstable();
  assert_eq!(
    fired,
    vec![(31, 100, true), (32, 100, true), (33, 100, true)]
  );
  fired
}

#[test]
fn if259_due_scan_lock_preserves_takeover_and_global_order() {
  block_on(box_fut(async {
    let all = [(31, 100, true), (32, 100, true), (33, 100, true)];
    assert_eq!(
      if259_tick(LockAt::Scan, sys_table_id::CRON_JOB, false, true).await,
      all
    );
    assert_eq!(
      if259_tick(LockAt::Scan, sys_table_id::CRON_JOB, true, true).await,
      all
    );
    assert_eq!(
      if259_tick(LockAt::Scan, sys_table_id::CRON_JOB, true, false).await,
      all
    );
    assert_eq!(
      if259_tick(LockAt::Get, sys_table_id::CRON_JOB, false, false).await,
      all
    );
  }));
}

#[test]
fn if259_claim_lock_drains_siblings_and_retries_when_all_blocked() {
  block_on(box_fut(async {
    let all = [(31, 100, true), (32, 100, true), (33, 100, true)];
    assert_eq!(
      if259_tick(LockAt::Get, sys_table_id::CRON_RUN, false, false).await,
      all
    );
    assert_eq!(
      if259_tick(LockAt::Get, sys_table_id::CRON_RUN, true, false).await,
      all
    );
  }));
}

#[test]
fn if259_locked_front_page_cannot_starve_another_tenant() {
  block_on(box_fut(async {
    let (store, lock, _) =
      locked_store(LockAt::Get, sys_table_id::CRON_RUN, &[31, 32], false).await;
    let target = RecordingTarget::default();
    let sched = ShardCronSched::routed(
      NodeId::new(9),
      store,
      target.clone(),
      RecordingErrorSink::default(),
    );
    for n in 1..=2 {
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(lock.hits.get(), n);
    }
    assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
    assert_eq!(&*target.fired.borrow(), &[(33, 100, true)]);
    assert_eq!(lock.hits.get(), 2);
    lock.active.set(false);
    assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
    assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
    assert_eq!(sched.tick(105, 1).await.unwrap().polled, 0);
    assert_eq!(
      &*target.fired.borrow(),
      &[(33, 100, true), (31, 100, true), (32, 100, true)]
    );
  }));
}

#[test]
fn if259_expired_scan_all_locked_still_dispatches_due() {
  block_on(box_fut(async {
    let (store, lock, _) =
      locked_store(LockAt::Scan, sys_table_id::CRON_RUN, &[31, 32, 33], false).await;
    let target = RecordingTarget::default();
    let sched = ShardCronSched::routed(
      NodeId::new(9),
      store,
      target.clone(),
      RecordingErrorSink::default(),
    )
    .with_max_concurrency(1);
    let stats = sched.tick(105, 3).await.unwrap();
    assert_eq!((stats.polled, stats.succeeded), (3, 3));
    assert_eq!(lock.hits.get(), 3);
    assert_eq!(
      &*target.fired.borrow(),
      &[(31, 100, true), (32, 100, true), (33, 100, true)]
    );
    lock.active.set(false);
    assert_eq!(sched.tick(105, 3).await.unwrap().polled, 0);
  }));
}

#[test]
fn if259_duplicate_after_locked_claim_cannot_hide_next_tenant() {
  block_on(box_fut(async {
    for limit in [1, 2] {
      let (store, lock, _) = locked_store(LockAt::Get, sys_table_id::CRON_RUN, &[31], false).await;
      let tid = TenantId::new(32).unwrap();
      let id = JobId::new(32).unwrap();
      let job = store.get_job(tid, id).await.unwrap().unwrap();
      let claim = store
        .claim_due(CronClaimReq {
          tenant_id: tid,
          job_id: id,
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 1000,
          owner_node: NodeId::new(4),
          owner_epoch: Epoch::new(4),
        })
        .await
        .unwrap()
        .unwrap();
      store
        .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      store.upsert_job(job).await.unwrap();
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store,
        target.clone(),
        RecordingErrorSink::default(),
      );
      assert_eq!(
        sched.tick(105, limit).await.unwrap_err(),
        CronErr::KeyLocked
      );
      assert_eq!(lock.hits.get(), 1);
      if limit == 1 {
        // The next page is a completed firing. Losing the cursor here
        // would send every subsequent poll back to the locked job.
        assert_eq!(sched.tick(105, limit).await.unwrap().polled, 0);
        assert_eq!(lock.hits.get(), 1);
      }
      assert_eq!(sched.tick(105, limit).await.unwrap().succeeded, 1);
      assert_eq!(&*target.fired.borrow(), &[(33, 100, true)]);
      lock.active.set(false);
      assert_eq!(sched.tick(105, limit).await.unwrap().succeeded, 1);
      assert_eq!(sched.tick(105, limit).await.unwrap().polled, 0);
      assert_eq!(&*target.fired.borrow(), &[(33, 100, true), (31, 100, true)]);
    }
  }));
}
