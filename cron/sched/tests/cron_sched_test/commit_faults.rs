use std::{
  cell::{Cell, RefCell},
  future::{Future, pending, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use anydb_cron_sched::{CronWake, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget, parse_action,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerErr, WorkerResult};
use anydb_store::rel_table_range;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::HlcTs;

use super::common::*;

#[derive(Clone)]
struct CommitFaultKvStore {
  inner: MemKvStore,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
}

impl CommitFaultKvStore {
  fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      next_commit_err: Rc::new(RefCell::new(None)),
    }
  }

  fn inject_next_commit_err(&self, err: KvErr) {
    *self.next_commit_err.borrow_mut() = Some(err);
  }
}

struct CommitFaultKvTxn<T> {
  inner: T,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
}

impl<T: KvTxn> KvTxn for CommitFaultKvTxn<T> {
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
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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
    let injected = self.next_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CommitFaultKvStore {
  type Txn = CommitFaultKvTxn<<MemKvStore as KvStore>::Txn>;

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
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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
    Ok(CommitFaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      next_commit_err: Rc::clone(&self.next_commit_err),
    })
  }
}

#[test]
fn commit_stage_key_locked_vs_conflict_and_claim_fenced_mapping() {
  block_on(async {
    let kv = CommitFaultKvStore::new(5);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(202).unwrap();
    let job_id = JobId::new(1).unwrap();

    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        name: Box::from("commit-err-map"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();

    let claim_req = CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(1),
      owner_epoch: Epoch::new(5),
    };

    // 1. KeyLocked at claim_due commit stage returns retryable CronErr::KeyLocked (not Ok(None)).
    kv.inject_next_commit_err(KvErr::KeyLocked);
    let claim_locked_err = store.claim_due(claim_req).await.unwrap_err();
    assert_eq!(claim_locked_err, CronErr::KeyLocked);
    assert!(claim_locked_err.is_retryable());

    // Genuine OCC / uniqueness conflicts at claim_due commit stage still yield Ok(None).
    kv.inject_next_commit_err(KvErr::Conflict);
    assert_eq!(store.claim_due(claim_req).await.unwrap(), None);
    kv.inject_next_commit_err(KvErr::AlreadyExists);
    assert_eq!(store.claim_due(claim_req).await.unwrap(), None);

    // Retrying claim_due after transient KeyLocked succeeds cleanly.
    let claim = store.claim_due(claim_req).await.unwrap().unwrap();

    // 2. KeyLocked at complete_run commit stage returns retryable CronErr::KeyLocked.
    kv.inject_next_commit_err(KvErr::KeyLocked);
    let complete_locked_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_locked_err, CronErr::KeyLocked);
    assert!(complete_locked_err.is_retryable());

    // Genuine OCC / uniqueness conflicts at complete_run commit stage map to non-retryable ClaimFenced.
    kv.inject_next_commit_err(KvErr::Conflict);
    let complete_conflict_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_conflict_err, CronErr::ClaimFenced);
    assert!(!complete_conflict_err.is_retryable());

    kv.inject_next_commit_err(KvErr::AlreadyExists);
    let complete_dup_err = store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(complete_dup_err, CronErr::ClaimFenced);
    assert!(!complete_dup_err.is_retryable());

    // Retrying complete_run after transient KeyLocked / fault succeeds.
    store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    // Real generation takeover conflict on complete_run still returns ClaimFenced.
    let job_takeover = JobId::new(2).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: job_takeover,
        tenant_id: tenant,
        name: Box::from("takeover-fenced"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 2"),
        },
        enabled: true,
        next_fire_sec: 200,
      })
      .await
      .unwrap();
    let old_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_takeover,
        fire_sec: 200,
        next_fire_sec: 260,
        now_ms: 200_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    let new_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job_takeover,
        fire_sec: 200,
        next_fire_sec: 260,
        now_ms: 206_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(2),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    assert_eq!(new_claim.claim_gen, 2);
    let fenced_err = store
      .complete_run(&old_claim, 207, CronRunStatus::Succeeded, None)
      .await
      .unwrap_err();
    assert_eq!(fenced_err, CronErr::ClaimFenced);
    assert!(!fenced_err.is_retryable());
    store
      .complete_run(&new_claim, 207, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    // 3. KeyLocked at poll_expired_run orphan-retirement commit stage also returns CronErr::KeyLocked.
    let orphan_job = JobId::new(3).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: orphan_job,
        tenant_id: tenant,
        name: Box::from("orphan-lock"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 3"),
        },
        enabled: true,
        next_fire_sec: 300,
      })
      .await
      .unwrap();
    let _ = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: orphan_job,
        fire_sec: 300,
        next_fire_sec: 360,
        now_ms: 300_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap()
      .unwrap();
    assert!(store.remove_job(tenant, orphan_job).await.unwrap());

    kv.inject_next_commit_err(KvErr::KeyLocked);
    let poll_locked_err = store.poll_expired_run(305_000, 10).await.unwrap_err();
    assert_eq!(poll_locked_err, CronErr::KeyLocked);
    assert!(poll_locked_err.is_retryable());

    // Retrying poll_expired_run cleanly retires the orphan once lock clears.
    let expired = store.poll_expired_run(305_000, 10).await.unwrap();
    assert!(expired.is_empty());
  });
}
