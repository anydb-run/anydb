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
struct KeyLockedKvStore {
  inner: MemKvStore,
  lock_reads: Rc<Cell<bool>>,
}

struct KeyLockedKvTxn<T> {
  inner: T,
  lock_reads: Rc<Cell<bool>>,
}

impl<T: KvTxn> KvTxn for KeyLockedKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.lock_reads.get() {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    if self.lock_reads.get() {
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
    })
  }
}

#[test]
fn if107_kv_key_locked_preserves_retryable_cron_err_variant() {
  block_on(async {
    let lock_reads = Rc::new(Cell::new(false));
    let kv = KeyLockedKvStore {
      inner: MemKvStore::new(),
      lock_reads: Rc::clone(&lock_reads),
    };
    kv.inner.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        name: Box::from("locked"),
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
  });
}

#[test]
fn if198_kv_cron_store_over_64_orphans_starvation_and_write_key_locked() {
  block_on(async {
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
          name: Box::from(format!("orphan-{idx}")),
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
        name: Box::from("live-high"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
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
    };
    locked_kv.inner.set_epoch(1);
    let locked_store = KvCronStore::new(locked_kv);
    let j_meta = CronJobMeta {
      job_id: JobId::new(7).unwrap(),
      tenant_id: tenant_low,
      name: Box::from("lock-w"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::DbCmd {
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
  });
}
