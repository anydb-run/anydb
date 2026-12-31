use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_cron_sched::{CronWake, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{CRON_JOB_SCHEMA, CronJobRow, CronJobRowKey, CronRunRowKey};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunStatus,
  CronStore, CronTarget,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelStaticTable, RelTxn, row_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, JobId, NodeId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use hlc_clock::HlcTs;

use super::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

struct CommitLock {
  key: Vec<u8>,
  active: Cell<bool>,
  hits: Cell<usize>,
}

#[derive(Clone)]
pub(super) struct CommitFaultKvStore {
  inner: MemKvStore,
  epoch_li: Rc<[Epoch]>,
  full_probe: Rc<Cell<usize>>,
  fence_cnt: Rc<Cell<usize>>,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
  next_rollback_err: Rc<RefCell<Option<KvErr>>>,
  lock: Option<Rc<CommitLock>>,
}

impl CommitFaultKvStore {
  pub(super) fn new(epoch: u64) -> Self {
    let inner = MemKvStore::new();
    inner.set_epoch(epoch);
    Self {
      inner,
      epoch_li: Rc::default(),
      full_probe: Rc::default(),
      fence_cnt: Rc::default(),
      next_commit_err: Rc::new(RefCell::new(None)),
      next_rollback_err: Rc::new(RefCell::new(None)),
      lock: None,
    }
  }

  fn inject_next_commit_err(&self, err: KvErr) {
    *self.next_commit_err.borrow_mut() = Some(err);
  }

  pub(super) fn inject_next_rollback_err(&self, err: KvErr) {
    *self.next_rollback_err.borrow_mut() = Some(err);
  }
}

pub(super) struct CommitFaultKvTxn<T> {
  inner: T,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
  next_rollback_err: Rc<RefCell<Option<KvErr>>>,
  lock: Option<Rc<CommitLock>>,
  writes_locked_row: bool,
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
    self.writes_locked_row |= self.lock.as_ref().is_some_and(|lock| lock.key == key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_locked_row |= self.lock.as_ref().is_some_and(|lock| lock.key == key);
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
    if self.writes_locked_row
      && let Some(lock) = self.lock
      && lock.active.get()
    {
      lock.hits.set(lock.hits.get() + 1);
      self.inner.rollback().await?;
      return Err(KvErr::KeyLocked);
    }
    let injected = self.next_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    let injected = self.next_rollback_err.borrow_mut().take();
    self.inner.rollback().await?;
    if let Some(err) = injected {
      return Err(err);
    }
    Ok(())
  }
}

impl KvStore for CommitFaultKvStore {
  type Txn = CommitFaultKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.full_probe.set(self.full_probe.get() + 1);
    self
      .epoch_li
      .iter()
      .copied()
      .max()
      .unwrap_or_else(|| self.inner.epoch())
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.fence_cnt.set(self.fence_cnt.get() + 1);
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
      next_rollback_err: Rc::clone(&self.next_rollback_err),
      lock: self.lock.clone(),
      writes_locked_row: false,
    })
  }
}

#[test]
fn if259_expired_claim_commit_lock_yields_to_next_run() {
  block_on(box_fut(async {
    for second_tenant in [31, 32] {
      let mut kv = CommitFaultKvStore::new(5);
      let first = CronRunRowKey {
        tenant_id: 31,
        job_id: 1,
        fire_sec: 100,
      };
      let key = row_key(
        true,
        first.shard_key().as_slice(),
        sys_table_id::CRON_RUN,
        first.to_handle().as_slice(),
      )
      .unwrap();
      let lock = Rc::new(CommitLock {
        key: key.as_slice().to_vec(),
        active: Cell::new(false),
        hits: Cell::new(0),
      });
      kv.lock = Some(Rc::clone(&lock));
      let tenant_li = [31, second_tenant].map(|tid| TenantId::new(tid).unwrap());
      let store = KvCronStore::with_tenants(kv, tenant_li.to_vec());
      for (tenant_id, id) in tenant_li.into_iter().zip([1, 2]) {
        let job_id = JobId::new(id).unwrap();
        store
          .upsert_job(CronJobMeta {
            job_id,
            tenant_id,
            username: Box::from(""),
            name: format!("job-{id}").into(),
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
        store
          .claim_due(CronClaimReq {
            tenant_id,
            job_id,
            fire_sec: 100,
            next_fire_sec: 160,
            now_ms: 100_000,
            lease_ms: 1_000,
            owner_node: NodeId::new(4),
            owner_epoch: Epoch::new(5),
          })
          .await
          .unwrap()
          .unwrap();
      }
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store.clone(),
        target.clone(),
        RecordingErrorSink::default(),
      );
      // Both scans succeed. Only the transaction replacing run 1 fails to commit.
      lock.active.set(true);
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(lock.hits.get(), 1);
      assert!(target.fired.borrow().is_empty());
      assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      assert_eq!(lock.hits.get(), 1);
      assert_eq!(&*target.fired.borrow(), &[(2, 100, true)]);
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(lock.hits.get(), 2);
      lock.active.set(false);
      assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      assert_eq!(sched.tick(105, 1).await.unwrap().polled, 0);
      assert_eq!(&*target.fired.borrow(), &[(2, 100, true), (1, 100, true)]);
      for (tid, id) in tenant_li.into_iter().zip([1, 2]) {
        let run = store
          .list_run(tid, JobId::new(id).unwrap(), None, 2)
          .await
          .unwrap();
        assert_eq!(run.len(), 1);
        assert_eq!(run[0].status, CronRunStatus::Succeeded);
        assert_eq!(run[0].node_id, NodeId::new(9));
        assert_eq!((run[0].attempt, run[0].claim_gen), (2, 2));
      }
    }
  }));
}

// Arm the failure only after the scheduler has claimed the entire batch.
struct LockCompletion {
  kv: CommitFaultKvStore,
  target: RecordingTarget,
}

impl CronTarget for LockCompletion {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    self.target.execute(job, fire_sec).await?;
    if job.job_id.get() == 1 {
      self.kv.inject_next_commit_err(KvErr::KeyLocked);
    }
    Ok(())
  }
}

#[test]
fn if259_completion_lock_is_not_a_poll_retry_and_later_hard_error_wins() {
  block_on(box_fut(async {
    for concurrency in [1, 2] {
      for fail_sink in [false, true] {
        let kv = CommitFaultKvStore::new(5);
        let tenant = TenantId::new(31).unwrap();
        let store = KvCronStore::with_tenants(kv.clone(), vec![tenant]);
        for id in [1, 2] {
          store
            .upsert_job(CronJobMeta {
              job_id: JobId::new(id).unwrap(),
              tenant_id: tenant,
              username: Box::from(""),
              name: format!("completion-{id}").into(),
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
        }
        let target = RecordingTarget {
          fail_job_id: fail_sink.then_some(2),
          ..RecordingTarget::default()
        };
        let sink = RecordingErrorSink::default();
        sink.fail.set(fail_sink);
        let sched = ShardCronSched::routed(
          NodeId::new(9),
          store.clone(),
          LockCompletion {
            kv: kv.clone(),
            target: target.clone(),
          },
          sink,
        )
        .with_max_concurrency(concurrency);
        let wake = CronWake::new();
        let err = sched
          .run_until(&wake, 2, || 105_000, |_| async { wake.shutdown() })
          .await
          .unwrap_err();
        if fail_sink {
          assert!(matches!(err, CronErr::Store(msg) if msg.contains("error sink failed")));
        } else {
          assert_eq!(err, CronErr::KeyLocked);
        }
        assert!(
          !wake.is_shutdown(),
          "completion errors must not enter backoff"
        );
        assert!(kv.next_commit_err.borrow().is_none());
        assert_eq!(
          &*target.fired.borrow(),
          &[(1, 100, true), (2, 100, !fail_sink)]
        );
        for id in [1, 2] {
          let run = store
            .list_run(tenant, JobId::new(id).unwrap(), None, 2)
            .await
            .unwrap();
          assert_eq!(run.len(), 1);
          assert_eq!(run[0].attempt, 1);
          let status = if id == 1 || fail_sink {
            CronRunStatus::Running
          } else {
            CronRunStatus::Succeeded
          };
          assert_eq!(run[0].status, status);
        }
      }
    }
  }));
}

#[test]
fn commit_stage_key_locked_vs_conflict_and_claim_fenced_mapping() {
  block_on(box_fut(async {
    let kv = CommitFaultKvStore::new(5);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(202).unwrap();
    let job_id = JobId::new(1).unwrap();

    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("commit-err-map"),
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
        username: Box::from(""),
        name: Box::from("takeover-fenced"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
        username: Box::from(""),
        name: Box::from("orphan-lock"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
  }));
}

#[test]
fn if245_legacy_max_epoch_cannot_pin_renewal_or_force_global_probes() {
  block_on(box_fut(async {
    let mut baseline = None;
    for shard_cnt in [1, 64, 4096] {
      let mut kv = CommitFaultKvStore::new(3);
      let mut epoch_li = vec![Epoch::new(9); shard_cnt];
      epoch_li[0] = Epoch::new(3);
      kv.epoch_li = epoch_li.into();
      let tenant_id = TenantId::new(7).unwrap();
      let job_id = JobId::new(9).unwrap();
      let store = KvCronStore::new(kv.clone());
      store
        .upsert_job(CronJobMeta {
          tenant_id,
          username: Box::from(""),
          job_id,
          name: "old".into(),
          expr: "* * * * *".into(),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
            db_name: "test".into(),
            cmd: "SELECT 1".into(),
          },
          enabled: true,
          next_fire_sec: 100,
        })
        .await
        .unwrap();

      // Recreate a row written by a scheduler that stored the high watermark of a sibling.
      let rel = KvRelEngine::new(kv.clone());
      rel.register_static_table(&CRON_JOB_SCHEMA);
      rel.register_table(CRON_JOB_SCHEMA.to_table_meta());
      let mut txn = rel
        .begin(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          sys_table_id::CRON_JOB,
        )
        .await
        .unwrap();
      let key = CronJobRowKey {
        tenant_id: tenant_id.get(),
        job_id: job_id.get(),
      };
      let mut row = CronJobRow::get(&txn, &key).await.unwrap().unwrap();
      assert_eq!(row.owner_epoch, 3);
      row.owner_epoch = 9;
      CronJobRow::put(&mut txn, &row).await.unwrap();
      txn.commit().await.unwrap();
      let sched = ShardCronSched::routed(
        NodeId::new(22),
        store.clone(),
        RecordingTarget::default(),
        RecordingErrorSink::default(),
      );
      assert_eq!(sched.tick(100, 1).await.unwrap().succeeded, 1);
      let req = CronClaimReq {
        tenant_id,
        job_id,
        fire_sec: 120,
        next_fire_sec: 180,
        now_ms: 120_000,
        lease_ms: 5_000,
        owner_node: NodeId::new(22),
        owner_epoch: Epoch::new(3),
      };
      let claim = store.claim_due(req).await.unwrap().unwrap();
      assert_eq!(claim.shard_owner, NodeId::new(1));
      assert_ne!(claim.shard_owner, claim.owner_node);
      kv.inner.set_owner(NodeId::new(2));
      assert_eq!(
        store
          .complete_run(&claim, 121, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::EpochFenced)
      );
      kv.inner.set_epoch(4);
      let next = store
        .claim_due(CronClaimReq {
          now_ms: 126_000,
          owner_epoch: Epoch::new(4),
          ..req
        })
        .await
        .unwrap()
        .unwrap();
      assert!(next.claim_gen > claim.claim_gen);
      store
        .complete_run(&next, 127, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      assert_eq!(kv.full_probe.get(), 0);
      let cnt = kv.fence_cnt.get();
      assert!(cnt > 0);
      assert_eq!(cnt, *baseline.get_or_insert(cnt));
    }
  }));
}
