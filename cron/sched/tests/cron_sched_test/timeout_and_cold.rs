use std::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget,
};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal,
  WriteCond, WriteItem, WriteOp,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_store::rel_table_range;
use hlc_clock::HlcTs;

use super::common::{RecordingErrorSink, block_on};

#[test]
fn rv18_03_batch_claim_fenced_does_not_orphan_remaining_tasks() {
  struct ContendFirstTarget {
    store: KvCronStore<MemKvStore>,
    raw_kv: MemKvStore,
    tenant: TenantId,
    fired: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for ContendFirstTarget {
    async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        // Simulate another epoch/node completing job 1 mid-flight so our complete_run hits ClaimFenced.
        let _ = self
          .store
          .complete_run(
            &CronClaim {
              tenant_id: self.tenant,
              job_id: job.job_id,
              fire_sec,
              owner_node: NodeId::new(2),
              owner_epoch: Epoch::new(self.raw_kv.epoch().get()),
              claim_gen: 1,
              attempt: 1,
            },
            200,
            CronRunStatus::Succeeded,
            None,
          )
          .await;
      } else {
        self.fired.borrow_mut().push(job.job_id.get());
      }
      Ok(())
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(2);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(91).unwrap();
    for id in 1..=4_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("batch-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 200,
        })
        .await
        .unwrap();
    }

    let fired = Rc::new(RefCell::new(Vec::new()));
    let target = ContendFirstTarget {
      store: store.clone(),
      raw_kv: kv.clone(),
      tenant,
      fired: Rc::clone(&fired),
    };
    let sched = ShardCronSched::new(
      2,
      NodeId::new(2),
      store.clone(),
      target,
      RecordingErrorSink::default(),
    )
    .with_max_concurrency(2);

    let stats = sched
      .tick(200, 10)
      .await
      .expect("batch continues past single ClaimFenced");
    assert_eq!(stats.polled, 4);
    assert_eq!(stats.succeeded, 3);
    assert_eq!(stats.failed, 0);

    let mut seen = fired.borrow().clone();
    seen.sort_unstable();
    assert_eq!(seen, vec![2, 3, 4]);

    // Zero claimed tasks left stranded in Running.
    for id in 1..=4_u64 {
      let runs = store
        .list_run(tenant, JobId::new(id).unwrap(), None, 5)
        .await
        .unwrap();
      assert_eq!(runs.len(), 1);
      assert_eq!(runs[0].status, CronRunStatus::Succeeded);
    }
  });
}

#[test]
fn rv18_03_hung_task_times_out_within_lease_without_stalling_batch() {
  struct HangOneTarget {
    completed: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for HangOneTarget {
    async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        pending::<()>().await;
        Ok(())
      } else {
        self.completed.borrow_mut().push(job.job_id.get());
        Ok(())
      }
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(92).unwrap();
    for id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("hang-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 300,
        })
        .await
        .unwrap();
    }

    let completed = Rc::new(RefCell::new(Vec::new()));
    let err_sink = RecordingErrorSink::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      HangOneTarget {
        completed: Rc::clone(&completed),
      },
      err_sink.clone(),
    )
    .with_lease_ms(50)
    .with_max_concurrency(2);

    let start = Instant::now();
    let stats = sched
      .tick_with_timeout(300, 8, hio_exec::sleep)
      .await
      .expect("timeout cancels hung task without stalling batch");
    let elapsed = start.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "expected timeout cancellation near lease_ms=50ms, elapsed={elapsed:?}"
    );
    assert_eq!(stats.polled, 2);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.failed, 1);
    assert_eq!(completed.borrow().as_slice(), &[2]);

    let hung_runs = store
      .list_run(tenant, JobId::new(1).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(hung_runs.len(), 1);
    assert_eq!(hung_runs[0].status, CronRunStatus::Failed);
    let ok_runs = store
      .list_run(tenant, JobId::new(2).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(ok_runs.len(), 1);
    assert_eq!(ok_runs[0].status, CronRunStatus::Succeeded);
    assert_eq!(err_sink.err_li.borrow().len(), 1);
    assert_eq!(
      err_sink.err_li.borrow()[0].err_code.as_ref(),
      "CRON_EXEC_TIMEOUT"
    );
  });
}

#[test]
fn r2l10_08_timeout_propagates_error_sink_failure() {
  struct HangTarget;

  impl CronTarget for HangTarget {
    async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      pending::<()>().await;
      Ok(())
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: tenant,
        name: Box::from("hang_err_sink"),
        expr: Box::from("*/1 * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 300,
      })
      .await
      .unwrap();

    let err_sink = RecordingErrorSink {
      fail: Rc::new(Cell::new(true)),
      ..RecordingErrorSink::default()
    };
    let sched =
      ShardCronSched::new(1, NodeId::new(1), store, HangTarget, err_sink).with_lease_ms(30);
    let err = sched
      .tick_with_timeout(300, 8, hio_exec::sleep)
      .await
      .expect_err("timeout error sink failure must propagate instead of being swallowed");
    assert!(
      err.to_string().contains("cron error sink failed"),
      "unexpected err: {err}"
    );
  });
}

#[test]
fn r2l10_08_concurrent_batch_timeout_propagates_error_sink_failure() {
  struct HangFirstTarget {
    completed: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for HangFirstTarget {
    async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        pending::<()>().await;
        Ok(())
      } else {
        self.completed.borrow_mut().push(job.job_id.get());
        Ok(())
      }
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(2).unwrap();
    for id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          name: Box::from(format!("hang_batch_{id}")),
          expr: Box::from("*/1 * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 300,
        })
        .await
        .unwrap();
    }

    let completed = Rc::new(RefCell::new(Vec::new()));
    let err_sink = RecordingErrorSink {
      fail: Rc::new(Cell::new(true)),
      ..RecordingErrorSink::default()
    };
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      HangFirstTarget {
        completed: Rc::clone(&completed),
      },
      err_sink,
    )
    .with_lease_ms(30)
    .with_max_concurrency(2);

    let err = sched
      .tick_with_timeout(300, 8, hio_exec::sleep)
      .await
      .expect_err("concurrent batch timeout error sink failure must propagate");
    assert!(
      err.to_string().contains("cron error sink failed"),
      "unexpected err: {err}"
    );
    assert_eq!(completed.borrow().as_slice(), &[2]);
  });
}

#[test]
fn rv18_03_cold_restart_avoids_rescan_and_key_locked_isolates_tenant() {
  #[derive(Clone)]
  struct TenantLockKvStore {
    inner: MemKvStore,
    locked_prefix: Rc<Vec<u8>>,
    lock_active: Rc<Cell<bool>>,
  }

  impl KvStore for TenantLockKvStore {
    type Txn = <MemKvStore as KvStore>::Txn;

    fn epoch(&self) -> Epoch {
      self.inner.epoch()
    }

    fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
      self.inner.shard_fence(key)
    }

    fn get(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
      self.inner.get(key, read_ts, deadline)
    }

    fn get_versioned(
      &self,
      key: &[u8],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
      self.inner.get_versioned(key, read_ts, deadline)
    }

    fn batch_get(
      &self,
      key_li: &[&[u8]],
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
      self.inner.batch_get(key_li, read_ts, deadline)
    }

    async fn scan(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<KvPair>> {
      if self.lock_active.get() && range.start.starts_with(self.locked_prefix.as_slice()) {
        return Err(KvErr::KeyLocked);
      }
      self.inner.scan(range, read_ts, deadline).await
    }

    fn scan_into(
      &self,
      range: &KeyRange,
      read_ts: Option<HlcTs>,
      out: &mut KvBatch,
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<ScanStatus>> {
      self.inner.scan_into(range, read_ts, out, deadline)
    }

    fn write_batch(
      &self,
      fence_li: &[ShardFence],
      item_li: &[WriteItem],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<HlcTs>> {
      self.inner.write_batch(fence_li, item_li, deadline)
    }

    fn delete_range(
      &self,
      fence_li: &[ShardFence],
      start: &[u8],
      end: &[u8],
      deadline: Option<DeadlineMs>,
    ) -> impl Future<Output = KvResult<u64>> {
      self.inner.delete_range(fence_li, start, end, deadline)
    }

    fn begin(&self, deadline: Option<DeadlineMs>) -> impl Future<Output = KvResult<Self::Txn>> {
      self.inner.begin(deadline)
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(4);

    // Seed 1,000 idle tenants without cron state.
    let mut batch = Vec::with_capacity(1000);
    let mut fence_li = Vec::new();
    for raw_id in 100..=1_099_u64 {
      let (mut key, _) =
        rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
      key.push(b'r');
      key.extend_from_slice(&raw_id.to_be_bytes());
      if fence_li.is_empty() {
        fence_li.push(kv.shard_fence(&key).expect("fence"));
      }
      batch.push(WriteItem {
        key,
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fence_li, &batch, None).await.unwrap();

    // Seed 2 active tenants via a setup store, then simulate cold node restart without upsert_job.
    let setup = KvCronStore::new(kv.clone());
    let t1 = TenantId::new(2_001).unwrap();
    let t2 = TenantId::new(2_002).unwrap();
    for (tid, jid) in [(t1, 1_u64), (t2, 2_u64)] {
      setup
        .upsert_job(CronJobMeta {
          job_id: JobId::new(jid).unwrap(),
          tenant_id: tid,
          name: Box::from(format!("active-{jid}")),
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
      let _ = setup
        .claim_due(CronClaimReq {
          tenant_id: tid,
          job_id: JobId::new(jid).unwrap(),
          fire_sec: 100,
          next_fire_sec: 160,
          now_ms: 100_000,
          lease_ms: 1_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(4),
        })
        .await
        .unwrap()
        .unwrap();
    }

    let (t1_run_prefix, _) =
      rel_table_range(true, &t1.get().to_be_bytes(), sys_table_id::CRON_RUN).unwrap();
    let lock_active = Rc::new(Cell::new(false));
    let wrapped = TenantLockKvStore {
      inner: kv.clone(),
      locked_prefix: Rc::new(t1_run_prefix),
      lock_active: Rc::clone(&lock_active),
    };
    let restarted = KvCronStore::new(wrapped);
    assert_eq!(restarted.full_discovery_cnt(), 0);

    for _ in 0..10 {
      let _ = restarted.poll_due(200, 10).await.unwrap();
      let _ = restarted.poll_expired_run(90_000, 10).await.unwrap();
    }
    assert_eq!(
      restarted.full_discovery_cnt(),
      1,
      "cold restart without local writes must discover colocated tenants only once"
    );

    // Tenant 1 hits KeyLocked during lease recovery; tenant 2's expired lease must still recover.
    lock_active.set(true);
    let recovered = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].tenant_id, t2);
    assert_eq!(recovered[0].job_id, JobId::new(2).unwrap());
  });
}

#[test]
fn rv28_02_cold_upsert_before_discovery_preserves_existing_tenants() {
  block_on(async {
    let kv = MemKvStore::new();
    kv.set_epoch(7);

    // Pre-persist tenant A's due job and an expired Running lease before node restart.
    let setup = KvCronStore::new(kv.clone());
    let tenant_a = TenantId::new(3_001).unwrap();
    let tenant_b = TenantId::new(3_002).unwrap();
    let job_a_due = JobId::new(11).unwrap();
    let job_a_expired = JobId::new(12).unwrap();
    let job_b_due = JobId::new(21).unwrap();

    setup
      .upsert_job(CronJobMeta {
        job_id: job_a_due,
        tenant_id: tenant_a,
        name: Box::from("tenant-a-due"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: 120,
      })
      .await
      .unwrap();
    setup
      .upsert_job(CronJobMeta {
        job_id: job_a_expired,
        tenant_id: tenant_a,
        name: Box::from("tenant-a-expired"),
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
    let _ = setup
      .claim_due(CronClaimReq {
        tenant_id: tenant_a,
        job_id: job_a_expired,
        fire_sec: 100,
        next_fire_sec: 200,
        now_ms: 100_000,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(7),
      })
      .await
      .unwrap()
      .unwrap();

    // Fresh undiscovered handle after restart receives tenant B's upsert_job before any probe.
    let restarted = KvCronStore::new(kv);
    assert_eq!(restarted.full_discovery_cnt(), 0);
    restarted
      .upsert_job(CronJobMeta {
        job_id: job_b_due,
        tenant_id: tenant_b,
        name: Box::from("tenant-b-due"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("ops"),
          cmd: Box::from("SELECT 3"),
        },
        enabled: true,
        next_fire_sec: 130,
      })
      .await
      .unwrap();

    // First next_wake_ms + poll_due execute cold discovery exactly once and return both A and B.
    assert_eq!(restarted.next_wake_ms().await.unwrap(), Some(101_000));
    assert_eq!(restarted.full_discovery_cnt(), 1);
    let due = restarted.poll_due(150, 10).await.unwrap();
    assert_eq!(restarted.full_discovery_cnt(), 1);
    let due_pairs: Vec<(TenantId, JobId)> = due.iter().map(|j| (j.tenant_id, j.job_id)).collect();
    assert_eq!(
      due_pairs,
      vec![(tenant_a, job_a_due), (tenant_b, job_b_due)]
    );

    let expired = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].tenant_id, tenant_a);
    assert_eq!(expired[0].job_id, job_a_expired);
    assert_eq!(restarted.full_discovery_cnt(), 1);

    // 10 consecutive wake + due polls perform zero additional full discoveries.
    for _ in 0..10 {
      assert_eq!(restarted.next_wake_ms().await.unwrap(), Some(101_000));
      let polled = restarted.poll_due(150, 10).await.unwrap();
      let pairs: Vec<(TenantId, JobId)> = polled.iter().map(|j| (j.tenant_id, j.job_id)).collect();
      assert_eq!(pairs, vec![(tenant_a, job_a_due), (tenant_b, job_b_due)]);
    }
    assert_eq!(restarted.full_discovery_cnt(), 1);
  });
}
