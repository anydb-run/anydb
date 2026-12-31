use std::{
  cell::{Cell, RefCell},
  future::pending,
  ops::RangeInclusive,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronJobRowKey, CronRunRow, CronRunRowKey,
};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunStatus,
  CronStore, CronTarget,
};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{RelKey, RelStaticTable, RelTxn, row_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, Epoch, JobId, NodeId, SchemaId, TenantId};
use anydb_store::{KvRelEngine, rel_table_range};

use super::{
  common::{RecordingErrorSink, RecordingTarget, block_on, box_fut},
  lock_faults::{LockAt, TxnLock, with_txn_lock},
};

#[test]
fn rv18_03_batch_claim_fenced_does_not_orphan_remaining_tasks() {
  struct ContendFirstTarget {
    raw_kv: MemKvStore,
    tenant: TenantId,
    fired: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for ContendFirstTarget {
    async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        // Simulate another node completing job 1 mid-flight so our complete_run hits ClaimFenced.
        let rel = KvRelEngine::new(self.raw_kv.clone());
        rel.register_static_table(&CRON_RUN_SCHEMA);
        rel.register_table(CRON_RUN_SCHEMA.to_table_meta());
        let mut txn = rel
          .begin(
            self.tenant,
            DatabaseId::new(0),
            SchemaId::new(0),
            sys_table_id::CRON_RUN,
          )
          .await
          .unwrap();
        let key = CronRunRowKey {
          tenant_id: self.tenant.get(),
          job_id: job.job_id.get(),
          fire_sec,
        };
        let mut row = CronRunRow::get(&txn, &key).await.unwrap().unwrap();
        row.state = CRON_RUN_SUCCEEDED;
        row.finished_sec = 200;
        row.lease_until_ms = 0;
        CronRunRow::put(&mut txn, &row).await.unwrap();
        txn.commit().await.unwrap();
      } else {
        self.fired.borrow_mut().push(job.job_id.get());
      }
      Ok(())
    }
  }

  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(2);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(91).unwrap();
    for id in 1..=4_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("batch-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
  }));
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

  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(92).unwrap();
    for id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("hang-job-{id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
  }));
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

  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(1).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("hang_err_sink"),
        expr: Box::from("*/1 * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
  }));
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

  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(2).unwrap();
    for id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(id).unwrap(),
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("hang_batch_{id}")),
          expr: Box::from("*/1 * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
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
  }));
}

#[test]
fn rv18_03_cold_restart_avoids_rescan_and_key_locked_isolates_tenant() {
  block_on(box_fut(async {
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
          username: Box::from(""),
          name: Box::from(format!("active-{jid}")),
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
    let lock = Rc::new(TxnLock {
      at: LockAt::Scan,
      prefix_li: vec![t1_run_prefix],
      active: Cell::new(false),
      hits: Cell::new(0),
    });
    let restarted = KvCronStore::new(with_txn_lock(kv, Rc::clone(&lock)));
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
    lock.active.set(true);
    let recovered = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert!(
      lock.hits.get() > 0,
      "tenant 1 transaction scan must hit the injected lock"
    );
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].tenant_id, t2);
    assert_eq!(recovered[0].job_id, JobId::new(2).unwrap());

    lock.active.set(false);
    let unlocked = restarted.poll_expired_run(105_000, 10).await.unwrap();
    assert_eq!(unlocked.len(), 2);
    assert_eq!((unlocked[0].tenant_id, unlocked[1].tenant_id), (t1, t2));
  }));
}

#[test]
fn rv28_02_cold_upsert_before_discovery_preserves_existing_tenants() {
  block_on(box_fut(async {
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
        username: Box::from(""),
        name: Box::from("tenant-a-due"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
        username: Box::from(""),
        name: Box::from("tenant-a-expired"),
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
        username: Box::from(""),
        name: Box::from("tenant-b-due"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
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
  }));
}

async fn locked_run_page(
  count: u64,
  blocked: RangeInclusive<u64>,
  expired: bool,
  lock_job: bool,
) -> (KvCronStore<impl KvStore + Clone>, Rc<TxnLock>) {
  let kv = MemKvStore::new();
  kv.set_epoch(4);
  let tenant_id = TenantId::new(31).unwrap();
  let prefix_li = blocked
    .map(|blocked| {
      let key = CronRunRowKey {
        tenant_id: tenant_id.get(),
        job_id: blocked,
        fire_sec: 100,
      };
      let (table, handle) = if lock_job {
        (
          sys_table_id::CRON_JOB,
          CronJobRowKey {
            tenant_id: tenant_id.get(),
            job_id: blocked,
          }
          .to_handle(),
        )
      } else {
        (sys_table_id::CRON_RUN, key.to_handle())
      };
      let raw = row_key(true, key.shard_key().as_slice(), table, handle.as_slice()).unwrap();
      raw.as_slice().to_vec()
    })
    .collect();
  let lock = Rc::new(TxnLock {
    at: LockAt::Get,
    prefix_li,
    active: Cell::new(false),
    hits: Cell::new(0),
  });
  let store = KvCronStore::with_tenants(
    with_txn_lock(kv, Rc::clone(&lock)),
    vec![tenant_id, TenantId::new(32).unwrap()],
  );
  for id in 1..=count {
    let job_id = JobId::new(id).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id,
        username: Box::from(""),
        name: format!("j-{id}").into(),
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
    if expired {
      store
        .claim_due(CronClaimReq {
          tenant_id,
          job_id,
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
    }
  }
  lock.active.set(true);
  (store, lock)
}

#[test]
fn if259_locked_first_claim_same_tenant_same_second_advances_one_item() {
  block_on(box_fut(async {
    for lock_job in [false, true] {
      let (store, lock) = locked_run_page(2, 1..=1, false, lock_job).await;
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store,
        target.clone(),
        RecordingErrorSink::default(),
      );
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      assert_eq!(lock.hits.get(), 1);
      assert_eq!(&*target.fired.borrow(), &[(2, 100, true)]);
      lock.active.set(false);
      assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      assert_eq!(sched.tick(105, 1).await.unwrap().polled, 0);
      assert_eq!(&*target.fired.borrow(), &[(2, 100, true), (1, 100, true)]);
    }
  }));
}

#[test]
fn if259_later_tenant_does_not_skip_locked_tenants_next_job() {
  block_on(box_fut(async {
    let (store, lock) = locked_run_page(2, 1..=1, false, true).await;
    let mut job = store
      .get_job(TenantId::new(31).unwrap(), JobId::new(2).unwrap())
      .await
      .unwrap()
      .unwrap();
    job.tenant_id = TenantId::new(32).unwrap();
    job.job_id = JobId::new(3).unwrap();
    store.upsert_job(job).await.unwrap();
    // The visible tenant may lose its claim. Its key is past job 2, which
    // was not even inspected when job 1 consumed the tenant's page.
    for id in [3, 2] {
      let due = store.poll_due(105, 1).await.unwrap();
      assert_eq!(due.len(), 1);
      assert_eq!(due[0].job_id.get(), id);
    }
    assert_eq!(lock.hits.get(), 1);
  }));
}

#[test]
fn if259_locked_expired_row_preserves_sibling_takeover() {
  block_on(box_fut(async {
    for (blocked, lock_job) in [(1, false), (1, true), (2, false), (2, true)] {
      let (store, lock) = locked_run_page(2, blocked..=blocked, true, lock_job).await;
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store,
        target.clone(),
        RecordingErrorSink::default(),
      );
      assert_eq!(sched.tick(105, 2).await.unwrap().succeeded, 1);
      assert_eq!(lock.hits.get(), 1);
      assert_eq!(&*target.fired.borrow(), &[(3 - blocked, 100, true)]);
      lock.active.set(false);
      assert_eq!(sched.tick(105, 2).await.unwrap().succeeded, 1);
      assert_eq!(sched.tick(105, 2).await.unwrap().polled, 0);
      assert_eq!(
        &*target.fired.borrow(),
        &[(3 - blocked, 100, true), (blocked, 100, true)]
      );
    }
  }));
}

#[test]
fn if259_locked_expired_page_resumes_and_empty_tenant_cannot_mask_lock() {
  block_on(box_fut(async {
    for lock_job in [true, false] {
      let (store, lock) = locked_run_page(65, 1..=64, true, lock_job).await;
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store,
        target.clone(),
        RecordingErrorSink::default(),
      );
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(lock.hits.get(), 64);
      assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      assert_eq!(lock.hits.get(), 64);
      assert_eq!(&*target.fired.borrow(), &[(65, 100, true)]);
      assert_eq!(sched.tick(105, 1).await.unwrap_err(), CronErr::KeyLocked);
      assert_eq!(lock.hits.get(), 128);
      lock.active.set(false);
      for _ in 1..=64 {
        assert_eq!(sched.tick(105, 1).await.unwrap().succeeded, 1);
      }
      assert_eq!(sched.tick(105, 1).await.unwrap().polled, 0);
      assert!(
        target
          .fired
          .borrow()
          .iter()
          .map(|(id, ..)| *id)
          .eq([65].into_iter().chain(1..=64))
      );
    }
  }));
}
