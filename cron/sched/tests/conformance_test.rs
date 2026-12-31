use std::{future::Future, pin::Pin, rc::Rc, thread, time::Duration};

use anydb_cron_sched::KvCronStore;
use anydb_mock_cron::{MockCronStore, conformance};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronRunRow, CronRunRowKey,
};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronRunStatus, CronStore,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, Epoch, JobId, NodeId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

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

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

fn block_on<T>(fut: Pin<Box<dyn Future<Output = T> + '_>>) -> T {
  let exec = Executor::new(Rc::new(SleepDriver));
  exec.block_on(fut)
}

#[test]
fn kv_cron_store_conformance_and_epoch_fence() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(100);
    let store = KvCronStore::new(kv.clone());

    conformance::verify_cron_store(&store, Epoch::new(100))
      .await
      .unwrap();
    conformance::verify_cron_store_takeover(&store, Epoch::new(100))
      .await
      .unwrap();
    conformance::verify_cron_store_removed_orphan_release(&store, Epoch::new(100))
      .await
      .unwrap();
    conformance::verify_cron_store_multi_tenant_and_large_list(&store, Epoch::new(100))
      .await
      .unwrap();
    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(99))
      .await
      .unwrap();
    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(101))
      .await
      .unwrap();
  }));
}

#[test]
fn kv_cron_store_uses_r03_binary_keys_and_handles_signed_bounds() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(42).unwrap();
    let job_min = JobId::new(1).unwrap();
    let job_max = JobId::new(u64::MAX).unwrap();

    for (idx, (job_id, fire_sec)) in [(job_min, i64::MIN), (job_max, i64::MAX)]
      .into_iter()
      .enumerate()
    {
      store
        .upsert_job(CronJobMeta {
          job_id,
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("edge-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from("ops/edge"),
            payload: vec![1, 2, 3],
          },
          enabled: true,
          next_fire_sec: fire_sec,
        })
        .await
        .unwrap();
      let claim = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec,
          next_fire_sec: fire_sec,
          now_ms: 1000,
          lease_ms: 30_000,
          owner_node: NodeId::new(7),
          owner_epoch: Epoch::new(1),
        })
        .await
        .unwrap()
        .unwrap();
      store
        .complete_run(&claim, fire_sec, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
    }

    // Due scan at i64::MIN returns only the i64::MIN job; at i64::MAX returns both in order.
    let min_due = store.poll_due(i64::MIN, 10).await.unwrap();
    assert_eq!(min_due.len(), 1);
    assert_eq!(min_due[0].job_id, job_min);

    let all_due = store.poll_due(i64::MAX, 10).await.unwrap();
    assert_eq!(all_due.len(), 2);
    assert_eq!(all_due[0].job_id, job_min);
    assert_eq!(all_due[1].job_id, job_max);

    // Run history for job_id == u64::MAX stays bounded and decodable via single-shard scan.
    let scans_before = kv.scan_call_cnt();
    let run_li = store.list_run(tenant, job_max, None, 5).await.unwrap();
    assert_eq!(run_li.len(), 1);
    assert_eq!(run_li[0].fire_sec, i64::MAX);
    assert_eq!(kv.scan_call_cnt() - scans_before, 1);

    // Verify all persisted keys use the R03 colocated binary prefix over CRON_JOB/CRON_RUN.
    let pair_li = kv
      .scan(&KeyRange::forward(vec![], vec![], 64), None, None)
      .await
      .unwrap();
    assert_eq!(pair_li.len(), 10);
    for pair in &pair_li {
      assert_eq!(pair.key[0], b's');
      assert_eq!(pair.key[1], 8);
      let table_id = u64::from_be_bytes(pair.key[10..18].try_into().unwrap());
      assert!(table_id == sys_table_id::CRON_JOB.get() || table_id == sys_table_id::CRON_RUN.get());
      assert!(!pair.key.starts_with(b"cron/"));
      if pair.key[18] == b'r' {
        assert!(!pair.val.is_empty());
        assert_eq!(pair.val[0] & 0xE0, 0xC0);
      }
    }
  }));
}

async fn read_persisted_run(
  kv: &MemKvStore,
  tenant: TenantId,
  job_id: JobId,
  fire_sec: i64,
) -> Option<CronRunRow> {
  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&CRON_RUN_SCHEMA);
  rel.register_table(CRON_RUN_SCHEMA.to_table_meta());
  let txn = rel
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_RUN,
    )
    .await
    .unwrap();
  let row = CronRunRow::get(
    &txn,
    &CronRunRowKey {
      tenant_id: tenant.get(),
      job_id: job_id.get(),
      fire_sec,
    },
  )
  .await
  .unwrap();
  txn.rollback().await.unwrap();
  row
}

#[test]
fn kv_cron_store_receipt_fencing_and_persistence_comparison() {
  block_on(box_fut(async {
    // Re-run across two fresh independent MemKvStore instances to verify release + clean re-run.
    for _pass in 0..2 {
      let kv = MemKvStore::new();
      kv.set_epoch(10);
      let store = KvCronStore::new(kv.clone());
      let tenant = TenantId::new(77).unwrap();
      let job_id = JobId::new(701).unwrap();
      store
        .upsert_job(CronJobMeta {
          job_id,
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from("receipt-fence"),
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

      // 1. First completion and duplicate completion rejection.
      let claim_first = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 100,
          next_fire_sec: 200,
          now_ms: 100_000,
          lease_ms: 5_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(10),
        })
        .await
        .unwrap()
        .unwrap();
      assert_eq!(claim_first.claim_gen, 1);
      assert_eq!(claim_first.attempt, 1);
      assert_eq!(claim_first.owner_epoch, Epoch::new(10));
      let running_row = read_persisted_run(&kv, tenant, job_id, 100).await.unwrap();
      assert_eq!(running_row.state, CRON_RUN_RUNNING);
      assert_eq!((running_row.claim_gen, running_row.attempt), (1, 1));
      assert_eq!((running_row.node_id, running_row.finished_sec), (1, 0));

      store
        .complete_run(&claim_first, 101, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      let done_row = read_persisted_run(&kv, tenant, job_id, 100).await.unwrap();
      assert_eq!(done_row.state, CRON_RUN_SUCCEEDED);
      assert_eq!((done_row.claim_gen, done_row.attempt), (1, 1));
      assert_eq!((done_row.finished_sec, done_row.lease_until_ms), (101, 0));
      let listed = store.list_run(tenant, job_id, None, 4).await.unwrap();
      assert_eq!(listed.len(), 1);
      assert_eq!(listed[0].status, CronRunStatus::Succeeded);
      assert_eq!(listed[0].claim_gen, 1);

      assert_eq!(
        store
          .complete_run(&claim_first, 102, CronRunStatus::Failed, None)
          .await,
        Err(CronErr::ClaimFenced)
      );
      let after_dup = read_persisted_run(&kv, tenant, job_id, 100).await.unwrap();
      assert_eq!(after_dup, done_row);

      // 2. Lease expiry takeover: old claim fails with ClaimFenced, only new claim succeeds.
      let claim_old = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 200,
          next_fire_sec: 300,
          now_ms: 200_000,
          lease_ms: 5_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(10),
        })
        .await
        .unwrap()
        .unwrap();
      assert!(
        store
          .claim_due(CronClaimReq {
            tenant_id: tenant,
            job_id,
            fire_sec: 200,
            next_fire_sec: 300,
            now_ms: 204_999,
            lease_ms: 5_000,
            owner_node: NodeId::new(2),
            owner_epoch: Epoch::new(10),
          })
          .await
          .unwrap()
          .is_none()
      );
      let claim_new = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 200,
          next_fire_sec: 300,
          now_ms: 205_000,
          lease_ms: 5_000,
          owner_node: NodeId::new(2),
          owner_epoch: Epoch::new(10),
        })
        .await
        .unwrap()
        .unwrap();
      assert_eq!((claim_new.claim_gen, claim_new.attempt), (2, 2));
      assert_eq!(claim_new.owner_node, NodeId::new(2));

      assert_eq!(
        store
          .complete_run(&claim_old, 205, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::ClaimFenced)
      );
      let mid_row = read_persisted_run(&kv, tenant, job_id, 200).await.unwrap();
      assert_eq!(mid_row.state, CRON_RUN_RUNNING);
      assert_eq!(
        (mid_row.claim_gen, mid_row.attempt, mid_row.node_id),
        (2, 2, 2)
      );
      assert_eq!(mid_row.finished_sec, 0);

      store
        .complete_run(&claim_new, 206, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      let takeover_row = read_persisted_run(&kv, tenant, job_id, 200).await.unwrap();
      assert_eq!(takeover_row.state, CRON_RUN_SUCCEEDED);
      assert_eq!(
        (
          takeover_row.claim_gen,
          takeover_row.attempt,
          takeover_row.node_id
        ),
        (2, 2, 2)
      );
      assert_eq!(
        (takeover_row.finished_sec, takeover_row.lease_until_ms),
        (206, 0)
      );

      assert_eq!(
        store
          .complete_run(&claim_new, 207, CronRunStatus::Failed, None)
          .await,
        Err(CronErr::ClaimFenced)
      );
      assert_eq!(
        store
          .complete_run(&claim_old, 207, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::ClaimFenced)
      );
      assert_eq!(
        read_persisted_run(&kv, tenant, job_id, 200).await.unwrap(),
        takeover_row
      );

      // 3. Same-store epoch handoff fences stale epoch claim; new epoch takeover succeeds.
      let claim_e10 = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 300,
          next_fire_sec: 360,
          now_ms: 300_000,
          lease_ms: 5_000,
          owner_node: NodeId::new(1),
          owner_epoch: Epoch::new(10),
        })
        .await
        .unwrap()
        .unwrap();
      kv.set_epoch(11);
      assert_eq!(
        store
          .complete_run(&claim_e10, 301, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::EpochFenced)
      );
      assert_eq!(
        store
          .claim_due(CronClaimReq {
            tenant_id: tenant,
            job_id,
            fire_sec: 300,
            next_fire_sec: 360,
            now_ms: 305_000,
            lease_ms: 5_000,
            owner_node: NodeId::new(2),
            owner_epoch: Epoch::new(10),
          })
          .await,
        Err(CronErr::EpochFenced)
      );
      let claim_e11 = store
        .claim_due(CronClaimReq {
          tenant_id: tenant,
          job_id,
          fire_sec: 300,
          next_fire_sec: 360,
          now_ms: 305_000,
          lease_ms: 5_000,
          owner_node: NodeId::new(2),
          owner_epoch: Epoch::new(11),
        })
        .await
        .unwrap()
        .unwrap();
      assert_eq!((claim_e11.claim_gen, claim_e11.attempt), (2, 2));
      assert_eq!(claim_e11.owner_epoch, Epoch::new(11));
      assert_eq!(
        store
          .complete_run(&claim_e10, 306, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::EpochFenced)
      );
      store
        .complete_run(&claim_e11, 307, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      assert_eq!(
        store
          .complete_run(&claim_e11, 308, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::ClaimFenced)
      );
      let handoff_row = read_persisted_run(&kv, tenant, job_id, 300).await.unwrap();
      assert_eq!(handoff_row.state, CRON_RUN_SUCCEEDED);
      assert_eq!(
        (
          handoff_row.claim_gen,
          handoff_row.attempt,
          handoff_row.node_id
        ),
        (2, 2, 2)
      );
      assert_eq!(handoff_row.finished_sec, 307);

      drop(store);
      drop(kv);
    }
  }));
}

#[test]
fn mock_cron_store_rejects_same_numbered_claims_across_independent_stores() {
  block_on(box_fut(async {
    let store_a = MockCronStore::new();
    let store_b = MockCronStore::new();
    let epoch = Epoch::new(5);
    store_a.set_epoch(epoch);
    store_b.set_epoch(epoch);

    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(1).unwrap();
    let job = CronJobMeta {
      job_id,
      tenant_id: tenant,
      username: Box::from(""),
      name: Box::from("same-numbers"),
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
    store_a.upsert_job(job.clone()).await.unwrap();
    store_b.upsert_job(job).await.unwrap();

    let req = CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(1),
      owner_epoch: epoch,
    };
    let claim_a = store_a.claim_due(req).await.unwrap().unwrap();
    let claim_b = store_b.claim_due(req).await.unwrap().unwrap();
    assert_eq!(*claim_a, *claim_b);

    // Same-numbered receipts from store_a must not complete store_b's run.
    assert_eq!(
      store_b
        .complete_run(&claim_a, 101, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    assert_eq!(
      store_a
        .complete_run(&claim_b, 101, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );

    // A cloned handle shares the same store identity and completes normally.
    let store_a_clone = store_a.clone();
    store_a_clone
      .complete_run(&claim_a, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
    assert_eq!(
      store_a
        .complete_run(&claim_a, 102, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    store_b
      .complete_run(&claim_b, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
  }));
}

#[test]
fn kv_cron_store_rejects_same_numbered_claims_across_independent_stores() {
  block_on(box_fut(async {
    let kv_a = MemKvStore::new();
    let kv_b = MemKvStore::new();
    let epoch = Epoch::new(5);
    kv_a.set_epoch(epoch.get());
    kv_b.set_epoch(epoch.get());

    let store_a = KvCronStore::new(kv_a.clone());
    let store_b = KvCronStore::new(kv_b.clone());

    let tenant = TenantId::new(88).unwrap();
    let job_id = JobId::new(1).unwrap();
    let job = CronJobMeta {
      job_id,
      tenant_id: tenant,
      username: Box::from(""),
      name: Box::from("same-numbers"),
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
    store_a.upsert_job(job.clone()).await.unwrap();
    store_b.upsert_job(job).await.unwrap();

    let req = CronClaimReq {
      tenant_id: tenant,
      job_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: NodeId::new(1),
      owner_epoch: epoch,
    };
    let claim_a = store_a.claim_due(req).await.unwrap().unwrap();
    let claim_b = store_b.claim_due(req).await.unwrap().unwrap();
    assert_eq!(*claim_a, *claim_b);
    assert_ne!(claim_a, claim_b);

    // Same-numbered receipts from store_a must not complete store_b's run.
    assert_eq!(
      store_b
        .complete_run(&claim_a, 101, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    assert_eq!(
      store_a
        .complete_run(&claim_b, 101, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    for kv in [&kv_a, &kv_b] {
      let row = read_persisted_run(kv, tenant, job_id, 100).await.unwrap();
      assert_eq!(row.state, CRON_RUN_RUNNING);
      assert_eq!(row.finished_sec, 0);
    }

    // A cloned handle shares the same store identity and completes normally.
    let store_a_clone = store_a.clone();
    store_a_clone
      .complete_run(&claim_a, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
    assert_eq!(
      store_a
        .complete_run(&claim_a, 102, CronRunStatus::Succeeded, None)
        .await,
      Err(CronErr::ClaimFenced)
    );
    store_b
      .complete_run(&claim_b, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();

    for kv in [&kv_a, &kv_b] {
      let row = read_persisted_run(kv, tenant, job_id, 100).await.unwrap();
      assert_eq!(row.state, CRON_RUN_SUCCEEDED);
      assert_eq!(row.finished_sec, 101);
      assert_eq!(row.claim_gen, 1);
    }
  }));
}
