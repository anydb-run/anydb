use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_cron_sched::KvCronStore;
use anydb_mock_cron::conformance;
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{CronAction, CronClaimReq, CronJobMeta, CronRunStatus, CronStore};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::SPI_ROW_MAGIC;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};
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

fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(SleepDriver));
  exec.block_on(fut)
}

#[test]
fn kv_cron_store_conformance_and_epoch_fence() {
  block_on(async {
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
  });
}

#[test]
fn kv_cron_store_uses_r03_binary_keys_and_handles_signed_bounds() {
  block_on(async {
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
        assert!(pair.val.starts_with(&SPI_ROW_MAGIC));
      }
    }
  });
}
