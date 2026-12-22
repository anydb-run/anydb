use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_cron_sched::KvCronStore;
use anydb_mock_cron::conformance;
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{CronAction, CronJobMeta, CronRunRecord, CronRunStatus, CronStore};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Epoch, JobId, TenantId};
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
    // verify_cron_store calls advance_schedule with Epoch::new(100).
    kv.set_epoch(100);
    let store = KvCronStore::new(kv.clone());

    conformance::verify_cron_store(&store).await.unwrap();
    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(99))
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

    for (job_id, fire_sec) in [(job_min, i64::MIN), (job_max, i64::MAX)] {
      store
        .upsert_job(CronJobMeta {
          job_id,
          tenant_id: tenant,
          name: Box::from("edge"),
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
      store
        .record_run(CronRunRecord {
          job_id,
          tenant_id: tenant,
          fire_sec,
          finished_sec: fire_sec,
          status: CronRunStatus::Succeeded,
          err_msg: None,
        })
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

    // Run history for job_id == u64::MAX stays bounded and decodable.
    let run_li = store.list_runs(job_max, 5).await.unwrap();
    assert_eq!(run_li.len(), 1);
    assert_eq!(run_li[0].fire_sec, i64::MAX);

    // Verify all persisted keys use the R03 colocated binary prefix over CRON_JOB/CRON_RUN.
    let pair_li = kv.scan(&KeyRange::forward(vec![], vec![], 64), None, None).await.unwrap();
    assert_eq!(pair_li.len(), 6);
    for pair in &pair_li {
      assert_eq!(pair.key[0], b's');
      assert_eq!(&pair.key[1..3], &8_u16.to_be_bytes());
      let table_id = u64::from_be_bytes(pair.key[11..19].try_into().unwrap());
      assert!(
        table_id == sys_table_id::CRON_JOB.get() || table_id == sys_table_id::CRON_RUN.get()
      );
      assert!(!pair.key.starts_with(b"cron/"));
      if !pair.val.is_empty() {
        assert_eq!(pair.val[0], 1_u8);
      }
    }
  });
}
