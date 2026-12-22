use std::{cell::RefCell, future::Future, rc::Rc, thread, time::Duration};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore, CronTarget, parse_action,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::{JobId, TenantId};
use anydb_worker_host::{ERROR_KEY_PREFIX, KvErrorSink};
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

type FiredLog = Rc<RefCell<Vec<(u64, i64, bool)>>>;

#[derive(Clone, Default)]
struct RecordingTarget {
  fired: FiredLog,
  fail_job_id: Option<u64>,
}

impl CronTarget for RecordingTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let should_fail = self.fail_job_id == Some(job.job_id.get());
    self
      .fired
      .borrow_mut()
      .push((job.job_id.get(), fire_sec, !should_fail));
    if should_fail {
      return Err(CronErr::Target(Box::from("simulated target failure")));
    }
    Ok(())
  }
}

#[test]
fn idle_scan_ordered_fire_failover_fencing_and_error_sink() {
  block_on(async {
  let kv = MemKvStore::new();
  kv.set_epoch(1);
  let store = KvCronStore::new(kv.clone());
  let target = RecordingTarget {
    fail_job_id: Some(2),
    ..RecordingTarget::default()
  };
  let sched = ShardCronSched::new(
    1,
    store.clone(),
    target.clone(),
    KvErrorSink::new(kv.clone()),
  );

  // Idle shard does zero work.
  let idle = sched.tick(1000, 10).await.unwrap();
  assert_eq!(idle.polled, 0);
  assert_eq!(idle.succeeded, 0);

  // Register two jobs across different tenants due at 100 and 200.
  let j1 = CronJobMeta {
    job_id: JobId::new(1).unwrap(),
    tenant_id: TenantId::new(10).unwrap(),
    name: Box::from("cert-scan"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: parse_action("ops", "worker:///ops/cert/scan").unwrap(),
    enabled: true,
    next_fire_sec: 100,
  };
  let j2 = CronJobMeta {
    job_id: JobId::new(2).unwrap(),
    tenant_id: TenantId::new(20).unwrap(),
    name: Box::from("failing-sql"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::DbCmd {
      db_name: Box::from("ops"),
      cmd: Box::from("SELECT 1"),
    },
    enabled: true,
    next_fire_sec: 200,
  };
  store.upsert_job(j1).await.unwrap();
  store.upsert_job(j2).await.unwrap();

  // At t=150 only job 1 fires.
  let s1 = sched.tick(150, 10).await.unwrap();
  assert_eq!(s1.polled, 1);
  assert_eq!(s1.succeeded, 1);
  assert_eq!(s1.failed, 0);
  assert_eq!(target.fired.borrow().len(), 1);
  assert_eq!(target.fired.borrow()[0].0, 1);

  // Simulate failover: store advances to epoch 2. Deposed epoch-1 owner must be fenced.
  kv.set_epoch(2);
  let fenced = sched.tick(250, 10).await;
  assert_eq!(fenced, Err(CronErr::EpochFenced));
  // Target MUST NOT have fired for job 2 under deposed epoch 1.
  assert_eq!(target.fired.borrow().len(), 1);

  // New owner at epoch 2 takes over and executes job 2 (which fails and emits to ErrorSink).
  let new_sched = ShardCronSched::new(
    2,
    store.clone(),
    target.clone(),
    KvErrorSink::new(kv.clone()),
  );
  let s2 = new_sched.tick(250, 10).await.unwrap();
  assert_eq!(s2.polled, 2);
  assert_eq!(s2.succeeded, 1);
  assert_eq!(s2.failed, 1);

  let runs = store.list_runs(JobId::new(2).unwrap(), 5).await.unwrap();
  assert_eq!(runs.len(), 1);
  assert_eq!(runs[0].status, CronRunStatus::Failed);

  let err_li = kv
    .scan(
      &KeyRange::forward(ERROR_KEY_PREFIX.as_bytes(), b"sys/erz", 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert_eq!(err_li.len(), 1);
  assert!(String::from_utf8_lossy(&err_li[0].val).contains("CRON_EXEC_FAILED"));
  });
}
