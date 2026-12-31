use std::{cell::RefCell, rc::Rc};

use anydb_cron_sched::{CronDispatchRouter, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronEngineExecutor, CronEngineKind, CronErr, CronExecOutcome, CronJobMeta,
  CronResult, CronRunStatus, CronScheduleReq, CronService,
};
use anydb_spi_type::{NodeId, TenantId};

use super::common::{RecordingErrorSink, block_on, box_fut};

type CallLog = Rc<RefCell<Vec<(&'static str, u64, i64)>>>;

#[derive(Clone)]
struct TestExecutor {
  name: &'static str,
  job_pid: i32,
  fail_msg: Option<&'static str>,
  log: CallLog,
}

impl CronEngineExecutor for TestExecutor {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    self
      .log
      .borrow_mut()
      .push((self.name, job.job_id.get(), fire_sec));
    if let Some(msg) = self.fail_msg {
      return Err(CronErr::Target(Box::from(msg)));
    }
    Ok(CronExecOutcome {
      job_pid: self.job_pid,
      return_message: Box::from(self.name),
    })
  }
}

#[test]
fn cron_dispatch_router_routes_pg_worker_and_trigger_events_isolated() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(77).unwrap();
    let log: CallLog = Rc::new(RefCell::new(Vec::new()));
    let pg = TestExecutor {
      name: "pg",
      job_pid: 101,
      fail_msg: Some("pg exploded"),
      log: Rc::clone(&log),
    };
    let worker = TestExecutor {
      name: "worker",
      job_pid: 202,
      fail_msg: None,
      log: Rc::clone(&log),
    };
    let trigger = TestExecutor {
      name: "trigger",
      job_pid: 303,
      fail_msg: None,
      log: Rc::clone(&log),
    };
    let pg_job = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("pg-job")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("app"),
          cmd: Box::from("INSERT INTO audit VALUES (1)"),
        },
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let worker_job = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from(""),
        name: Some(Box::from("worker-job")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: Box::from("ops/scan"),
          payload: vec![1, 2, 3],
        },
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let trigger_job = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from(""),
        name: Some(Box::from("trigger-job")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::TriggerEvent {
          topic: Box::from("orders.created"),
          payload: vec![4, 5, 6],
        },
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();

    let router = CronDispatchRouter::new(pg, worker, trigger);
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      router,
      RecordingErrorSink::default(),
    );
    let stats = sched.tick(60, 10).await.unwrap();
    assert_eq!(stats.polled, 3);
    assert_eq!(stats.succeeded, 2);
    assert_eq!(stats.failed, 1);

    let calls = log.borrow().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(
      calls
        .iter()
        .filter(|entry| entry.0 == "pg")
        .map(|&(_, job_id, fire)| (job_id, fire))
        .collect::<Vec<_>>(),
      vec![(pg_job.get(), 60)]
    );
    assert_eq!(
      calls
        .iter()
        .filter(|entry| entry.0 == "worker")
        .map(|&(_, job_id, fire)| (job_id, fire))
        .collect::<Vec<_>>(),
      vec![(worker_job.get(), 60)]
    );
    assert_eq!(
      calls
        .iter()
        .filter(|entry| entry.0 == "trigger")
        .map(|&(_, job_id, fire)| (job_id, fire))
        .collect::<Vec<_>>(),
      vec![(trigger_job.get(), 60)]
    );

    let pg_runs = store.list_runs(tenant, pg_job, None, 5).await.unwrap();
    assert_eq!(pg_runs.len(), 1);
    assert_eq!(pg_runs[0].status, CronRunStatus::Failed);
    assert!(pg_runs[0].return_message.contains("pg exploded"));
    assert_eq!(pg_runs[0].job_pid, 0);

    let worker_runs = store.list_runs(tenant, worker_job, None, 5).await.unwrap();
    assert_eq!(worker_runs.len(), 1);
    assert_eq!(worker_runs[0].status, CronRunStatus::Succeeded);
    assert_eq!(worker_runs[0].job_pid, 202);
    assert_eq!(&*worker_runs[0].return_message, "worker");

    let trigger_runs = store.list_runs(tenant, trigger_job, None, 5).await.unwrap();
    assert_eq!(trigger_runs.len(), 1);
    assert_eq!(trigger_runs[0].status, CronRunStatus::Succeeded);
    assert_eq!(trigger_runs[0].job_pid, 303);
    assert_eq!(&*trigger_runs[0].return_message, "trigger");
  }));
}
