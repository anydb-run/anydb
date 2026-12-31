//! LG5_04: scheduler wall-clock reads come from the executor clock only.

use std::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunStatus, CronScheduleReq,
  CronService, CronStore, CronTarget,
};
use anydb_spi_type::{JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};
use hio_exec::CoreContext;

/// Frozen executor wall clock at 1000.900s, mid-second.
const FROZEN_US: u64 = 1_000_900_000;

#[derive(Clone)]
struct RecordTarget;

impl CronTarget for RecordTarget {
  async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
    Ok(())
  }
}

struct NoopSink;

impl ErrorSink for NoopSink {
  async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
    Ok(())
  }
}

/// Drives a store future that resolves without blocking.
fn poll_ready<T, F: Future<Output = T>>(mut fut: Pin<&mut F>) -> T {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

fn engine_action() -> CronAction {
  CronAction::EngineCmd {
    engine: CronEngineKind::Pg,
    db_name: Box::from("app"),
    cmd: Box::from("SELECT 1"),
  }
}

fn schedule_req(tenant_id: TenantId, now_sec: i64) -> CronScheduleReq {
  CronScheduleReq {
    tenant_id,
    username: Box::from("alice"),
    name: Some(Box::from("clock_job")),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: engine_action(),
    active: true,
    now_sec,
  }
}

#[test]
fn frozen_wall_clock_advances_job_and_run_seconds_together() {
  let ctx = CoreContext::with_now_ns(0);
  // Pin the executor wall clock mid-second at 1000.900s.
  ctx.set_wall_clock_us(FROZEN_US);
  let _guard = ctx.enter();

  let kv = MemKvStore::new();
  kv.set_epoch(1);
  let store = KvCronStore::new(kv);
  let sched = ShardCronSched::new(1, NodeId::new(1), store.clone(), RecordTarget, NoopSink);
  let tenant = TenantId::new(7).expect("tenant");

  // Context seconds are derived from the same executor wall clock.
  let now_ms = hio_exec::try_wall_clock_ms().expect("executor wall clock");
  assert_eq!(now_ms, 1_000_900);
  let now_sec = i64::try_from(now_ms / 1_000).expect("seconds fit in i64");
  assert_eq!(now_sec, 1_000);

  let job_id = poll_ready(pin!(store.schedule(schedule_req(tenant, now_sec))))
    .expect("schedule under frozen clock");
  let job = poll_ready(pin!(store.get_job(tenant, job_id)))
    .expect("job query")
    .expect("scheduled job");
  assert_eq!(job.next_fire_sec, 1_020);

  // Advance the frozen clock across the minute and second boundary to 1020.000s.
  ctx.advance_time(19_100_000_000);
  let tick_ms = hio_exec::try_wall_clock_ms().expect("executor wall clock");
  assert_eq!(tick_ms, 1_020_000);
  let tick_sec = i64::try_from(tick_ms / 1_000).expect("seconds fit in i64");

  let stats = poll_ready(pin!(sched.tick_at(tick_ms, 4))).expect("tick");
  assert_eq!(stats.polled, 1);
  assert_eq!(stats.succeeded, 1);

  let runs = poll_ready(pin!(store.list_run(tenant, job_id, None, 4))).expect("runs");
  assert_eq!(runs.len(), 1);
  assert_eq!(runs[0].status, CronRunStatus::Succeeded);
  // Run completion and the rescheduled job agree with the frozen context second.
  assert_eq!(runs[0].finished_sec, tick_sec);
  let job = poll_ready(pin!(store.get_job(tenant, job_id)))
    .expect("job query")
    .expect("rescheduled job");
  assert_eq!(job.next_fire_sec, 1_080);
}

#[test]
fn scheduler_refuses_host_clock_without_executor_context() {
  // Without an entered executor context there is no wall clock to share.
  assert!(hio_exec::try_wall_clock_ms().is_err());

  let kv = MemKvStore::new();
  kv.set_epoch(1);
  let store = KvCronStore::new(kv);
  let job = CronJobMeta {
    job_id: JobId::new(9).expect("job id"),
    tenant_id: TenantId::new(7).expect("tenant"),
    username: Box::from("alice"),
    name: Box::from("clock_job"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: engine_action(),
    enabled: true,
    next_fire_sec: 1_020,
  };
  let err = poll_ready(pin!(store.upsert_job(job))).expect_err("no executor wall clock");
  assert!(matches!(err, CronErr::Store(_)), "unexpected error: {err}");
}
