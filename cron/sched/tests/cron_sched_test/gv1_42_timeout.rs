use std::{
  future::pending,
  time::{Duration, Instant},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronEngineKind, CronJobMeta, CronResult, CronRunStatus, CronStore, CronTarget,
};
use anydb_spi_type::{JobId, NodeId, TenantId};

use super::common::{RecordingErrorSink, block_on, box_fut};

#[test]
fn gv1_42_tick_without_sleep_provider_times_out_via_hio_timer() {
  struct HangNeverWakes;

  impl CronTarget for HangNeverWakes {
    async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      pending::<()>().await;
      Ok(())
    }
  }

  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(94).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(1).unwrap(),
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("hang-no-sleep"),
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

    let err_sink = RecordingErrorSink::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      HangNeverWakes,
      err_sink.clone(),
    )
    .with_lease_ms(40);

    let start = Instant::now();
    let stats = sched.tick(300, 4).await.unwrap();
    assert!(start.elapsed() < Duration::from_millis(500));
    assert_eq!(stats.polled, 1);
    assert_eq!(stats.failed, 1);
    let runs = store
      .list_run(tenant, JobId::new(1).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, CronRunStatus::Failed);
    assert_eq!(err_sink.err_li.borrow().len(), 1);
    assert_eq!(
      err_sink.err_li.borrow()[0].err_code.as_ref(),
      "CRON_EXEC_TIMEOUT"
    );
  }));
}
