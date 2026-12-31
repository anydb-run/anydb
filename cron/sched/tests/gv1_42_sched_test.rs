use std::{
  cell::RefCell,
  future::{Future, pending},
  pin::Pin,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  CRON_JOB_SCHEMA, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronEngineCmdPayload, CronJobRow,
  CronJobRowKey, CronRunRow, CronRunRowKey, CronWireAction, CronWorkerFnPayload,
};
use anydb_spi_cron::{
  CronAction, CronEngineKind, CronJobMeta, CronResult, CronRunStatus, CronStore, CronTarget,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, JobId, NodeId, SchemaId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};
use anydb_store::KvRelEngine;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct NoopDriver;

impl IoDriver for NoopDriver {
  type Wake = NoopWake;

  fn local_wake(&self) -> Self::Wake {
    NoopWake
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

#[derive(Clone, Default)]
struct Sink {
  err_li: Rc<RefCell<Vec<ErrorRecord>>>,
}

impl ErrorSink for Sink {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    self.err_li.borrow_mut().push(rec);
    Ok(())
  }
}

#[test]
fn gv1_42_executor_timer_interrupts_hung_task_and_releases_slot() {
  struct HangFirstRunSecond {
    ran: Rc<RefCell<Vec<u64>>>,
  }

  impl CronTarget for HangFirstRunSecond {
    async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      if job.job_id.get() == 1 {
        pending::<()>().await;
        Ok(())
      } else {
        self.ran.borrow_mut().push(job.job_id.get());
        Ok(())
      }
    }
  }

  let exec = Executor::new(Rc::new(NoopDriver));
  exec.block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(101).unwrap();
    for job_id in 1..=2_u64 {
      store
        .upsert_job(CronJobMeta {
          job_id: JobId::new(job_id).unwrap(),
          tenant_id: tenant,
          username: Box::from(""),
          name: Box::from(format!("fallback-job-{job_id}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::EngineCmd {
            engine: CronEngineKind::Pg,
            db_name: Box::from("ops"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: 400,
        })
        .await
        .unwrap();
    }

    let ran = Rc::new(RefCell::new(Vec::new()));
    let sink = Sink::default();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      HangFirstRunSecond {
        ran: Rc::clone(&ran),
      },
      sink.clone(),
    )
    .with_lease_ms(35)
    .with_max_concurrency(1);

    let started = Instant::now();
    let stats = sched.tick(400, 4).await.unwrap();
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(stats.polled, 2);
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(*ran.borrow(), vec![2]);

    let run1 = store
      .list_run(tenant, JobId::new(1).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(run1.len(), 1);
    assert_eq!(run1[0].status, CronRunStatus::Failed);

    let run2 = store
      .list_run(tenant, JobId::new(2).unwrap(), None, 5)
      .await
      .unwrap();
    assert_eq!(run2.len(), 1);
    assert_eq!(run2[0].status, CronRunStatus::Succeeded);

    let errs = sink.err_li.borrow();
    assert_eq!(errs.len(), 1);
    assert_eq!(errs[0].err_code.as_ref(), "CRON_EXEC_TIMEOUT");
  }));
}

#[test]
fn gv1_42_kv_cron_store_wire_compat_with_kv_rel_engine() {
  struct VerifyTarget {
    seen: Rc<RefCell<Vec<(u64, CronAction)>>>,
  }

  impl CronTarget for VerifyTarget {
    async fn execute(&self, job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
      self
        .seen
        .borrow_mut()
        .push((job.job_id.get(), job.action.clone()));
      Ok(())
    }
  }

  let exec = Executor::new(Rc::new(NoopDriver));
  exec.block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(3);
    let tenant = TenantId::new(102).unwrap();

    // Seed two rows directly via `KvRelEngine` + `anydb_rel_sys` schemas.
    let rel = KvRelEngine::new(kv.clone());
    rel.register_static_table(&CRON_JOB_SCHEMA);
    rel.register_table(CRON_JOB_SCHEMA.to_table_meta());
    rel.register_static_table(&CRON_RUN_SCHEMA);
    rel.register_table(CRON_RUN_SCHEMA.to_table_meta());

    let mut txn = rel
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .unwrap();
    CronJobRow::put(
      &mut txn,
      &CronJobRow {
        job_id: 11,
        tenant_id: tenant.get(),
        name: String::from("rel-db-job"),
        expr: String::from("* * * * *"),
        tz_offset_sec: 3600,
        action: CronWireAction::EngineCmd(CronEngineCmdPayload {
          engine_kind: 1,
          db_name: String::from("main"),
          username: String::from(""),
          cmd: String::from("VACUUM"),
        })
        .encode(),
        enabled: true,
        next_fire_sec: 600,
        owner_epoch: 3,
        lease_until_ms: 0,
        created_ms: 10,
        updated_ms: 10,
        engine_kind: 1,
        username: String::from(""),
        db_name: String::from("main"),
        command: String::from("VACUUM"),
      },
    )
    .await
    .unwrap();
    CronJobRow::put(
      &mut txn,
      &CronJobRow {
        job_id: 12,
        tenant_id: tenant.get(),
        name: String::from("rel-worker-job"),
        expr: String::from("*/5 * * * *"),
        tz_offset_sec: 0,
        action: CronWireAction::WorkerFn(CronWorkerFnPayload {
          target: String::from("hooks/cleanup"),
          payload: vec![1, 2, 3],
        })
        .encode(),
        enabled: true,
        next_fire_sec: 600,
        owner_epoch: 3,
        lease_until_ms: 0,
        created_ms: 11,
        updated_ms: 11,
        engine_kind: 2,
        username: String::from(""),
        db_name: String::from(""),
        command: String::from("worker:///hooks/cleanup"),
      },
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Read, look up by secondary index, execute, and complete via `KvCronStore`.
    let store = KvCronStore::new(kv.clone());
    assert_eq!(store.next_wake_ms().await.unwrap(), Some(600_000));
    let by_name = store
      .get_job_by_name(tenant, "", "rel-worker-job")
      .await
      .unwrap()
      .unwrap();
    assert_eq!(by_name.job_id.get(), 12);
    assert_eq!(
      by_name.action,
      CronAction::WorkerFn {
        target: Box::from("hooks/cleanup"),
        payload: vec![1, 2, 3],
      }
    );

    let seen = Rc::new(RefCell::new(Vec::new()));
    let sched = ShardCronSched::new(
      3,
      NodeId::new(7),
      store.clone(),
      VerifyTarget {
        seen: Rc::clone(&seen),
      },
      Sink::default(),
    );
    let stats = sched.tick(600, 10).await.unwrap();
    assert_eq!(stats.polled, 2);
    assert_eq!(stats.succeeded, 2);
    assert_eq!(stats.failed, 0);
    assert_eq!(seen.borrow().len(), 2);

    // Inspect written job & run rows back through `KvRelEngine`.
    let read_txn = rel
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .unwrap();
    let job11 = CronJobRow::get(
      &read_txn,
      &CronJobRowKey {
        tenant_id: tenant.get(),
        job_id: 11,
      },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(job11.next_fire_sec, 660);

    let run11 = CronRunRow::get(
      &read_txn,
      &CronRunRowKey {
        tenant_id: tenant.get(),
        job_id: 11,
        fire_sec: 600,
      },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(run11.state, CRON_RUN_SUCCEEDED);
    assert_eq!(run11.node_id, 7);
    read_txn.rollback().await.unwrap();

    // Upsert & remove by name through `KvCronStore` remain visible to `KvRelEngine`.
    store
      .upsert_job(CronJobMeta {
        job_id: JobId::new(13).unwrap(),
        tenant_id: tenant,
        username: Box::from(""),
        name: Box::from("sched-added"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: Box::from("app"),
          cmd: Box::from("SELECT 42"),
        },
        enabled: true,
        next_fire_sec: 900,
      })
      .await
      .unwrap();
    assert!(
      store
        .remove_job_by_name(tenant, "", "rel-db-job")
        .await
        .unwrap()
    );
    assert!(
      !store
        .remove_job_by_name(tenant, "", "missing")
        .await
        .unwrap()
    );

    let verify_txn = rel
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .unwrap();
    assert!(
      CronJobRow::get(
        &verify_txn,
        &CronJobRowKey {
          tenant_id: tenant.get(),
          job_id: 11,
        },
      )
      .await
      .unwrap()
      .is_none()
    );
    let added = CronJobRow::get(
      &verify_txn,
      &CronJobRowKey {
        tenant_id: tenant.get(),
        job_id: 13,
      },
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(added.name, "sched-added");
    assert_eq!(
      CronWireAction::decode(&added.action).unwrap(),
      CronWireAction::EngineCmd(CronEngineCmdPayload {
        engine_kind: 1,
        db_name: String::from("app"),
        username: String::from(""),
        cmd: String::from("SELECT 42"),
      })
    );
    verify_txn.rollback().await.unwrap();
  }));
}
