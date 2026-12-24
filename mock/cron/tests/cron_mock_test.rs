use std::{future::Future, rc::Rc, thread, time::Duration};

use anydb_mock_cron::{MockCronClock, MockCronStore, MockCronTarget, conformance};
use anydb_spi_cron::{CronAction, CronClaimReq, CronErr, CronJobMeta, CronStore, CronTarget};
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

fn make_job(tenant: u64, job_id: u64, enabled: bool, next_fire_sec: i64) -> CronJobMeta {
  CronJobMeta {
    job_id: JobId::new(job_id).unwrap(),
    tenant_id: TenantId::new(tenant).unwrap(),
    name: Box::from("job"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::WorkerFn {
      target: Box::from("ops/ping"),
      payload: Vec::new(),
    },
    enabled,
    next_fire_sec,
  }
}

#[test]
fn mock_cron_clock_controls_time() {
  let clock = MockCronClock::new(100);
  let peer = clock.clone();
  assert_eq!(clock.now_sec(), 100);
  assert_eq!(clock.advance_sec(25), 125);
  assert_eq!(peer.now_sec(), 125);
  peer.set_sec(900);
  assert_eq!(clock.now_sec(), 900);
  assert_eq!(clock.advance_sec(i64::MAX), i64::MAX);
}

#[test]
fn cron_store_conformance_passes() {
  block_on(async {
    let store = MockCronStore::new();
    conformance::verify_cron_store(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_takeover(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_removed_orphan_release(&store, Epoch::new(0))
      .await
      .unwrap();
    conformance::verify_cron_store_multi_tenant_and_large_list(&store, Epoch::new(0))
      .await
      .unwrap();
  });
}

#[test]
fn cron_store_epoch_fence_and_fault_injection() {
  block_on(async {
    let store = MockCronStore::new();
    store.set_epoch(Epoch::new(5));
    assert_eq!(store.epoch(), Epoch::new(5));

    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(4))
      .await
      .unwrap();
    conformance::verify_cron_store_epoch_fence(&store, Epoch::new(6))
      .await
      .unwrap();

    // Exact matching epoch succeeds.
    let job = make_job(1, 10, true, 50);
    store.upsert_job(job).await.unwrap();
    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: TenantId::new(1).unwrap(),
        job_id: JobId::new(10).unwrap(),
        fire_sec: 50,
        next_fire_sec: 90,
        now_ms: 50_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await
      .unwrap();
    assert!(claim.is_some());

    // Missing job returns JobNotFound.
    let missing = store
      .claim_due(CronClaimReq {
        tenant_id: TenantId::new(1).unwrap(),
        job_id: JobId::new(999).unwrap(),
        fire_sec: 10,
        next_fire_sec: 20,
        now_ms: 10_000,
        lease_ms: 30_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(5),
      })
      .await;
    assert_eq!(missing, Err(CronErr::JobNotFound));

    // Fault injection fails exactly n calls then recovers.
    store.fail_next_store(2, "disk full");
    assert_eq!(
      store.poll_due(100, 10).await,
      Err(CronErr::Store(Box::from("disk full")))
    );
    assert_eq!(
      store.get_job(TenantId::new(1).unwrap(), JobId::new(10).unwrap()).await,
      Err(CronErr::Store(Box::from("disk full")))
    );
    let due = store.poll_due(100, 10).await.unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].next_fire_sec, 90);

    store.fail_next_key_locked(1);
    let locked = store.poll_due(100, 10).await.unwrap_err();
    assert_eq!(locked, CronErr::KeyLocked);
    assert!(locked.is_retryable());
  });
}

#[test]
fn cron_store_upsert_reindexes_and_disables_job() {
  block_on(async {
    let store = MockCronStore::new();
    let tenant = TenantId::new(7).unwrap();
    let job_id = JobId::new(70).unwrap();

    store.upsert_job(make_job(7, 70, true, 100)).await.unwrap();
    assert_eq!(store.poll_due(100, 10).await.unwrap().len(), 1);

    // Move fire time forward; old index slot at 100 must be gone.
    store.upsert_job(make_job(7, 70, true, 250)).await.unwrap();
    assert!(store.poll_due(100, 10).await.unwrap().is_empty());
    assert_eq!(store.poll_due(250, 10).await.unwrap().len(), 1);

    // Disabling removes from due index while keeping metadata readable.
    store.upsert_job(make_job(7, 70, false, 250)).await.unwrap();
    assert!(store.poll_due(500, 10).await.unwrap().is_empty());
    assert!(store.get_job(tenant, job_id).await.unwrap().is_some());
  });
}

#[test]
fn cron_target_conformance_and_fault_injection() {
  block_on(async {
    let target = MockCronTarget::new();
    conformance::verify_cron_target(&target).await.unwrap();
    assert_eq!(target.call_li().len(), 1);
    target.clear_call_li();
    assert!(target.call_li().is_empty());

    let job = make_job(2, 20, true, 10);
    target.fail_next_target(1, "worker busy");
    assert_eq!(
      target.execute(&job, 10).await,
      Err(CronErr::Target(Box::from("worker busy")))
    );
    target.execute(&job, 20).await.unwrap();
    assert_eq!(
      target.call_li(),
      vec![
        (TenantId::new(2).unwrap(), JobId::new(20).unwrap(), 10),
        (TenantId::new(2).unwrap(), JobId::new(20).unwrap(), 20),
      ]
    );
  });
}
