use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronAlterReq, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronPruneReq,
  CronResult, CronRunStatus, CronScheduleReq, CronService, CronStore, CronTarget,
};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{Epoch, JobId, NodeId, TenantId};

use super::{
  commit_faults::CommitFaultKvStore,
  common::{RecordingErrorSink, block_on, box_fut},
};

#[derive(Clone, Copy, Default)]
struct NoopTarget;

impl CronTarget for NoopTarget {
  async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
    Ok(())
  }
}

fn engine_action(_username: &str, cmd: &str) -> CronAction {
  CronAction::EngineCmd {
    engine: CronEngineKind::Pg,
    db_name: Box::from("app"),
    cmd: Box::from(cmd),
  }
}

#[test]
fn cron_service_schedule_overwrite_alter_unschedule_and_prune() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(42).unwrap();

    let job_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("nightly")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 1"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();

    let overwrite_action = engine_action("alice", "SELECT 2");
    let overwrite_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("nightly")),
        expr: Box::from("*/5 * * * *"),
        tz_offset_sec: 0,
        action: overwrite_action.clone(),
        active: true,
        now_sec: 100,
      })
      .await
      .unwrap();
    assert_eq!(overwrite_id, job_id);
    let jobs = store.list_jobs(tenant).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].action, overwrite_action);
    assert_eq!(&*jobs[0].expr, "*/5 * * * *");
    assert_eq!(jobs[0].username.as_ref(), "alice");

    store
      .alter_job(CronAlterReq {
        tenant_id: tenant,
        job_id,
        expr: Some(Box::from("0 0 * * *")),
        db_name: None,
        username: Some(Box::from("carol")),
        command: None,
        active: Some(false),
        now_sec: 200,
      })
      .await
      .unwrap();
    let altered = store.get_job(tenant, job_id).await.unwrap().unwrap();
    assert!(!altered.enabled);
    assert_eq!(&*altered.expr, "0 0 * * *");
    assert_eq!(altered.username.as_ref(), "carol");
    assert!(
      matches!(
        &altered.action,
        CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name,
          cmd,
        } if &**db_name == "app" && &**cmd == "SELECT 2"
      ),
      "unexpected action: {:?}",
      altered.action
    );

    store
      .alter_job(CronAlterReq {
        tenant_id: tenant,
        job_id,
        expr: None,
        db_name: None,
        username: Some(Box::from("dave")),
        command: Some(Box::from("SELECT 3")),
        active: Some(true),
        now_sec: 300,
      })
      .await
      .unwrap();
    let reactivated = store.get_job(tenant, job_id).await.unwrap().unwrap();
    assert!(reactivated.enabled);
    assert_eq!(reactivated.username.as_ref(), "dave");
    assert!(
      matches!(
        &reactivated.action,
        CronAction::EngineCmd { cmd, .. } if &**cmd == "SELECT 3"
      ),
      "unexpected action: {:?}",
      reactivated.action
    );

    let missing = JobId::new(9_999).unwrap();
    assert!(matches!(
      store
        .alter_job(CronAlterReq {
          tenant_id: tenant,
          job_id: missing,
          expr: None,
          db_name: None,
          username: None,
          command: None,
          active: Some(true),
          now_sec: 300,
        })
        .await,
      Err(CronErr::JobNotFound)
    ));

    assert!(
      store
        .unschedule_by_name(tenant, "dave", "nightly")
        .await
        .unwrap()
    );
    assert!(
      !store
        .unschedule_by_name(tenant, "dave", "nightly")
        .await
        .unwrap()
    );
    let by_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("by-id")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 4"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    assert!(store.unschedule_by_id(tenant, by_id).await.unwrap());
    assert!(!store.unschedule_by_id(tenant, by_id).await.unwrap());

    let run_job = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("run-job")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 5"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      NoopTarget,
      RecordingErrorSink::default(),
    );
    assert_eq!(sched.tick(60, 10).await.unwrap().succeeded, 1);
    assert_eq!(sched.tick(120, 10).await.unwrap().succeeded, 1);
    let runs = store.list_runs(tenant, run_job, None, 10).await.unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].fire_sec, 120);
    assert_eq!(runs[1].fire_sec, 60);

    let pruned_one = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: Some(run_job),
        before_fire_sec: Some(120),
      })
      .await
      .unwrap();
    assert_eq!(pruned_one, 1);
    let remaining = store.list_runs(tenant, run_job, None, 10).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].fire_sec, 120);

    let pruned_rest = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: None,
        before_fire_sec: None,
      })
      .await
      .unwrap();
    assert_eq!(pruned_rest, 1);
    assert!(
      store
        .list_runs(tenant, run_job, None, 10)
        .await
        .unwrap()
        .is_empty()
    );
  }));
}

#[test]
fn cron_service_reschedule_preserves_enabled_and_isolates_cross_role_names() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(43).unwrap();
    let disabled_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("keep-disabled")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 1"),
        active: false,
        now_sec: 0,
      })
      .await
      .unwrap();
    // Same-owner rescheduling updates the command in place and keeps active state.
    let same_owner_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("keep-disabled")),
        expr: Box::from("0 2 * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 11"),
        active: true,
        now_sec: 50,
      })
      .await
      .unwrap();
    assert_eq!(same_owner_id, disabled_id);
    let alice_job = store.get_job(tenant, disabled_id).await.unwrap().unwrap();
    assert!(!alice_job.enabled);
    assert_eq!(alice_job.username.as_ref(), "alice");
    assert_eq!(&*alice_job.expr, "0 2 * * *");
    assert_eq!(alice_job.action, engine_action("alice", "SELECT 11"));

    // A different role scheduling the same name creates an independent job.
    let rescheduled_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("bob"),
        name: Some(Box::from("keep-disabled")),
        expr: Box::from("*/5 * * * *"),
        tz_offset_sec: 0,
        action: engine_action("bob", "SELECT 2"),
        active: true,
        now_sec: 100,
      })
      .await
      .unwrap();
    assert_ne!(rescheduled_id, disabled_id);
    let alice_job = store.get_job(tenant, disabled_id).await.unwrap().unwrap();
    assert!(!alice_job.enabled);
    assert_eq!(alice_job.username.as_ref(), "alice");
    assert_eq!(&*alice_job.expr, "0 2 * * *");
    assert_eq!(alice_job.action, engine_action("alice", "SELECT 11"));
    let bob_job = store
      .get_job(tenant, rescheduled_id)
      .await
      .unwrap()
      .unwrap();
    assert!(bob_job.enabled);
    assert_eq!(bob_job.username.as_ref(), "bob");
    assert_eq!(&*bob_job.expr, "*/5 * * * *");
    assert_eq!(bob_job.action, engine_action("bob", "SELECT 2"));
    assert_eq!(store.list_jobs(tenant).await.unwrap().len(), 2);
  }));
}

#[test]
fn one_shot_cron_job_auto_disables_after_completion() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(43).unwrap();
    let fire_sec = 1_000_i64;
    let job_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("once")),
        expr: Box::from(format!("at {fire_sec}")),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT clock_timestamp()"),
        active: true,
        now_sec: 900,
      })
      .await
      .unwrap();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      NoopTarget,
      RecordingErrorSink::default(),
    );
    let stats = sched.tick(fire_sec, 10).await.unwrap();
    assert_eq!(stats.polled, 1);
    assert_eq!(stats.succeeded, 1);
    let job = store.get_job(tenant, job_id).await.unwrap().unwrap();
    assert!(!job.enabled);
    assert_eq!(job.next_fire_sec, 0);
    let next = sched.tick(fire_sec + 100, 10).await.unwrap();
    assert_eq!(next.polled, 0);
  }));
}

#[test]
fn schedule_rejects_invalid_worker_target_paths() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(44).unwrap();
    for target in [
      "",
      "/abs/path",
      "ops/",
      "ops//scan",
      "../escape",
      "ops/./scan",
      "ops\\scan",
      "ops/scan space",
    ] {
      let res = store
        .schedule(CronScheduleReq {
          tenant_id: tenant,
          username: Box::from(""),
          name: Some(Box::from("worker-bad")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from(target),
            payload: Vec::new(),
          },
          active: true,
          now_sec: 0,
        })
        .await;
      assert!(
        matches!(res, Err(CronErr::InvalidExpr(_))),
        "target {target:?} must be rejected: {res:?}"
      );
    }
    assert!(store.list_jobs(tenant).await.unwrap().is_empty());

    let ok_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from(""),
        name: Some(Box::from("worker-ok")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: Box::from("ops/scan"),
          payload: Vec::new(),
        },
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let jobs = store.list_jobs(tenant).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job_id, ok_id);
  }));
}

#[test]
fn prune_runs_skips_unexpired_orphaned_runs() {
  block_on(box_fut(async {
    let kv = MemKvStore::new();
    kv.set_epoch(1);
    let store = KvCronStore::new(kv);
    let tenant = TenantId::new(45).unwrap();
    let epoch = Epoch::new(1);

    let live_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("live-orphan")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 1"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let live_job = store.get_job(tenant, live_id).await.unwrap().unwrap();
    let live_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: live_id,
        fire_sec: live_job.next_fire_sec,
        next_fire_sec: live_job.next_fire_sec + 60,
        now_ms: u64::MAX,
        lease_ms: 1_000,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap();
    assert!(live_claim.is_some());
    assert!(store.unschedule_by_id(tenant, live_id).await.unwrap());

    let expired_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("expired-orphan")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 2"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let expired_job = store.get_job(tenant, expired_id).await.unwrap().unwrap();
    let expired_claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: expired_id,
        fire_sec: expired_job.next_fire_sec,
        next_fire_sec: expired_job.next_fire_sec + 60,
        now_ms: 0,
        lease_ms: 1,
        owner_node: NodeId::new(1),
        owner_epoch: epoch,
      })
      .await
      .unwrap();
    assert!(expired_claim.is_some());
    assert!(store.unschedule_by_id(tenant, expired_id).await.unwrap());

    let pruned = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: Some(expired_id),
        before_fire_sec: None,
      })
      .await
      .unwrap();
    assert_eq!(pruned, 1);
    assert!(
      store
        .list_runs(tenant, expired_id, None, 10)
        .await
        .unwrap()
        .is_empty()
    );

    let live_runs = store.list_runs(tenant, live_id, None, 10).await.unwrap();
    assert_eq!(live_runs.len(), 1);
    assert_eq!(live_runs[0].status, CronRunStatus::Running);
    let kept = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: Some(live_id),
        before_fire_sec: None,
      })
      .await
      .unwrap();
    assert_eq!(kept, 0);
  }));
}

#[test]
fn prune_runs_propagates_rollback_error_on_empty_and_unmutated_pages() {
  block_on(box_fut(async {
    let kv = CommitFaultKvStore::new(1);
    let store = KvCronStore::new(kv.clone());
    let tenant = TenantId::new(46).unwrap();

    kv.inject_next_rollback_err(KvErr::KeyLocked);
    let empty_err = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: None,
        before_fire_sec: None,
      })
      .await
      .unwrap_err();
    assert_eq!(empty_err, CronErr::KeyLocked);

    let job_id = store
      .schedule(CronScheduleReq {
        tenant_id: tenant,
        username: Box::from("alice"),
        name: Some(Box::from("rollback-prune")),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: engine_action("alice", "SELECT 1"),
        active: true,
        now_sec: 0,
      })
      .await
      .unwrap();
    let sched = ShardCronSched::new(
      1,
      NodeId::new(1),
      store.clone(),
      NoopTarget,
      RecordingErrorSink::default(),
    );
    assert_eq!(sched.tick(60, 4).await.unwrap().succeeded, 1);

    kv.inject_next_rollback_err(KvErr::StaleEpoch {
      expected: Epoch::new(2),
      actual: Epoch::new(1),
    });
    let unmutated_err = store
      .prune_runs(CronPruneReq {
        tenant_id: tenant,
        job_id: Some(job_id),
        before_fire_sec: Some(60),
      })
      .await
      .unwrap_err();
    assert_eq!(unmutated_err, CronErr::EpochFenced);
    assert_eq!(
      store
        .list_runs(tenant, job_id, None, 10)
        .await
        .unwrap()
        .len(),
      1
    );
  }));
}
