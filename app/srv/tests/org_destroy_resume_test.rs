//! Startup recovery of durable tenant-retire tasks with retry and PG wiring.

mod support;

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_net::Shutdown;
use anydb_pg_engine::EngineCtx;
use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec};
use anydb_spi_tenant::TenantDestroySpi;
use anydb_spi_type::{DatabaseId, EngineMask, RowCodec, RowScratch, SchemaId, TenantId};
use anydb_srv::{
  config,
  server::{
    self,
    pg::{
      GC_RECOVERY_IDLE_MIN, OrgDestroyResumeGuard, next_gc_idle_delay, resume_org_destroy_loop,
      spawn_org_destroy_resume_task,
    },
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::{sleep, timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn has_pending_retire(plane: &TenantPlane<ScopedMemKvStore>, target: TenantId) -> bool {
  let Ok(txn) = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await
  else {
    return false;
  };
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let range = RowRange::all_in_shard(shard, 64);
  let Ok(mut scan) = txn.scan(TenantRetireTaskRow::TABLE, &range).await else {
    return false;
  };
  let mut batch = RowBatch::new();
  let mut found = false;
  while let Ok(n) = scan.next_batch(&mut batch, 64).await {
    if n == 0 {
      break;
    }
    for raw in batch.iter() {
      let mut scratch = RowScratch::new();
      let Ok(decoded) = SpiRowCodec.decode_row(&[], raw.val, &[], &mut scratch) else {
        continue;
      };
      if let Ok(row) = TenantRetireTaskRow::decode(&decoded)
        && row.tenant_id == target.get()
      {
        found = true;
        break;
      }
    }
  }
  let _ = txn.rollback().await;
  found
}

#[test]
fn gc_idle_backoff_grows_from_five_to_sixty_seconds() {
  let mut delay = GC_RECOVERY_IDLE_MIN;
  let mut seen = Vec::new();
  for _ in 0..8 {
    seen.push(delay);
    delay = next_gc_idle_delay(delay);
  }
  assert_eq!(
    seen,
    vec![
      Duration::from_secs(5),
      Duration::from_secs(10),
      Duration::from_secs(20),
      Duration::from_secs(40),
      Duration::from_secs(60),
      Duration::from_secs(60),
      Duration::from_secs(60),
      Duration::from_secs(60),
    ]
  );
}

#[test]
fn resume_loop_drains_pending_tenant_retire_tasks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    let _root = plane.bootstrap_root(EngineMask::ALL).await?;
    let parent = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await?;
    let parent_tid = TenantId::new(parent.tenant_id).ok_or("bad parent id")?;
    let child = plane
      .create_tenant(TenantId::ROOT, parent_tid, "child", None)
      .await?;
    let child_tid = TenantId::new(child.tenant_id).ok_or("bad child id")?;

    let immediate = plane
      .delete_tenant(TenantId::ROOT, parent_tid, true)
      .await?;
    assert!(!immediate);
    assert!(has_pending_retire(&plane, parent_tid).await);

    let stop = Shutdown::new();
    let loop_plane = TenantPlane::new(kv)?;
    timeout(
      Duration::from_secs(2),
      resume_org_destroy_loop(
        loop_plane,
        None::<Rc<EngineCtx<ScopedMemKvStore>>>,
        &stop,
        Duration::from_millis(5),
        Duration::from_millis(20),
      ),
    )
    .await
    .map_err(|_| "resume loop timed out")?;

    assert!(!has_pending_retire(&plane, parent_tid).await);
    assert!(plane.load_tenant(child_tid).await?.is_none());
    assert!(plane.load_tenant(parent_tid).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn normal_suspend_and_resume_do_not_trigger_destroy_recovery() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    let _root = plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "suspendable", None)
      .await?;
    let tid = TenantId::new(tenant.tenant_id).ok_or("bad tenant id")?;

    let _ = plane.set_suspended(TenantId::ROOT, tid, true).await?;
    let _ = plane.set_suspended(TenantId::ROOT, tid, false).await?;

    let stop = Shutdown::new();
    let loop_plane = TenantPlane::new(kv)?;
    resume_org_destroy_loop(
      loop_plane,
      None::<Rc<EngineCtx<ScopedMemKvStore>>>,
      &stop,
      Duration::from_millis(5),
      Duration::from_millis(20),
    )
    .await;

    assert!(!has_pending_retire(&plane, tid).await);
    assert!(plane.load_tenant(tid).await?.is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gc_lease_follower_does_not_scan_org_destroy_tasks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--valkey-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let _root = engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    let deferred = engine
      .tenant_plane()
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "deferred", None)
      .await?;
    let tid = TenantId::new(deferred.tenant_id).ok_or("bad tenant id")?;
    let _ = engine
      .tenant_plane()
      .prepare_tenant_destroy(tid, None)
      .await?;

    let keyspace_id = engine.probe().keyspace.id().get();
    let owner = LeaseOwnerId::new([7; 16]);
    let lease = engine
      .probe()
      .kv
      .acquire_gc_lease(keyspace_id, owner, 1, 120_000, TimeoutBudget::empty())
      .await?
      .ok_or("pre-acquired GC lease")?;
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    sleep(Duration::from_millis(250)).await;
    assert!(
      has_pending_retire(engine.tenant_plane(), tid).await,
      "non-lease-holder must not scan or recover tenant retire tasks"
    );
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    engine
      .probe()
      .kv
      .release_gc_lease(
        keyspace_id,
        owner,
        lease.lease_epoch,
        TimeoutBudget::empty(),
      )
      .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_startup_resumes_pending_destroy_task_and_drops_databases() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--valkey-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let _ = engine
      .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed(
        "org_victim",
        "victim_db",
        "victim",
        TimeoutCeiling::default(),
      )
      .await?;
    let victim_tid = TenantId::new(victim.tenant_id).ok_or("bad victim id")?;
    let victim_org = OrgId::new(victim.tenant_id);
    let _ = engine
      .tenant_plane()
      .prepare_tenant_destroy(victim_tid, None)
      .await?;
    let budget = TimeoutBudget::empty();
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim_org, victim_db.db_id, budget)
        .await?
        .is_some()
    );
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while has_pending_retire(engine.tenant_plane(), victim_tid).await {
      assert!(
        Instant::now() < deadline,
        "PG startup did not resume the pending tenant retire task"
      );
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    assert!(
      engine
        .tenant_plane()
        .load_tenant(victim_tid)
        .await?
        .is_none()
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim_org, victim_db.db_id, budget)
        .await?
        .is_none(),
      "PG startup recovery must drop the victim databases"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_startup_resumes_five_db_tenant_with_task_id_one() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--valkey-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let _ = engine
      .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
      .await?;
    let (victim, db0, victim_role) = engine
      .seed("org_five_db", "db0", "victim", TimeoutCeiling::default())
      .await?;
    let victim_tid = TenantId::new(victim.tenant_id).ok_or("bad victim id")?;
    let victim_org = OrgId::new(victim.tenant_id);
    let mut db_id_li = vec![db0.db_id];
    for idx in 1..5 {
      let extra = engine
        .create_database(victim_org, &format!("db{idx}"), victim_role.role_id)
        .await?;
      db_id_li.push(extra.db_id);
    }
    let token = engine
      .tenant_plane()
      .prepare_tenant_destroy(victim_tid, None)
      .await?;
    assert_eq!(token, 1);

    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while has_pending_retire(engine.tenant_plane(), victim_tid).await {
      assert!(
        Instant::now() < deadline,
        "PG startup did not resume 5-db tenant retire task"
      );
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;

    let budget = TimeoutBudget::empty();
    assert!(
      engine
        .tenant_plane()
        .load_tenant(victim_tid)
        .await?
        .is_none()
    );
    for db_id in db_id_li {
      assert!(
        engine
          .probe()
          .kv
          .get_database(victim_org, db_id, budget)
          .await?
          .is_none(),
        "expected database {db_id:?} to be dropped"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_resume_guard_deduplicates_concurrent_spawn_and_resets_after_completion() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    let _root = plane.bootstrap_root(EngineMask::ALL).await?;
    let parent = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent_guard", None)
      .await?;
    let parent_tid = TenantId::new(parent.tenant_id).ok_or("bad parent id")?;
    let child = plane
      .create_tenant(TenantId::ROOT, parent_tid, "child_guard", None)
      .await?;
    let _ = child.tenant_id;
    let immediate = plane
      .delete_tenant(TenantId::ROOT, parent_tid, true)
      .await?;
    assert!(!immediate);

    let stop = Shutdown::new();
    let guard_a = OrgDestroyResumeGuard::new();
    let guard_b = OrgDestroyResumeGuard::new();

    assert!(spawn_org_destroy_resume_task(
      TenantPlane::new(kv.clone())?,
      None::<Rc<EngineCtx<ScopedMemKvStore>>>,
      &stop,
      &guard_a,
    ));
    assert!(guard_a.is_active());
    assert!(!spawn_org_destroy_resume_task(
      TenantPlane::new(kv.clone())?,
      None::<Rc<EngineCtx<ScopedMemKvStore>>>,
      &stop,
      &guard_a,
    ));

    // A separate explicit guard instance is independent (no process-wide thread_local coupling).
    assert!(spawn_org_destroy_resume_task(
      TenantPlane::new(kv)?,
      None::<Rc<EngineCtx<ScopedMemKvStore>>>,
      &stop,
      &guard_b,
    ));

    let deadline = Instant::now() + Duration::from_secs(2);
    while guard_a.is_active() || guard_b.is_active() {
      assert!(Instant::now() < deadline, "resume guard did not release");
      sleep(Duration::from_millis(5)).await;
    }
    assert!(!has_pending_retire(&plane, parent_tid).await);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
