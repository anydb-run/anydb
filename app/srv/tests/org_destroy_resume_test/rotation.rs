//! Bounded tenant-retirement sweeps, cascade scheduling and token ownership.

use std::{error, rc::Rc, time::Duration};

use anydb_base::TimeoutBudget;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_net::Shutdown;
use anydb_pg_engine::AnyDbConfig;
use anydb_rel_sys::{ResourceRow, TenantRetireTaskRow, TenantRetireTaskRowKey};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_tenant::{TenantDestroySpi, TenantErr};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, RowScratch, SchemaId, TenantId};
use anydb_srv::server::pg::{
  GC_RECOVERY_IDLE_MIN, resume_org_destroy_loop, spawn_gc_recovery_task,
};
use anydb_tenant::{RESOURCE_ACTIVE, RESOURCE_RETIRED, TenantPlane};
use hio::{MockRuntime, spawn_local};
use hio_exec::{sleep, timeout};

use super::{TestResult, has_pending_retire, support};

// `EngineId::S3` is registered in `node_engine_hub()`, so tests use an
// unregistered open engine id to construct a retirement block.
const UNREGISTERED_BLOCK_ENGINE: EngineId = EngineId::new(EngineId::REGISTER_MAX);

// A recorded engine resource without a registered adapter blocks physical retirement.
// Mark it retired only when the test explicitly releases the fault.
async fn set_resource_state(
  plane: &TenantPlane<ScopedMemKvStore>,
  tenant: TenantId,
  state: u8,
) -> TestResult {
  let mut txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      ResourceRow::TABLE,
    )
    .await?;
  ResourceRow::put(
    &mut txn,
    &ResourceRow {
      tenant_id: tenant.get(),
      resource_id: tenant.get(),
      engine_id: UNREGISTERED_BLOCK_ENGINE.get(),
      namespace: "if230".into(),
      name: "blocked".into(),
      incarnation: 1,
      state,
      ..Default::default()
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

async fn task_target(
  plane: &TenantPlane<ScopedMemKvStore>,
  task_id: u64,
) -> Result<Option<u64>, Box<dyn error::Error>> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let row = TenantRetireTaskRow::get(
    &txn,
    &TenantRetireTaskRowKey {
      root_id: TenantId::ROOT.get(),
      task_id,
    },
  )
  .await?;
  txn.rollback().await?;
  Ok(row.map(|r| r.tenant_id))
}

#[test]
fn if230_gc_rotates_past_failed_page_and_stops_on_lease_loss() -> TestResult {
  const BUDGET: usize = 16;
  const TOTAL: usize = 130;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(AnyDbConfig::default())?);
    let plane = engine.tenant_plane();
    plane.bootstrap_root(EngineMask::ALL).await?;
    let mut task_li = Vec::new();
    for idx in 0..TOTAL {
      let meta = plane
        .create_tenant(
          TenantId::ROOT,
          TenantId::ROOT,
          &format!("if230-{idx:03}"),
          None,
        )
        .await?;
      let tid = TenantId::new(meta.tenant_id).ok_or("bad id")?;
      if idx <= BUDGET {
        set_resource_state(plane, tid, RESOURCE_ACTIVE).await?;
      }
      let token = plane.prepare_tenant_destroy(tid, None).await?;
      let epoch = plane.load_tenant(tid).await?.ok_or("tenant")?.epoch;
      task_li.push((tid, token, epoch));
    }
    let keyspace = engine.probe().keyspace.id().get();
    let owner = engine.gc_lease_owner_id();
    let budget = TimeoutBudget::empty();
    let lease = engine
      .probe()
      .kv
      .acquire_gc_lease(keyspace, owner, 1, 600_000, budget)
      .await?
      .ok_or("acquire GC lease")?;
    let stop = Shutdown::new();
    let _ = spawn_gc_recovery_task(Rc::clone(&engine), &stop);
    sleep(Duration::from_millis(100)).await;

    // Preparation bumps the tenant epoch. All attempts of the first page failed,
    // and the next equally blocked leaf must not have been attempted yet.
    for (idx, &(tid, token, epoch)) in task_li.iter().take(BUDGET + 1).enumerate() {
      assert_eq!(task_target(plane, token).await?, Some(tid.get()));
      assert_eq!(
        plane.load_tenant(tid).await?.ok_or("blocked")?.epoch,
        epoch + u64::from(idx < BUDGET)
      );
    }
    sleep(GC_RECOVERY_IDLE_MIN).await;
    assert!(
      plane
        .load_tenant(task_li[2 * BUDGET - 1].0)
        .await?
        .is_none()
    );
    assert!(plane.load_tenant(task_li[2 * BUDGET].0).await?.is_some());
    assert!(
      engine
        .probe()
        .kv
        .release_gc_lease(keyspace, owner, lease.lease_epoch, budget)
        .await?
    );
    sleep(GC_RECOVERY_IDLE_MIN * 2).await;
    for &(tid, token, _) in &task_li[2 * BUDGET..] {
      assert_eq!(task_target(plane, token).await?, Some(tid.get()));
    }
    let _lease = engine
      .probe()
      .kv
      .acquire_gc_lease(keyspace, owner, 2, 600_000, budget)
      .await?
      .ok_or("reacquire GC lease")?;
    sleep(Duration::from_secs(120)).await;
    for &(tid, token, _) in &task_li[BUDGET + 1..] {
      assert!(plane.load_tenant(tid).await?.is_none());
      assert_eq!(task_target(plane, token).await?, None);
    }
    for &(tid, token, _) in &task_li[..=BUDGET] {
      assert_eq!(task_target(plane, token).await?, Some(tid.get()));
      set_resource_state(plane, tid, RESOURCE_RETIRED).await?;
    }
    sleep(GC_RECOVERY_IDLE_MIN * 3).await;
    for &(tid, token, _) in &task_li[..=BUDGET] {
      assert!(plane.load_tenant(tid).await?.is_none());
      assert_eq!(task_target(plane, token).await?, None);
      // The original token must still replay as an idempotent completion.
      plane.finish_tenant_destroy(tid, token, None).await?;
    }
    stop.trigger();
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn if230_child_prepared_between_sweeps_keeps_its_completion_token() -> TestResult {
  let (parent_token, child_token) = MockRuntime::new()?.block_on(Box::pin(async {
    let kv = MockKvCluster::new().scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await?;
    let parent = TenantId::new(row.tenant_id).ok_or("bad parent")?;
    let row = plane
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await?;
    let child = TenantId::new(row.tenant_id).ok_or("bad child")?;
    let parent_token = plane.prepare_tenant_destroy(parent, None).await?;
    let cold = TenantPlane::new(kv)?;
    let recovery = spawn_local(async move {
      resume_org_destroy_loop(
        cold,
        None,
        &Shutdown::new(),
        Duration::from_millis(50),
        Duration::from_millis(100),
      )
      .await;
    });
    // Allow one scan of the parent, then insert a task beyond its frozen tail.
    sleep(Duration::from_millis(1)).await;
    assert!(!has_pending_retire(&plane, child).await);
    let child_token = plane.prepare_tenant_destroy(child, None).await?;
    timeout(Duration::from_secs(2), recovery)
      .await
      .map_err(|_| "recovery stalled")??;
    assert!(plane.load_tenant(child).await?.is_none());
    assert!(plane.load_tenant(parent).await?.is_none());
    plane
      .finish_tenant_destroy(child, child_token, None)
      .await?;
    plane
      .finish_tenant_destroy(parent, parent_token, None)
      .await?;
    Ok::<_, Box<dyn error::Error>>((parent_token, child_token))
  }))?;
  assert!(parent_token > 0 && child_token > parent_token);
  Ok(())
}

#[test]
fn if230_new_parents_do_not_starve_an_older_cascade() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(AnyDbConfig::default())?);
    let plane = engine.tenant_plane();
    plane.bootstrap_root(EngineMask::ALL).await?;
    let create = async |parent, name: &str| {
      let row = plane
        .create_tenant(TenantId::ROOT, parent, name, None)
        .await?;
      Ok::<_, Box<dyn error::Error>>(TenantId::new(row.tenant_id).ok_or("bad tenant id")?)
    };
    let parent = create(TenantId::ROOT, "first").await?;
    let a = create(parent, "a").await?;
    let b = create(parent, "b").await?;
    let token = plane.prepare_tenant_destroy(parent, None).await?;
    assert_eq!(task_target(plane, token).await?, Some(parent.get()));
    engine
      .probe()
      .kv
      .acquire_gc_lease(
        engine.probe().keyspace.id().get(),
        engine.gc_lease_owner_id(),
        1,
        600_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("acquire GC lease")?;
    let stop = Shutdown::new();
    let _ = spawn_gc_recovery_task(Rc::clone(&engine), &stop);
    sleep(Duration::from_millis(100)).await;
    // Each new parent competes for the one cascade probe on the next sweep.
    for i in 0..8 {
      let later = create(TenantId::ROOT, &format!("later-{i}")).await?;
      create(later, "only").await?;
      plane.prepare_tenant_destroy(later, None).await?;
      sleep(GC_RECOVERY_IDLE_MIN).await;
    }
    stop.trigger();
    for tid in [a, b, parent] {
      assert_eq!(plane.load_tenant(tid).await?, None, "stalled: {tid:?}");
    }
    assert_eq!(task_target(plane, token).await?, None);
    assert_eq!(plane.children_of(parent).await?, Vec::new());
    plane.finish_tenant_destroy(parent, token, None).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn if230_blocked_child_keeps_parent_and_token_without_blocking_sibling() -> TestResult {
  let (parent_token, child_token) = blocked_child_recovery(false)?;
  assert!(parent_token > 0 && child_token > 0);
  assert_ne!(parent_token, child_token);
  Ok(())
}

#[test]
fn if230_legacy_child_before_parent_keeps_unindexed_token() -> TestResult {
  let (parent_token, child_token) = blocked_child_recovery(true)?;
  assert!(parent_token > 0 && child_token > 0);
  assert!(parent_token > child_token);
  Ok(())
}

async fn legacy_task(
  plane: &TenantPlane<ScopedMemKvStore>,
  child: TenantId,
) -> Result<u64, Box<dyn error::Error>> {
  plane.set_suspended(TenantId::ROOT, child, true).await?;
  let task_id = plane.alloc_global(b"retire_task").await?;
  write_legacy_task(plane, child, task_id).await?;
  Ok(task_id)
}

async fn write_legacy_task(
  plane: &TenantPlane<ScopedMemKvStore>,
  child: TenantId,
  task_id: u64,
) -> Result<TenantRetireTaskRow, Box<dyn error::Error>> {
  let mut txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let row = TenantRetireTaskRow {
    root_id: TenantId::ROOT.get(),
    task_id,
    tenant_id: child.get(),
    phase: 1,
    cursor: Vec::new(),
    created_ms: 1,
  };
  TenantRetireTaskRow::put(&mut txn, &row).await?;
  txn.commit().await?;
  Ok(row)
}

async fn retire_tasks(
  plane: &TenantPlane<ScopedMemKvStore>,
) -> Result<Vec<TenantRetireTaskRow>, Box<dyn error::Error>> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(TenantId::ROOT.get()), 16);
  let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut rows = Vec::new();
  while scan.next_batch(&mut batch, 16).await? > 0 {
    for raw in batch.iter() {
      rows.push(decode_static_row_at::<TenantRetireTaskRow>(
        TenantRetireTaskRow::TABLE,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?);
    }
  }
  drop(scan);
  txn.rollback().await?;
  Ok(rows)
}

#[test]
fn if230_cascade_delete_preserves_legacy_token_until_reprepared() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let kv = MockKvCluster::new().scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await?;
    let child = TenantId::new(row.tenant_id).ok_or("bad child")?;
    let old = legacy_task(&plane, child).await?;
    assert!(!plane.delete_tenant(TenantId::ROOT, child, true).await?);
    // O(1) marker-only enqueue does not scan TenantRetireTaskRow, so cascade
    // delete writes a new marked task while the unmarked legacy row coexists.
    let tasks = retire_tasks(&plane).await?;
    assert_eq!(tasks.len(), 2);
    let orphan = tasks[0].clone();
    let cascaded = tasks[1].task_id;
    assert_eq!(orphan.task_id, old);
    assert_eq!(orphan.tenant_id, child.get());
    assert!(cascaded > old);
    assert_eq!(tasks[1].tenant_id, child.get());
    assert_eq!(task_target(&plane, old).await?, Some(child.get()));
    assert_eq!(task_target(&plane, cascaded).await?, Some(child.get()));
    assert!(matches!(
      plane.finish_tenant_destroy(child, old, None).await,
      Err(TenantErr::Conflict)
    ));
    assert!(plane.load_tenant_uncached(child).await?.is_some());

    // Re-preparing rotates from the pending marker and deletes only that
    // previously marked task; the unmarked legacy row remains until recovery.
    let current = plane.prepare_tenant_destroy(child, None).await?;
    assert!(current > cascaded);
    assert_eq!(task_target(&plane, cascaded).await?, None);
    assert_eq!(task_target(&plane, old).await?, Some(child.get()));
    assert_eq!(task_target(&plane, current).await?, Some(child.get()));
    assert!(matches!(
      plane.finish_tenant_destroy(child, cascaded, None).await,
      Err(TenantErr::Conflict)
    ));
    assert!(matches!(
      plane.finish_tenant_destroy(child, old, None).await,
      Err(TenantErr::Conflict)
    ));
    assert!(!plane.resume_retire_task(&orphan, None).await?);
    assert_eq!(task_target(&plane, old).await?, Some(child.get()));
    assert!(matches!(
      plane.finish_tenant_destroy(child, old, None).await,
      Err(TenantErr::Conflict)
    ));
    assert!(plane.load_tenant_uncached(child).await?.is_some());
    assert_eq!(task_target(&plane, current).await?, Some(child.get()));

    plane.finish_tenant_destroy(child, current, None).await?;
    assert!(plane.load_tenant(child).await?.is_none());
    assert_eq!(task_target(&plane, current).await?, None);
    assert!(matches!(
      plane.finish_tenant_destroy(child, old, None).await,
      Err(TenantErr::Conflict)
    ));
    assert_eq!(task_target(&plane, old).await?, Some(child.get()));
    let mut stale_page = orphan;
    stale_page.cursor = 1u64.to_be_bytes().to_vec();
    assert!(!plane.resume_retire_task(&stale_page, None).await?);
    assert_eq!(task_target(&plane, old).await?, Some(child.get()));
    drain_recovery(kv).await?;
    assert_eq!(task_target(&plane, old).await?, None);
    assert!(matches!(
      plane.finish_tenant_destroy(child, old, None).await,
      Err(TenantErr::Conflict)
    ));
    plane.finish_tenant_destroy(child, current, None).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

async fn drain_recovery(kv: ScopedMemKvStore) -> TestResult {
  timeout(
    Duration::from_secs(2),
    resume_org_destroy_loop(
      TenantPlane::new(kv)?,
      None,
      &Shutdown::new(),
      Duration::from_millis(5),
      Duration::from_millis(20),
    ),
  )
  .await
  .map_err(|_| "retired tenant left a stale task in the queue")?;
  Ok(())
}

#[test]
fn if230_immediate_delete_does_not_leave_prepared_task_retrying() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let kv = MockKvCluster::new().scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "direct", None)
      .await?;
    let target = TenantId::new(row.tenant_id).ok_or("bad tenant")?;
    let token = plane.prepare_tenant_destroy(target, None).await?;
    assert!(plane.delete_tenant(TenantId::ROOT, target, false).await?);
    assert_eq!(task_target(&plane, token).await?, Some(target.get()));
    drain_recovery(kv).await?;
    assert_eq!(task_target(&plane, token).await?, None);
    assert!(matches!(
      plane.finish_tenant_destroy(target, token, None).await,
      Err(TenantErr::Conflict)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

fn blocked_child_recovery(legacy: bool) -> Result<(u64, u64), Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let mut tenant_li = Vec::new();
    for name in ["parent", "blocked", "sibling"] {
      let parent = tenant_li.first().copied().unwrap_or(TenantId::ROOT);
      let row = plane
        .create_tenant(TenantId::ROOT, parent, name, None)
        .await?;
      tenant_li.push(TenantId::new(row.tenant_id).ok_or("bad id")?);
    }
    let (parent, child, sibling) = (tenant_li[0], tenant_li[1], tenant_li[2]);
    set_resource_state(&plane, child, RESOURCE_ACTIVE).await?;
    let (parent_token, child_token) = if legacy {
      // Older queues stored the task alone. The child precedes its parent,
      // so it is observed only after wrapping the frozen scan.
      let task_id = legacy_task(&plane, child).await?;
      (plane.prepare_tenant_destroy(parent, None).await?, task_id)
    } else {
      (
        plane.prepare_tenant_destroy(parent, None).await?,
        plane.prepare_tenant_destroy(child, None).await?,
      )
    };
    let stop = Shutdown::new();
    let worker = stop.clone();
    let cold_plane = TenantPlane::new(kv)?;
    let recovery = spawn_local(async move {
      resume_org_destroy_loop(
        cold_plane,
        None,
        &worker,
        Duration::from_millis(5),
        Duration::from_millis(20),
      )
      .await;
    });
    sleep(Duration::from_millis(100)).await;
    assert!(plane.load_tenant(sibling).await?.is_none());
    assert!(plane.load_tenant(parent).await?.is_some());
    assert!(plane.load_tenant(child).await?.is_some());
    assert_eq!(task_target(&plane, parent_token).await?, Some(parent.get()));
    assert_eq!(task_target(&plane, child_token).await?, Some(child.get()));
    set_resource_state(&plane, child, RESOURCE_RETIRED).await?;
    timeout(Duration::from_secs(2), recovery)
      .await
      .map_err(|_| "recovery stalled")??;
    assert!(plane.load_tenant(child).await?.is_none());
    assert!(plane.load_tenant(parent).await?.is_none());
    assert_eq!(task_target(&plane, child_token).await?, None);
    assert_eq!(task_target(&plane, parent_token).await?, None);
    plane
      .finish_tenant_destroy(child, child_token, None)
      .await?;
    plane
      .finish_tenant_destroy(parent, parent_token, None)
      .await?;
    Ok::<_, Box<dyn error::Error>>((parent_token, child_token))
  }))
}
