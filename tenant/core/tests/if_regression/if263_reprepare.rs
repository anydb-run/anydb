//! A replacement retirement and the first irreversible cleanup must serialize.

use core::{
  future::Future,
  slice,
  task::{Context, Waker},
};
use std::error::Error;

use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_tenant::{EngineHub, TenantDestroySpi, TenantErr, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, RowScratch, SchemaId, TenantId};
use anydb_tenant::{
  AllocCategory, Error as PlaneError, RESOURCE_ACTIVE, ResourceArgs, TenantPlane,
};

use crate::helpers::{HookEngineAdapter, HookKvStore, block_on, hook_hub, session};

type Plane = TenantPlane<HookKvStore>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const SLUG: &str = "if263-leaf";

async fn leaf() -> TestResult<(Plane, TenantId)> {
  let plane = TenantPlane::new(HookKvStore::new())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, "leaf", Some(SLUG))
    .await?;
  let id = TenantId::new(meta.tenant_id).ok_or("invalid leaf id")?;
  Ok((plane, id))
}

async fn prepared_leaf() -> TestResult<(Plane, TenantId, u64)> {
  let (plane, id) = leaf().await?;
  let token = plane.prepare_tenant_destroy(id, None).await?;
  Ok((plane, id, token))
}

async fn legacy_task(plane: &Plane, id: TenantId) -> TestResult<TenantRetireTaskRow> {
  plane.set_suspended(TenantId::ROOT, id, true).await?;
  let task = TenantRetireTaskRow {
    root_id: TenantId::ROOT.get(),
    task_id: plane.alloc_id(AllocCategory::RetireTask).await?,
    tenant_id: id.get(),
    phase: 1,
    cursor: Vec::new(),
    created_ms: 1,
  };
  let mut txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  TenantRetireTaskRow::put(&mut txn, &task).await?;
  txn.commit().await?;
  Ok(task)
}

// These fixtures expect at most two tasks. Read one extra to detect leaks.
async fn queue_snapshot(plane: &Plane) -> TestResult<Vec<(TenantId, u64)>> {
  const LIMIT: usize = 3;
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(TenantId::ROOT.get()), LIMIT);
  let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut out = Vec::new();
  while out.len() < LIMIT && scan.next_batch(&mut batch, LIMIT - out.len()).await? > 0 {
    for row in batch.iter() {
      let task = decode_static_row_at::<TenantRetireTaskRow>(
        TenantRetireTaskRow::TABLE,
        row.shard,
        row.handle,
        row.val,
        &mut RowScratch::new(),
      )
      .map_err(|_| "invalid retirement task")?;
      assert_eq!(task.root_id, TenantId::ROOT.get());
      let tenant = TenantId::new(task.tenant_id).ok_or("invalid task tenant")?;
      out.push((tenant, task.task_id));
    }
  }
  drop(scan);
  txn.rollback().await?;
  Ok(out)
}

async fn check_queue(plane: &Plane, expected: Option<(TenantId, u64)>) -> TestResult {
  assert_eq!(queue_snapshot(plane).await?, expected.as_slice());
  Ok(())
}

async fn check_intact(plane: &Plane, id: TenantId, token: u64) -> TestResult {
  assert!(plane.load_tenant_uncached(id).await?.is_some());
  assert_eq!(plane.children_of(TenantId::ROOT).await?, [id]);
  assert_eq!(plane.resolve_route_slug(SLUG).await?, Some(id));
  check_queue(plane, Some((id, token))).await
}

async fn check_completion(plane: &Plane, id: TenantId, token: u64) -> TestResult {
  // Observe durable deletion before replay so a second finish cannot hide a partial first one.
  let cold = TenantPlane::new(plane.store().clone())?;
  assert!(cold.load_tenant_uncached(id).await?.is_none());
  assert!(cold.children_of(TenantId::ROOT).await?.is_empty());
  assert_eq!(cold.resolve_route_slug(SLUG).await?, None);
  check_queue(&cold, None).await?;
  cold.finish_tenant_destroy(id, token, None).await?;
  check_queue(&cold, None).await
}

async fn direct_lost_ack(plane: &Plane, id: TenantId) -> TestResult<u64> {
  let hook = &plane.store().state.drop_ack_after_commit_on_table;
  hook.set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
  assert!(matches!(
    plane.delete_tenant(TenantId::ROOT, id, false).await,
    Err(PlaneError::Kv(KvErr::Unavailable(_)))
  ));
  assert_eq!(hook.get(), None);
  let task_li = queue_snapshot(plane).await?;
  let &(target, token) = task_li.last().ok_or("missing direct task")?;
  assert_eq!(target, id);
  Ok(token)
}

async fn add_child(plane: &Plane, parent: TenantId) -> TestResult<TenantId> {
  let row = plane
    .create_tenant(TenantId::ROOT, parent, "new", None)
    .await?;
  TenantId::new(row.tenant_id).ok_or_else(|| "invalid child id".into())
}

async fn check_family(plane: &Plane, parent: TenantId, child: TenantId) -> TestResult {
  assert!(plane.load_tenant_uncached(parent).await?.is_some());
  assert_eq!(plane.children_of(TenantId::ROOT).await?, [parent]);
  assert_eq!(plane.resolve_route_slug(SLUG).await?, Some(parent));
  assert_eq!(plane.children_of(parent).await?, [child]);
  let meta = plane
    .load_tenant_uncached(child)
    .await?
    .ok_or("missing child")?;
  assert_eq!(meta.parent_id, parent.get());
  assert!(!meta.suspended);
  Ok(())
}

async fn verify_direct_with_new_child(prepared: bool) -> TestResult<(TenantId, TenantId, u64)> {
  let (plane, parent) = leaf().await?;
  let mut expected = Vec::new();
  if prepared {
    expected.push((parent, plane.prepare_tenant_destroy(parent, None).await?));
  }
  let token = direct_lost_ack(&plane, parent).await?;
  expected.push((parent, token));
  assert_eq!(queue_snapshot(&plane).await?, expected);
  let child = add_child(&plane, parent).await?;
  let store = plane.store().clone();
  drop(plane);

  let cold = TenantPlane::new(store)?;
  let steps = cold.drain_retire_with_hub(&EngineHub::empty()).await?;
  check_family(&cold, parent, child).await?;
  assert_eq!(steps, 0);
  assert_eq!(queue_snapshot(&cold).await?, expected);
  if prepared {
    assert_eq!(
      cold
        .finish_tenant_destroy(parent, expected[0].1, None)
        .await,
      Err(TenantErr::Conflict)
    );
  }
  assert_eq!(
    cold.delete_tenant(TenantId::ROOT, parent, false).await,
    Err(PlaneError::Conflict)
  );
  check_family(&cold, parent, child).await?;
  assert_eq!(queue_snapshot(&cold).await?, expected);
  assert!(cold.delete_tenant(TenantId::ROOT, child, false).await?);
  assert!(cold.delete_tenant(TenantId::ROOT, parent, false).await?);
  // The superseded row may only be pruned after the winning receipt exists.
  if prepared {
    cold.drain_retire_with_hub(&EngineHub::empty()).await?;
  }
  check_completion(&cold, parent, token).await?;
  Ok((parent, child, token))
}

#[test]
fn if263_direct_lost_ack_never_cascades_to_a_new_child() -> TestResult {
  let (parent, child, token) = block_on(Box::pin(verify_direct_with_new_child(false)))?;
  assert_ne!(parent, child);
  assert!(token > 0);
  Ok(())
}

#[test]
fn if263_direct_lost_ack_superseded_prepare_cannot_suspend_new_child() -> TestResult {
  let (parent, child, token) = block_on(Box::pin(verify_direct_with_new_child(true)))?;
  assert_ne!(parent, child);
  assert!(token > 0);
  Ok(())
}

#[test]
fn if263_direct_lost_ack_can_retry_the_same_leaf() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id) = leaf().await?;
    let token = direct_lost_ack(&plane, id).await?;
    let cold = TenantPlane::new(plane.store().clone())?;
    check_intact(&cold, id, token).await?;
    assert!(cold.delete_tenant(TenantId::ROOT, id, false).await?);
    check_completion(&cold, id, token).await
  }))
}

async fn verify_direct_vs_resource(recover: bool) -> TestResult<(u8, usize)> {
  let (plane, id) = leaf().await?;
  plane
    .mutate_tenant(TenantId::ROOT, id, |m| m.resource_limit = 1)
    .await?;
  let adapter = HookEngineAdapter::default();
  let hub = hook_hub(adapter.clone());
  let state = &plane.store().state;
  if recover {
    direct_lost_ack(&plane, id).await?;
    // Stop after the empty resource scan, before the recovery engine runs.
    state.reset_counters();
    state.suspend_after_resource_scan.set(true);
  } else {
    // Stop after checking the quota but before committing the parent edge.
    state
      .yield_before_commit_table
      .set(Some(sys_table_id::TENANT_CHILD.get()));
  }
  let mut delete = Box::pin(async {
    if recover {
      plane.retire_step_with_hub(&hub).await
    } else {
      plane.delete_tenant(TenantId::ROOT, id, false).await
    }
  });
  assert!(
    delete
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
      .is_pending()
  );
  if recover {
    assert!(state.resource_scan_cnt.get() > 0);
    assert_eq!(state.resource_rows_scanned.get(), 0);
  }
  state.suspend_after_resource_scan.set(false);
  state.yield_before_commit_table.set(None);

  let other = TenantPlane::new(plane.store().clone())?;
  let task_li = queue_snapshot(&other).await?;
  let &[(target, token)] = task_li.as_slice() else {
    return Err("expected one direct task".into());
  };
  assert_eq!(target, id);
  let caller = session(id, 1, EngineId::S3);
  let args = ResourceArgs {
    caller: &caller,
    namespace: "ns",
    engine_id: EngineId::S3,
    name: "concurrent",
    config: b"cfg",
    password: None,
  };
  let resource = other.provision_resource(&hub, &args).await?;
  assert_eq!(resource.state, RESOURCE_ACTIVE);
  let outcome = delete.await;
  assert_eq!(adapter.retire_calls(), 0);
  if recover {
    assert!(matches!(outcome, Ok(false) | Err(PlaneError::Conflict)));
  } else {
    assert_eq!(outcome, Err(PlaneError::Conflict));
  }

  let cold = TenantPlane::new(plane.store().clone())?;
  assert_eq!(cold.drain_retire_with_hub(&hub).await?, 0);
  assert_eq!(
    cold.finish_tenant_destroy(id, token, None).await,
    Err(TenantErr::Conflict)
  );
  assert_eq!(
    cold.delete_tenant(TenantId::ROOT, id, false).await,
    Err(PlaneError::Conflict)
  );
  check_intact(&cold, id, token).await?;
  assert_eq!(
    cold.get_resource(id, resource.resource_id).await?.as_ref(),
    Some(&resource)
  );
  let extra = ResourceArgs {
    name: "extra",
    ..args
  };
  assert_eq!(
    cold.provision_resource(&hub, &extra).await,
    Err(PlaneError::Spi(TenantErr::QuotaExceeded))
  );
  assert_eq!(adapter.provision_calls(), 1);
  assert_eq!(adapter.resource_cnt(), 1);
  assert_eq!(adapter.retire_calls(), 0);

  cold
    .retire_resource(&hub, &caller, resource.resource_id, false)
    .await?;
  assert_eq!(cold.drain_retire_with_hub(&hub).await?, 1);
  check_completion(&cold, id, token).await?;
  assert_eq!(adapter.retire_calls(), 1);
  assert_eq!(adapter.resource_cnt(), 0);
  Ok((resource.state, adapter.retire_calls()))
}

#[test]
fn if263_direct_parent_edge_conflicts_with_new_resource() -> TestResult {
  let (state, retires) = block_on(Box::pin(verify_direct_vs_resource(false)))?;
  assert_eq!((state, retires), (RESOURCE_ACTIVE, 1));
  Ok(())
}

#[test]
fn if263_direct_recovery_never_retires_a_concurrent_resource() -> TestResult {
  let (state, retires) = block_on(Box::pin(verify_direct_vs_resource(true)))?;
  assert_eq!((state, retires), (RESOURCE_ACTIVE, 1));
  Ok(())
}

async fn verify_direct_vs_parent_claim(parent_claimed: bool) -> TestResult<(TenantId, TenantId)> {
  let (plane, parent, original) = prepared_leaf().await?;
  let hook = &plane.store().state.yield_before_commit_table;
  let mut cx = Context::from_waker(Waker::noop());
  hook.set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
  let mut direct = Box::pin(plane.delete_tenant(TenantId::ROOT, parent, false));
  assert!(direct.as_mut().poll(&mut cx).is_pending());
  hook.set(None);

  let other = TenantPlane::new(plane.store().clone())?;
  let child = add_child(&other, parent).await?;
  // Pause just after or just before committing the parent's claim.
  let pause = if parent_claimed {
    sys_table_id::TENANT
  } else {
    sys_table_id::TENANT_RETIRE_TASK
  };
  hook.set(Some(pause.get()));
  let mut recover = Box::pin(async { other.retire_step_with_hub(&EngineHub::empty()).await });
  assert!(recover.as_mut().poll(&mut cx).is_pending());
  hook.set(None);

  // Either the claim blocks replacement or the new child blocks direct cleanup.
  assert_eq!(direct.await, Err(PlaneError::Conflict));
  let cold = TenantPlane::new(plane.store().clone())?;
  check_family(&cold, parent, child).await?;
  if parent_claimed {
    check_queue(&cold, Some((parent, original))).await?;
    assert!(recover.await?);
    let task_li = queue_snapshot(&cold).await?;
    let &[owner, (target, token)] = task_li.as_slice() else {
      return Err("expected the original parent and one child task".into());
    };
    assert_eq!(owner, (parent, original));
    assert_eq!(target, child);
    assert!(
      cold
        .load_tenant_uncached(child)
        .await?
        .ok_or("missing child")?
        .suspended
    );
    assert!(cold.retire_step_with_hub(&EngineHub::empty()).await?);
    assert!(cold.load_tenant_uncached(child).await?.is_none());
    assert!(cold.children_of(parent).await?.is_empty());
    check_intact(&cold, parent, original).await?;
    cold.finish_tenant_destroy(child, token, None).await?;
    assert!(cold.retire_step_with_hub(&EngineHub::empty()).await?);
    check_completion(&cold, parent, original).await?;
    Ok((parent, child))
  } else {
    let task_li = queue_snapshot(&cold).await?;
    let &[old, (target, token)] = task_li.as_slice() else {
      return Err("expected the superseded parent and its direct replacement".into());
    };
    assert_eq!(old, (parent, original));
    assert_eq!(target, parent);
    assert_ne!(token, original);
    assert!(!recover.await?);
    assert_eq!(cold.drain_retire_with_hub(&EngineHub::empty()).await?, 0);
    check_family(&cold, parent, child).await?;
    assert_eq!(queue_snapshot(&cold).await?, task_li);
    assert!(cold.delete_tenant(TenantId::ROOT, child, false).await?);
    assert!(cold.delete_tenant(TenantId::ROOT, parent, false).await?);
    cold.drain_retire_with_hub(&EngineHub::empty()).await?;
    check_completion(&cold, parent, token).await?;
    Ok((parent, child))
  }
}

#[test]
fn if263_direct_and_recovery_serialize_before_child_suspension() -> TestResult {
  let (parent_a, child_a) = block_on(Box::pin(verify_direct_vs_parent_claim(true)))?;
  let (parent_b, child_b) = block_on(Box::pin(verify_direct_vs_parent_claim(false)))?;
  assert_ne!(parent_a, child_a);
  assert_ne!(parent_b, child_b);
  Ok(())
}

#[test]
fn if263_direct_parent_edge_commit_conflicts_with_new_child() -> TestResult {
  block_on(Box::pin(async {
    let (plane, parent) = leaf().await?;
    let hook = &plane.store().state.yield_before_commit_table;
    hook.set(Some(sys_table_id::TENANT_CHILD.get()));
    let mut delete = Box::pin(plane.delete_tenant(TenantId::ROOT, parent, false));
    assert!(
      delete
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    hook.set(None);

    let other = TenantPlane::new(plane.store().clone())?;
    let task_li = queue_snapshot(&other).await?;
    let &[(target, token)] = task_li.as_slice() else {
      return Err("expected one direct task".into());
    };
    assert_eq!(target, parent);
    let child = add_child(&other, parent).await?;
    assert_eq!(delete.await, Err(PlaneError::Conflict));
    let cold = TenantPlane::new(plane.store().clone())?;
    check_family(&cold, parent, child).await?;
    check_queue(&cold, Some((parent, token))).await?;
    assert_eq!(
      cold.delete_tenant(TenantId::ROOT, parent, true).await,
      Err(PlaneError::Conflict)
    );
    assert_eq!(
      cold.prepare_tenant_destroy(parent, None).await,
      Err(TenantErr::Conflict)
    );
    let meta = cold
      .load_tenant_uncached(parent)
      .await?
      .ok_or("missing parent")?;
    assert!(!meta.suspended);
    assert_eq!(cold.drain_retire_with_hub(&EngineHub::empty()).await?, 0);
    check_queue(&cold, Some((parent, token))).await?;
    check_family(&cold, parent, child).await?;
    assert!(cold.delete_tenant(TenantId::ROOT, child, false).await?);
    assert!(cold.delete_tenant(TenantId::ROOT, parent, false).await?);
    check_completion(&cold, parent, token).await
  }))
}

#[test]
fn if263_reprepare_cannot_replace_cleanup_at_parent_edge_commit() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id, token) = prepared_leaf().await?;
    let hook = &plane.store().state.yield_before_commit_table;
    hook.set(Some(sys_table_id::TENANT_CHILD.get()));
    let mut finish = Box::pin(plane.finish_tenant_destroy(id, token, None));
    assert!(
      finish
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    hook.set(None);

    // The old finish has validated the task and staged the parent edge deletion.
    let other = TenantPlane::new(plane.store().clone())?;
    check_intact(&other, id, token).await?;
    assert_eq!(
      other.prepare_tenant_destroy(id, None).await,
      Err(TenantErr::Conflict)
    );
    check_intact(&other, id, token).await?;
    finish.await?;
    check_completion(&other, id, token).await
  }))
}

#[test]
fn if263_replacement_wins_before_cleanup_and_stale_finish_changes_nothing() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id, old) = prepared_leaf().await?;
    let other = TenantPlane::new(plane.store().clone())?;
    let current = other.prepare_tenant_destroy(id, None).await?;
    assert!(current > old);
    check_intact(&plane, id, current).await?;
    assert_eq!(
      plane.finish_tenant_destroy(id, old, None).await,
      Err(TenantErr::Conflict)
    );
    check_intact(&plane, id, current).await?;

    let cold = TenantPlane::new(plane.store().clone())?;
    cold.finish_tenant_destroy(id, current, None).await?;
    assert_eq!(
      plane.finish_tenant_destroy(id, old, None).await,
      Err(TenantErr::Conflict)
    );
    check_completion(&plane, id, current).await
  }))
}

#[test]
fn if263_partial_cleanup_retains_original_token_across_restart() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id, token) = prepared_leaf().await?;
    plane.store().state.fail_delete_range_once.set(true);
    assert!(matches!(
      plane.finish_tenant_destroy(id, token, None).await,
      Err(TenantErr::Backend(_))
    ));
    let cold = TenantPlane::new(plane.store().clone())?;
    assert!(cold.load_tenant_uncached(id).await?.is_some());
    assert!(cold.children_of(TenantId::ROOT).await?.is_empty());
    assert_eq!(cold.resolve_route_slug(SLUG).await?, None);
    assert_eq!(
      cold.prepare_tenant_destroy(id, None).await,
      Err(TenantErr::Conflict)
    );
    check_queue(&cold, Some((id, token))).await?;
    cold.finish_tenant_destroy(id, token, None).await?;
    check_completion(&cold, id, token).await
  }))
}

#[test]
fn if263_new_prepare_wins_while_legacy_claim_is_uncommitted() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id) = leaf().await?;
    let old = legacy_task(&plane, id).await?;
    let hook = &plane.store().state.yield_before_commit_table;
    hook.set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
    let mut finish = Box::pin(plane.finish_tenant_destroy(id, old.task_id, None));
    assert!(
      finish
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    hook.set(None);

    let other = TenantPlane::new(plane.store().clone())?;
    let current = other.prepare_tenant_destroy(id, None).await?;
    assert!(current > old.task_id);
    assert_eq!(finish.await, Err(TenantErr::Conflict));
    assert!(!plane.resume_retire_task(&old, None).await?);
    // Marker-only enqueue keeps the unmarked row until recovery observes the winner.
    assert_eq!(
      queue_snapshot(&other).await?,
      vec![(id, old.task_id), (id, current)]
    );
    assert!(other.load_tenant_uncached(id).await?.is_some());
    assert_eq!(other.children_of(TenantId::ROOT).await?, [id]);
    assert_eq!(other.resolve_route_slug(SLUG).await?, Some(id));
    other.finish_tenant_destroy(id, current, None).await?;
    assert!(!other.resume_retire_task(&old, None).await?);
    check_completion(&other, id, current).await
  }))
}

#[test]
fn if263_legacy_recovery_claim_survives_lost_ack_and_excludes_other_tokens() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id) = leaf().await?;
    let first = legacy_task(&plane, id).await?;
    let duplicate = legacy_task(&plane, id).await?;
    plane
      .store()
      .state
      .drop_ack_after_commit_on_table
      .set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
    assert!(plane.resume_retire_task(&first, None).await.is_err());
    let cold = TenantPlane::new(plane.store().clone())?;
    // Only the claimed row changed. The stale page and its sibling must both be rejected.
    assert!(!cold.resume_retire_task(&first, None).await?);
    assert!(!cold.resume_retire_task(&duplicate, None).await?);
    assert_eq!(
      cold.prepare_tenant_destroy(id, None).await,
      Err(TenantErr::Conflict)
    );
    assert_eq!(
      cold
        .finish_tenant_destroy(id, duplicate.task_id, None)
        .await,
      Err(TenantErr::Conflict)
    );
    assert!(cold.load_tenant_uncached(id).await?.is_some());
    cold.finish_tenant_destroy(id, first.task_id, None).await?;
    // Only recovery may now discard the obsolete row under the winning receipt.
    assert!(!cold.resume_retire_task(&duplicate, None).await?);
    check_completion(&cold, id, first.task_id).await
  }))
}

#[test]
fn if263_provision_publish_across_millisecond_boundary_matches_get_resource() -> TestResult {
  block_on(Box::pin(async {
    let (plane, id) = leaf().await?;
    let adapter = HookEngineAdapter::default();
    let hub = hook_hub(adapter.clone());
    let caller = session(id, 1, EngineId::S3);
    let mut cx = Context::from_waker(Waker::noop());

    // Step 1: reserve `RESOURCE_PROVISIONING` at `ts1`, pause inside engine provisioning,
    // advance the controlled wall clock across the 1ms boundary to `ts2`, then publish.
    plane.set_clock_ms(Some(10_000));
    adapter.set_suspend_next_provision(true);
    let args = ResourceArgs {
      caller: &caller,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "cross-ms",
      config: b"cfg",
      password: None,
    };
    let mut fut = Box::pin(plane.provision_resource(&hub, &args));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(adapter.is_provision_suspended());

    plane.set_clock_ms(Some(10_001));
    adapter.resume_provision();
    let resource = fut.await?;
    assert_eq!(resource.state, RESOURCE_ACTIVE);
    assert_eq!(resource.created_ms, 10_000);
    assert_eq!(resource.updated_ms, 10_000);

    let cold = TenantPlane::new(plane.store().clone())?;
    assert_eq!(
      cold.get_resource(id, resource.resource_id).await?.as_ref(),
      Some(&resource)
    );
    assert_eq!(
      cold
        .resource_by_name(id, "ns", EngineId::S3.get(), "cross-ms")
        .await?
        .as_ref(),
      Some(&resource)
    );
    assert_eq!(cold.resources_of(id).await?, slice::from_ref(&resource));

    // Step 2: verify credential attachment and lost publish ack across a 1ms boundary.
    plane.set_clock_ms(Some(20_000));
    adapter.set_suspend_next_provision(true);
    let cred_args = ResourceArgs {
      caller: &caller,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "cross-ms-cred-lost-ack",
      config: b"cfg2",
      password: Some(b"secret"),
    };
    let mut cred_fut = Box::pin(plane.provision_resource(&hub, &cred_args));
    assert!(cred_fut.as_mut().poll(&mut cx).is_pending());
    assert!(adapter.is_provision_suspended());

    plane.set_clock_ms(Some(20_001));
    plane
      .store()
      .state
      .drop_ack_after_commit_on_table
      .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
    adapter.resume_provision();
    let cred_res = cred_fut.await?;
    assert_eq!(cred_res.state, RESOURCE_ACTIVE);
    assert!(cred_res.credential_id.is_some());
    assert_eq!(cred_res.created_ms, 20_000);
    assert_eq!(cred_res.updated_ms, 20_000);
    assert_eq!(
      cold.get_resource(id, cred_res.resource_id).await?.as_ref(),
      Some(&cred_res)
    );

    // Step 3: retiring updates `updated_ms` to the persisted `retired_ms`.
    plane.set_clock_ms(Some(20_005));
    let retired = plane
      .retire_resource(&hub, &caller, resource.resource_id, false)
      .await?;
    assert_eq!(retired.created_ms, 10_000);
    assert_eq!(retired.updated_ms, 20_005);
    assert_eq!(cold.get_resource(id, resource.resource_id).await?, None);
    Ok(())
  }))
}
