//! A released child name does not prove that the child's retirement has finished.

use std::{
  error::Error as StdError,
  future::Future,
  task::{Context, Waker},
};

use anydb_rel_sys::{TenantRetireTaskRow, TenantRetireTaskRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{EngineHub, TenantDestroySpi, TenantErr, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineMask, SchemaId, TenantId};
use anydb_tenant::{Error, TenantPlane};

use crate::helpers::{HookKvStore, block_on};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

async fn task_target(plane: &TenantPlane<HookKvStore>, task_id: u64) -> TestResult<Option<u64>> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let key = TenantRetireTaskRowKey {
    root_id: TenantId::ROOT.get(),
    task_id,
  };
  let task = TenantRetireTaskRow::get(&txn, &key).await?;
  txn.rollback().await?;
  Ok(task.map(|row| row.tenant_id))
}

async fn verify_interrupted_child(parent_first: bool) -> TestResult<(TenantId, TenantId)> {
  const ROOT: TenantId = TenantId::ROOT;
  const NAME: &str = "released-child";
  const SLUG: &str = "if230-reused";
  let kv = HookKvStore::new();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let create = async |owner, name: &str, slug: Option<&str>| {
    let row = plane.create_tenant(ROOT, owner, name, slug).await?;
    TenantId::new(row.tenant_id).ok_or(Error::InvalidRow("invalid fixture tenant"))
  };
  let parent = create(ROOT, "parent", None).await?;
  plane
    .mutate_tenant(ROOT, parent, |m| m.child_limit = 1)
    .await?;
  let child = create(parent, NAME, Some(SLUG)).await?;
  let other = create(ROOT, "unrelated", None).await?;
  let [first, second] = if parent_first {
    [parent, child]
  } else {
    [child, parent]
  };
  let a = plane.prepare_tenant_destroy(first, None).await?;
  let b = plane.prepare_tenant_destroy(second, None).await?;
  assert!(a < b);
  let (parent_token, child_token) = if parent_first { (a, b) } else { (b, a) };
  let other_token = plane.prepare_tenant_destroy(other, None).await?;

  kv.state.fail_delete_range_once.set(true);
  assert!(matches!(
    plane.finish_tenant_destroy(child, child_token, None).await,
    Err(TenantErr::Backend(_))
  ));
  assert!(!kv.state.fail_delete_range_once.get());
  assert_eq!(plane.resolve_route_slug(SLUG).await?, None);
  drop(plane);

  // Check the parent before reusing the name: no live replacement can mask the fault.
  let cold = TenantPlane::new(kv.clone())?;
  assert_eq!(
    cold.finish_tenant_destroy(parent, parent_token, None).await,
    Err(TenantErr::Conflict)
  );
  cold.finish_tenant_destroy(other, other_token, None).await?;
  assert!(cold.load_tenant_uncached(other).await?.is_none());
  assert_eq!(task_target(&cold, other_token).await?, None);
  for (id, token) in [(parent, parent_token), (child, child_token)] {
    assert!(cold.load_tenant_uncached(id).await?.is_some());
    assert_eq!(task_target(&cold, token).await?, Some(id.get()));
  }

  // The old child's retry must not remove its successor's edge, route or quota.
  let row = cold.create_tenant(ROOT, parent, NAME, Some(SLUG)).await?;
  let replacement = TenantId::new(row.tenant_id).ok_or("invalid replacement tenant")?;
  assert_ne!(replacement, child);
  cold.finish_tenant_destroy(child, child_token, None).await?;
  let restarted = TenantPlane::new(kv)?;
  restarted
    .finish_tenant_destroy(child, child_token, None)
    .await?;
  assert!(restarted.load_tenant_uncached(child).await?.is_none());
  assert_eq!(task_target(&restarted, child_token).await?, None);
  assert_eq!(
    task_target(&restarted, parent_token).await?,
    Some(parent.get())
  );
  assert_eq!(restarted.children_of(parent).await?, [replacement]);
  assert_eq!(restarted.resolve_route_slug(SLUG).await?, Some(replacement));
  assert!(matches!(
    restarted.create_tenant(ROOT, parent, "excess", None).await,
    Err(Error::Spi(TenantErr::QuotaExceeded))
  ));

  assert!(restarted.delete_tenant(ROOT, replacement, false).await?);
  restarted
    .finish_tenant_destroy(parent, parent_token, None)
    .await?;
  assert!(restarted.load_tenant_uncached(parent).await?.is_none());
  assert_eq!(task_target(&restarted, parent_token).await?, None);
  Ok((child, replacement))
}

#[test]
fn if230_parent_queued_before_interrupted_child() -> TestResult {
  let (child, replacement) = block_on(Box::pin(verify_interrupted_child(true)))?;
  assert_ne!(replacement, child);
  Ok(())
}

#[test]
fn if230_parent_queued_after_interrupted_child() -> TestResult {
  let (child, replacement) = block_on(Box::pin(verify_interrupted_child(false)))?;
  assert_ne!(replacement, child);
  Ok(())
}

async fn verify_recover_parent_first(fail_receipt: bool) -> TestResult<(u64, u64)> {
  let root = TenantId::ROOT;
  let kv = HookKvStore::new();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let row = plane.create_tenant(root, root, "first", None).await?;
  let parent = TenantId::new(row.tenant_id).ok_or("invalid parent")?;
  let row = plane.create_tenant(root, parent, "last", None).await?;
  let child = TenantId::new(row.tenant_id).ok_or("invalid child")?;
  let parent_token = plane.prepare_tenant_destroy(parent, None).await?;
  let child_token = plane.prepare_tenant_destroy(child, None).await?;
  assert!(parent_token < child_token);

  // Arm the failure only once the child task has been claimed. This fixture
  // has no slug or resources, so the next global route write is its receipt.
  {
    let hook = &kv.state.yield_before_commit_table;
    hook.set(Some(sys_table_id::TENANT_CHILD.get()));
    let mut finish = Box::pin(plane.finish_tenant_destroy(child, child_token, None));
    assert!(
      finish
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    hook.set(None);
    if fail_receipt {
      kv.state
        .fail_commit_once_on_table
        .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
    } else {
      kv.state.fail_delete_range_once.set(true);
    }
    assert!(matches!(finish.await, Err(TenantErr::Backend(_))));
  }
  assert!(!kv.state.fail_delete_range_once.get());
  assert_eq!(kv.state.fail_commit_once_on_table.get(), None);
  drop(plane);

  // A single queue step must skip the blocked parent and finish the child
  // without any explicit finish call, including when its shard is already gone.
  let cold = TenantPlane::new(kv.clone())?;
  assert_eq!(
    cold.load_tenant_uncached(child).await?.is_none(),
    fail_receipt
  );
  assert_eq!(task_target(&cold, child_token).await?, Some(child.get()));
  assert!(cold.retire_step_with_hub(&EngineHub::empty()).await?);
  assert!(cold.load_tenant_uncached(child).await?.is_none());
  assert_eq!(task_target(&cold, child_token).await?, None);
  assert!(cold.load_tenant_uncached(parent).await?.is_some());
  assert_eq!(task_target(&cold, parent_token).await?, Some(parent.get()));

  let next = TenantPlane::new(kv)?;
  assert!(next.retire_step_with_hub(&EngineHub::empty()).await?);
  assert!(next.load_tenant_uncached(parent).await?.is_none());
  assert_eq!(task_target(&next, parent_token).await?, None);
  assert!(!next.retire_step_with_hub(&EngineHub::empty()).await?);
  next.finish_tenant_destroy(child, child_token, None).await?;
  next
    .finish_tenant_destroy(parent, parent_token, None)
    .await?;
  assert!(!next.retire_step_with_hub(&EngineHub::empty()).await?);
  Ok((parent_token, child_token))
}

#[test]
fn if230_queue_skips_parent_after_child_range_failure() -> TestResult {
  let (parent_token, child_token) = block_on(Box::pin(verify_recover_parent_first(false)))?;
  assert!(parent_token < child_token);
  Ok(())
}

#[test]
fn if230_queue_skips_parent_until_missing_child_receipt_commits() -> TestResult {
  let (parent_token, child_token) = block_on(Box::pin(verify_recover_parent_first(true)))?;
  assert!(parent_token < child_token);
  Ok(())
}
