//! Lease state machine consistency tests across lease kinds.

use std::error;

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, LeaseOwnerKind, NodeLease, SubLease,
};
use anydb_mock_kv::spi::MockKvCluster;
use hio::MockRuntime;

use super::{TestResult, catalog};

#[test]
fn r9k5c_lease_state_machine_consistent_across_kinds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let ttl_ms = 60_000;

    let gc = catalog
      .acquire_gc_lease(9, owner_a, 5, ttl_ms, budget)
      .await?
      .ok_or("gc lease must be acquired")?;
    assert_eq!(gc.lease_epoch, 5);
    assert!(
      catalog
        .acquire_gc_lease(9, owner_b, 6, ttl_ms, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .renew_gc_lease(9, owner_b, gc.lease_epoch, ttl_ms, budget)
        .await?
        .is_none()
    );
    assert!(
      catalog
        .renew_gc_lease(9, owner_a, gc.lease_epoch + 1, ttl_ms, budget)
        .await?
        .is_none()
    );
    let gc_next = catalog
      .renew_gc_lease(9, owner_a, gc.lease_epoch, ttl_ms, budget)
      .await?
      .ok_or("gc lease must renew")?;
    assert_eq!(gc_next.lease_epoch, gc.lease_epoch);
    assert!(
      !catalog
        .release_gc_lease(9, owner_b, gc.lease_epoch, budget)
        .await?
    );
    assert!(
      !catalog
        .release_gc_lease(9, owner_a, gc.lease_epoch + 1, budget)
        .await?
    );
    assert!(
      catalog
        .release_gc_lease(9, owner_a, gc.lease_epoch, budget)
        .await?
    );
    assert!(catalog.get_gc_lease(9, budget).await?.is_none());

    let node_id = NodeId::new(7).ok_or("node id")?;
    let node_template = NodeLease {
      node_id,
      owner_id: owner_a,
      expire_ts_ms: 0,
      applied_control_ts: 1,
      oldest_active_start_ts: 2,
    };
    let node = catalog
      .acquire_node_lease(node_template, ttl_ms, budget)
      .await?
      .ok_or("node lease must be acquired")?;
    assert_eq!(node.applied_control_ts, 1);
    assert!(
      catalog
        .acquire_node_lease(
          NodeLease {
            owner_id: owner_b,
            ..node_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let node_next = catalog
      .renew_node_lease(
        NodeLease {
          owner_id: owner_a,
          applied_control_ts: 3,
          oldest_active_start_ts: 4,
          ..node_template
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("node lease must renew")?;
    assert_eq!(node_next.applied_control_ts, 3);
    assert_eq!(node_next.oldest_active_start_ts, 4);
    assert!(!catalog.release_node_lease(7, owner_b, budget).await?);
    assert!(catalog.release_node_lease(7, owner_a, budget).await?);
    assert!(catalog.get_node_lease(7, budget).await?.is_none());

    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);
    let advisory_template = AdvisoryLock {
      owner_id: owner_a,
      owner_kind: LeaseOwnerKind::Opaque,
      expire_ts_ms: 0,
      kind: id.kind,
      lock_id: id.value,
    };
    let advisory = catalog
      .acquire_advisory_lock(1, 2, advisory_template, ttl_ms, budget)
      .await?
      .ok_or("advisory lock must be acquired")?;
    assert_eq!(advisory.id(), id);
    assert!(
      catalog
        .acquire_advisory_lock(
          1,
          2,
          AdvisoryLock {
            owner_id: owner_b,
            ..advisory_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let advisory_next = catalog
      .renew_advisory_lock(1, 2, advisory_template, ttl_ms, budget)
      .await?
      .ok_or("advisory lock must renew")?;
    assert_eq!(advisory_next.id(), id);
    assert!(
      !catalog
        .release_advisory_lock(1, 2, id, owner_b, budget)
        .await?
    );
    assert!(
      catalog
        .release_advisory_lock(1, 2, id, owner_a, budget)
        .await?
    );
    assert!(catalog.get_advisory_lock(1, 2, id, budget).await?.is_none());

    let sub_template = SubLease {
      owner_id: owner_a,
      expire_ts_ms: 0,
      slot_id: 5,
    };
    let sub = catalog
      .acquire_sub_lease(1, 2, sub_template, ttl_ms, budget)
      .await?
      .ok_or("sub lease must be acquired")?;
    assert_eq!(sub.slot_id, 5);
    assert!(
      catalog
        .acquire_sub_lease(
          1,
          2,
          SubLease {
            owner_id: owner_b,
            ..sub_template
          },
          ttl_ms,
          budget
        )
        .await?
        .is_none()
    );
    let sub_next = catalog
      .renew_sub_lease(1, 2, sub_template, ttl_ms, budget)
      .await?
      .ok_or("sub lease must renew")?;
    assert_eq!(sub_next.slot_id, 5);
    assert!(!catalog.release_sub_lease(1, 2, 5, owner_b, budget).await?);
    assert!(catalog.release_sub_lease(1, 2, 5, owner_a, budget).await?);
    assert!(catalog.get_sub_lease(1, 2, 5, budget).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn shared_advisory_holders_coexist_and_block_exclusive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let owner_c = LeaseOwnerId::new([3; 16]);
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    let template = |owner_id| AdvisoryLock {
      owner_id,
      owner_kind: LeaseOwnerKind::Node,
      expire_ts_ms: 0,
      kind: id.kind,
      lock_id: id.value,
    };
    let held_a = catalog
      .acquire_advisory_holder((1, 2), template(owner_a), true, 60_000, budget)
      .await?
      .ok_or("shared holder a must acquire")?;
    assert_eq!(
      (
        held_a.owner_id,
        held_a.owner_kind,
        held_a.kind,
        held_a.lock_id
      ),
      (owner_a, LeaseOwnerKind::Node, id.kind, id.value)
    );
    let held_b = catalog
      .acquire_advisory_holder((1, 2), template(owner_b), true, 60_000, budget)
      .await?
      .ok_or("shared holder b must acquire")?;
    assert_eq!(
      (
        held_b.owner_id,
        held_b.owner_kind,
        held_b.kind,
        held_b.lock_id
      ),
      (owner_b, LeaseOwnerKind::Node, id.kind, id.value)
    );
    assert!(
      catalog
        .acquire_advisory_holder((1, 2), template(owner_c), false, 60_000, budget)
        .await?
        .is_none(),
      "a shared holder must block a cross-owner exclusive acquire"
    );
    let holder_li = catalog.list_advisory_holder_li(1, 2, id, budget).await?;
    assert_eq!(holder_li.len(), 2);
    assert!(holder_li.iter().all(|(_, shared, _)| *shared));
    assert!(
      catalog
        .release_advisory_holder((1, 2, id), owner_a, true, budget)
        .await?
    );
    assert!(
      catalog
        .release_advisory_holder((1, 2, id), owner_b, true, budget)
        .await?
    );
    let held_c = catalog
      .acquire_advisory_holder((1, 2), template(owner_c), false, 60_000, budget)
      .await?
      .ok_or("exclusive holder c must acquire once shared holders release")?;
    assert_eq!(
      (
        held_c.owner_id,
        held_c.owner_kind,
        held_c.kind,
        held_c.lock_id
      ),
      (owner_c, LeaseOwnerKind::Node, id.kind, id.value)
    );
    assert!(
      catalog
        .release_advisory_holder((1, 2, id), owner_c, false, budget)
        .await?
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ssi_safe_point_requires_current_gc_lease_owner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);
    let lease_a = catalog
      .acquire_gc_lease(11, owner_a, 1, 60_000, budget)
      .await?
      .ok_or("lease a")?;
    assert_eq!(
      catalog
        .publish_ssi_safe_point(11, owner_a, lease_a.lease_epoch, 50, budget)
        .await?,
      Some(50)
    );
    let stale_lease_key = anydb_catalog::gc_lease_key(11);
    let stale_raw = catalog
      .get_raw(&stale_lease_key, budget)
      .await?
      .ok_or("lease row")?;
    let lease_value = anydb_catalog::GcLease::decode(&stale_raw)?;
    let takeover = anydb_catalog::GcLease {
      owner_id: owner_b,
      lease_epoch: lease_value.lease_epoch.saturating_add(1),
      expire_ts_ms: u64::MAX,
    };
    catalog
      .put_raw(&stale_lease_key, &takeover.encode(), budget)
      .await?;
    assert!(
      catalog
        .publish_ssi_safe_point(11, owner_a, lease_a.lease_epoch, 100, budget)
        .await?
        .is_none()
    );
    assert_eq!(catalog.get_ssi_safe_point(11, budget).await?, 50);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
