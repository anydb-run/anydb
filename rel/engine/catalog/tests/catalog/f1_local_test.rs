//! Lease-backed local F1 validation, multi-mode advisory locks, chunked drops.

use std::{cell::Cell, error};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, AdvisoryLockManager, Catalog, CatalogInvalidation,
  DatabaseMeta, Error, LeaseOwnerKind, LockMode, LockReq, LockWake, NodeLease, SchemaFence,
  SchemaValidator, advisory_owner_raw, node_lease_key, schema_ver_key, view_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockKvCluster) -> Result<Catalog<ScopedMemKvStore>, Box<dyn error::Error>> {
  Ok(Catalog::new(cluster.scoped_by_name("anydb")?)?)
}

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn fence(version: u64) -> SchemaFence {
  SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    version,
  }
}

#[test]
fn schema_validator_is_local_and_lease_backed() -> TestResult {
  let node_id = NodeId::new(7).ok_or("non-zero")?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  // No heartbeat yet: the local proof is invalid.
  assert!(matches!(
    validator.check(&fence(0), 10),
    Err(Error::SchemaLeaseExpired { node_id: id }) if id == node_id.get()
  ));

  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_control_ts: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  assert_eq!(validator.applied_ver(), 5);
  // The node-wide applied version is a per-database watermark and cannot prove
  // an individual table descriptor, so an unproven fence falls back.
  assert!(matches!(
    validator.check(&fence(5), 10),
    Err(Error::SchemaFence { .. })
  ));
  assert!(validator.record_table_verified(me, &fence(5), 10, 100));
  validator.check(&fence(5), 10)?;
  assert!(matches!(
    validator.check(&fence(6), 10),
    Err(Error::SchemaFence {
      expected: 6,
      actual: 5,
      ..
    })
  ));

  validator.apply_ver(6);
  assert!(matches!(
    validator.check(&fence(6), 10),
    Err(Error::SchemaFence {
      expected: 6,
      actual: 5,
      ..
    })
  ));
  assert!(validator.record_table_verified(me, &fence(6), 10, 100));
  validator.check(&fence(6), 10)?;
  // A stale plan is rejected just like an ahead plan.
  assert!(matches!(
    validator.check(&fence(5), 10),
    Err(Error::SchemaFence {
      expected: 5,
      actual: 6,
      ..
    })
  ));

  // The lease expiry alone invalidates the local proof.
  assert!(matches!(
    validator.check(&fence(6), 100),
    Err(Error::SchemaLeaseExpired { node_id: id }) if id == node_id.get()
  ));

  // A heartbeat of another incarnation never raises this validator.
  let other = NodeLease {
    owner_id: owner(9),
    ..lease
  };
  assert!(!validator.observe_lease(&other, 10));
  Ok(())
}

#[test]
fn schema_validator_accepts_cdc_version_fence() -> TestResult {
  let node_id = NodeId::new(1).ok_or("non-zero")?;
  let validator = SchemaValidator::new(node_id, owner(1));
  validator.apply_invalidation(CatalogInvalidation::All { new_epoch: 41 });
  assert_eq!(validator.epoch_floor(), 41);
  validator.apply_invalidation(CatalogInvalidation::database(1, 2));
  assert_eq!(validator.epoch_floor(), 42);
  Ok(())
}

#[test]
fn targeted_invalidation_evicts_only_matching_proofs() -> TestResult {
  let node_id = NodeId::new(11).ok_or("non-zero")?;
  let me = owner(11);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_control_ts: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  let base = fence(5);
  let same_schema = SchemaFence {
    table_id: TableId::new(5),
    ..base
  };
  let same_db = SchemaFence {
    schema_id: SchemaId::new(6),
    ..base
  };
  let same_org = SchemaFence {
    db_id: DatabaseId::new(9),
    ..base
  };
  let other_org = SchemaFence {
    org_id: OrgId::new(7),
    ..base
  };
  let all_li = [base, same_schema, same_db, same_org, other_org];
  let record_all = || {
    for fence in &all_li {
      assert!(validator.record_table_verified(me, fence, 10, 100));
    }
  };
  let assert_fresh = |fence_li: &[SchemaFence], fresh: bool| {
    for fence in fence_li {
      if fresh {
        assert!(matches!(validator.check(fence, 10), Ok(())));
      } else {
        assert!(matches!(
          validator.check(fence, 10),
          Err(Error::SchemaFence { expected: 5, .. })
        ));
      }
    }
  };

  record_all();
  validator.apply_invalidation(CatalogInvalidation::org(1));
  assert_fresh(&all_li[..4], false);
  assert_fresh(&all_li[4..], true);

  record_all();
  validator.apply_invalidation(CatalogInvalidation::database(1, 2));
  assert_fresh(&all_li[..3], false);
  assert_fresh(&all_li[3..], true);

  record_all();
  validator.apply_invalidation(CatalogInvalidation::schema(1, 2, 3));
  assert_fresh(&all_li[..2], false);
  assert_fresh(&all_li[2..], true);
  Ok(())
}

#[test]
fn schema_validator_rejects_a_version_below_the_epoch_floor() -> TestResult {
  let node_id = NodeId::new(1).ok_or("non-zero")?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_control_ts: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  validator.apply_invalidation(CatalogInvalidation::All { new_epoch: 6 });
  // A full invalidation drops the lease proof entirely.
  assert!(matches!(
    validator.check(&fence(5), 10),
    Err(Error::SchemaLeaseExpired { node_id: 1 })
  ));
  // A fresh heartbeat restores the proof but never lowers the epoch floor.
  assert!(validator.observe_lease(&lease, 10));
  assert!(matches!(
    validator.check(&fence(5), 10),
    Err(Error::SchemaFence {
      expected: 5,
      actual: 6,
      ..
    })
  ));
  Ok(())
}

#[test]
fn full_invalidation_expires_the_lease_until_a_heartbeat() -> TestResult {
  let node_id = NodeId::new(3).ok_or("non-zero")?;
  let me = owner(2);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_control_ts: 7,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  assert!(validator.record_table_verified(me, &fence(7), 10, 100));
  validator.check(&fence(7), 10)?;

  validator.apply_invalidation(CatalogInvalidation::All { new_epoch: 8 });
  assert_eq!(validator.epoch_floor(), 8);
  assert!(!validator.lease_live(10));
  assert!(matches!(
    validator.check(&fence(7), 10),
    Err(Error::SchemaLeaseExpired { .. })
  ));

  assert!(validator.observe_lease(&lease, 10));
  assert!(matches!(
    validator.check(&fence(7), 10),
    Err(Error::SchemaFence {
      expected: 7,
      actual: 8,
      ..
    })
  ));
  Ok(())
}

#[test]
fn table_proof_never_extends_the_lease() -> TestResult {
  let node_id = NodeId::new(4).ok_or("non-zero")?;
  let me = owner(4);
  let validator = SchemaValidator::new(node_id, me);
  // A proof recorded without a live heartbeat is rejected outright.
  assert!(!validator.record_table_verified(me, &fence(5), 10, 5_000));

  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_control_ts: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  assert!(validator.record_table_verified(me, &fence(5), 10, 5_000));
  validator.check(&fence(5), 99)?;
  // The caller-supplied TTL must not widen the heartbeat's expiry.
  assert!(matches!(
    validator.check(&fence(5), 100),
    Err(Error::SchemaLeaseExpired { .. })
  ));
  Ok(())
}

/// Wake implementation that frees the conflicting lock on the first wait.
struct ReleaseWake {
  catalog: Catalog<ScopedMemKvStore>,
  org_id: u64,
  db_id: u64,
  id: AdvisoryLockId,
  call_cnt: Cell<u32>,
}

impl LockWake for ReleaseWake {
  async fn wait_for_change(&self) -> bool {
    self.call_cnt.set(self.call_cnt.get().saturating_add(1));
    let _ = self
      .catalog
      .delete_advisory_lock(self.org_id, self.db_id, self.id, TimeoutBudget::empty())
      .await;
    true
  }
}

#[test]
fn advisory_manager_waits_for_a_change_instead_of_polling() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let holder = catalog(&cluster)?;
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 99);
    let holder_node = NodeId::new(3).ok_or("non-zero")?;
    // Lease owners encode the node id in bytes 0..4, which is the only way a
    // point lookup of SYS_NODE_LEASE can validate a conflicting owner.
    let mut holder_raw = [0_u8; 16];
    holder_raw[..4].copy_from_slice(&3_u32.to_be_bytes());
    let holder_owner = LeaseOwnerId::new(holder_raw);
    holder
      .acquire_node_lease(
        NodeLease {
          node_id: holder_node,
          owner_id: holder_owner,
          expire_ts_ms: 0,
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?;
    let held = holder
      .acquire_advisory_lock(
        org_id,
        db_id,
        AdvisoryLock {
          owner_id: holder_owner,
          owner_kind: LeaseOwnerKind::Opaque,
          expire_ts_ms: 0,
          kind: id.kind,
          lock_id: id.value,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("advisory lock must be acquired")?;
    assert_eq!(
      (held.owner_id, held.owner_kind, held.kind, held.lock_id),
      (holder_owner, LeaseOwnerKind::Opaque, id.kind, id.value)
    );
    assert!(held.expire_ts_ms > 0);

    let manager_node = NodeId::new(4).ok_or("non-zero")?;
    let manager = AdvisoryLockManager::new(catalog(&cluster)?, manager_node, owner(4), 60_000);
    let wake = ReleaseWake {
      catalog: catalog(&cluster)?,
      org_id,
      db_id,
      id,
      call_cnt: Cell::new(0),
    };
    assert!(
      manager
        .acquire_blocking(
          LockReq::new(org_id, db_id, id, LockMode::Session, 1),
          &wake,
          TimeoutBudget::empty()
        )
        .await?
    );
    assert_eq!(
      wake.call_cnt.get(),
      1,
      "the waiter must be woken exactly once"
    );
    assert_eq!(manager.held_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn advisory_manager_reclaims_a_dead_holder() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let holder = catalog(&cluster)?;
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Pair, 17);
    let dead_node = NodeId::new(5).ok_or("non-zero")?;
    let mut dead_raw = [0_u8; 16];
    dead_raw[..4].copy_from_slice(&5_u32.to_be_bytes());
    let dead_owner = LeaseOwnerId::new(dead_raw);
    // A crash leaves both rows behind: a live lock and an expired heartbeat.
    holder
      .put_raw(
        &anydb_catalog::node_lease_key(dead_node.get()),
        &NodeLease {
          node_id: dead_node,
          owner_id: dead_owner,
          expire_ts_ms: 0,
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    holder
      .acquire_advisory_lock(
        org_id,
        db_id,
        AdvisoryLock {
          owner_id: dead_owner,
          owner_kind: LeaseOwnerKind::Node,
          expire_ts_ms: 0,
          kind: id.kind,
          lock_id: id.value,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?;

    let manager_node = NodeId::new(6).ok_or("non-zero")?;
    let manager = AdvisoryLockManager::new(catalog(&cluster)?, manager_node, owner(6), 60_000);
    assert_eq!(
      manager.sweep_expired_holder(TimeoutBudget::empty()).await?,
      1
    );
    assert!(
      holder
        .get_advisory_lock(org_id, db_id, id, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn advisory_manager_covers_named_and_user_modes() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let manager = AdvisoryLockManager::new(
      catalog(&cluster)?,
      NodeId::new(8).ok_or("non-zero")?,
      owner(8),
      60_000,
    );
    let named = AdvisoryLockManager::<ScopedMemKvStore>::named_id("queue:report");
    assert!(
      manager
        .try_acquire(
          LockReq::new(1, 2, named, LockMode::Named, 11),
          TimeoutBudget::empty()
        )
        .await?
    );
    assert_eq!(manager.held_cnt(), 1);
    assert!(
      manager
        .release(
          LockReq::new(1, 2, named, LockMode::Named, 11),
          TimeoutBudget::empty()
        )
        .await?
    );
    assert_eq!(manager.held_cnt(), 0);

    let user = AdvisoryLockId::new(AdvisoryKind::Big, 77);
    assert!(
      manager
        .try_acquire(
          LockReq::new(1, 2, user, LockMode::User, 12),
          TimeoutBudget::empty()
        )
        .await?
    );
    manager
      .release_transaction(1, 2, 12, TimeoutBudget::empty())
      .await?;
    assert_eq!(manager.held_cnt(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn delete_database_chunks_a_large_namespace() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let db = DatabaseId::new(2);
    let pair_li: Vec<_> = (0..700_u64)
      .map(|idx| (view_key(1, 2, 3, idx + 1), b"v".to_vec()))
      .collect();
    catalog.put_raw_li(&pair_li, TimeoutBudget::empty()).await?;
    catalog
      .register_database(
        OrgId::new(1),
        &anydb_catalog::DatabaseMeta {
          pg_oid: anydb_catalog::FIRST_USER_OID,
          db_id: db,
          ..DatabaseMeta::default()
        },
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .delete_database(OrgId::new(1), db, TimeoutBudget::empty())
      .await?;
    for idx in 0..700_u64 {
      assert!(
        catalog
          .get_raw(&view_key(1, 2, 3, idx + 1), TimeoutBudget::empty())
          .await?
          .is_none()
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn per_database_schema_versions_are_isolated() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let org = OrgId::new(1);
    let ver_a = anydb_catalog::SchemaVer {
      version: 3,
      updated_ts_ms: 10,
    };
    let ver_b = anydb_catalog::SchemaVer {
      version: 9,
      updated_ts_ms: 20,
    };
    catalog
      .put_raw(
        &schema_ver_key(org.get(), DatabaseId::new(2).get()),
        &ver_a.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    catalog
      .put_raw(
        &schema_ver_key(org.get(), DatabaseId::new(3).get()),
        &ver_b.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      catalog
        .get_schema_ver(org, DatabaseId::new(2), TimeoutBudget::empty())
        .await?,
      Some(ver_a)
    );
    assert_eq!(
      catalog
        .get_schema_ver(org, DatabaseId::new(3), TimeoutBudget::empty())
        .await?,
      Some(ver_b)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn same_node_distinct_cores_exclude_advisory_locks_and_survive_sweep_until_node_lease_expires()
-> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let shared_catalog = catalog(&cluster)?;
    let node_id = NodeId::new(7).ok_or("non-zero")?;
    let mut node_owner_raw = [0_u8; 16];
    node_owner_raw[..4].copy_from_slice(&7_u32.to_be_bytes());
    let node_owner = LeaseOwnerId::new(node_owner_raw);

    let mut core1_raw = node_owner_raw;
    core1_raw[4..8].copy_from_slice(&1_u32.to_be_bytes());
    let mut core2_raw = node_owner_raw;
    core2_raw[4..8].copy_from_slice(&2_u32.to_be_bytes());

    let now_ms = shared_catalog
      .backend()
      .begin(None)
      .await?
      .start_ts()
      .physical_ms;
    let lease = NodeLease {
      node_id,
      owner_id: node_owner,
      expire_ts_ms: now_ms.saturating_add(60_000),
      applied_control_ts: 0,
      oldest_active_start_ts: 0,
    };
    shared_catalog
      .put_raw(
        &node_lease_key(node_id.get()),
        &lease.encode(),
        TimeoutBudget::empty(),
      )
      .await?;

    let mgr1 = AdvisoryLockManager::new(
      catalog(&cluster)?,
      node_id,
      LeaseOwnerId::new(core1_raw),
      60_000,
    );
    let mgr2 = AdvisoryLockManager::new(
      catalog(&cluster)?,
      node_id,
      LeaseOwnerId::new(core2_raw),
      60_000,
    );
    let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 99);
    assert!(
      mgr1
        .try_acquire(
          LockReq::new(1, 2, lock_id, LockMode::Session, 11),
          TimeoutBudget::empty()
        )
        .await?
    );
    assert!(
      !mgr2
        .try_acquire(
          LockReq::new(1, 2, lock_id, LockMode::Session, 22),
          TimeoutBudget::empty()
        )
        .await?
    );
    assert_eq!(mgr2.sweep_expired_holder(TimeoutBudget::empty()).await?, 0);
    let held = shared_catalog
      .get_advisory_lock(1, 2, lock_id, TimeoutBudget::empty())
      .await?
      .ok_or("live advisory lock must remain")?;
    assert_eq!(
      (held.owner_id, held.owner_kind, held.kind, held.lock_id),
      (
        mgr1.owner_id(),
        LeaseOwnerKind::Node,
        lock_id.kind,
        lock_id.value,
      )
    );

    shared_catalog
      .release_node_lease(node_id.get(), node_owner, TimeoutBudget::empty())
      .await?;
    assert_eq!(mgr2.sweep_expired_holder(TimeoutBudget::empty()).await?, 1);
    assert!(
      shared_catalog
        .get_advisory_lock(1, 2, lock_id, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn advisory_conflict_reclaims_live_lock_whose_node_heartbeat_is_dead() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let holder = catalog(&cluster)?;
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Pair, 23);
    let dead_node = NodeId::new(5).ok_or("non-zero")?;
    let mut dead_raw = [0_u8; 16];
    dead_raw[..4].copy_from_slice(&5_u32.to_be_bytes());
    let dead_owner = LeaseOwnerId::new(dead_raw);
    // The lock TTL is still live, but the node heartbeat already expired. A
    // conflicting acquisition must validate liveness lazily and take it over.
    holder
      .put_raw(
        &anydb_catalog::node_lease_key(dead_node.get()),
        &NodeLease {
          node_id: dead_node,
          owner_id: dead_owner,
          expire_ts_ms: 0,
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let held = holder
      .acquire_advisory_lock(
        org_id,
        db_id,
        AdvisoryLock {
          owner_id: dead_owner,
          owner_kind: LeaseOwnerKind::Node,
          expire_ts_ms: 0,
          kind: id.kind,
          lock_id: id.value,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("dead-node advisory lock must be acquired")?;
    assert_eq!(
      (held.owner_id, held.owner_kind, held.kind, held.lock_id),
      (dead_owner, LeaseOwnerKind::Node, id.kind, id.value)
    );

    let manager_node = NodeId::new(6).ok_or("non-zero")?;
    // The manager rewrites its durable owner so it carries the complete node
    // id while keeping the worker core the caller assigned.
    let manager_owner = advisory_owner_raw(manager_node, 6);
    let manager = AdvisoryLockManager::new(catalog(&cluster)?, manager_node, manager_owner, 60_000);
    assert!(
      manager
        .try_acquire(
          LockReq::new(org_id, db_id, id, LockMode::Session, 1),
          TimeoutBudget::empty()
        )
        .await?
    );
    let lock = holder
      .get_advisory_lock(org_id, db_id, id, TimeoutBudget::empty())
      .await?
      .expect("taken over");
    assert_eq!(lock.owner_id, manager_owner);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
