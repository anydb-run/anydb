//! Lease-backed local F1 validation, multi-mode advisory locks, chunked drops.

use std::{cell::Cell, error};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, SchemaId, TableId, TenantId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, AdvisoryLockManager, Catalog, CatalogInvalidation,
  DatabaseMeta, Error, LockMode, LockReq, LockWake, NodeLease, SchemaFence, SchemaValidator,
  view_key,
};
use anydb_kv::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockCluster) -> Result<Catalog<MockTiKvClient>, Box<dyn error::Error>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
}

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn fence(version: u64) -> SchemaFence {
  SchemaFence {
    tenant_id: TenantId::new(1),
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
  assert!(validator.check(&fence(0), 10).is_err());

  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_schema_ver: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  assert_eq!(validator.applied_ver(), 5);
  assert!(validator.check(&fence(5), 10).is_ok());
  assert!(validator.check(&fence(6), 10).is_err());

  validator.apply_ver(6);
  assert!(validator.check(&fence(6), 10).is_ok());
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
  assert!(validator.check(&fence(6), 100).is_err());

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
fn schema_validator_rejects_a_version_below_the_epoch_floor() -> TestResult {
  let node_id = NodeId::new(1).ok_or("non-zero")?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 100,
    applied_schema_ver: 5,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  validator.apply_invalidation(CatalogInvalidation::All { new_epoch: 6 });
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

/// Wake implementation that frees the conflicting lock on the first wait.
struct ReleaseWake {
  catalog: Catalog<MockTiKvClient>,
  tenant_id: u64,
  db_id: u64,
  id: AdvisoryLockId,
  call_cnt: Cell<u32>,
}

impl LockWake for ReleaseWake {
  async fn wait_for_change(&self) -> bool {
    self.call_cnt.set(self.call_cnt.get().saturating_add(1));
    let _ = self
      .catalog
      .delete_advisory_lock(self.tenant_id, self.db_id, self.id, TimeoutBudget::empty())
      .await;
    true
  }
}

#[test]
fn advisory_manager_waits_for_a_change_instead_of_polling() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let holder = catalog(&cluster)?;
    let tenant_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 99);
    let holder_owner = owner(3);
    let holder_node = NodeId::new(3).ok_or("non-zero")?;
    holder
      .acquire_node_lease(
        NodeLease {
          node_id: holder_node,
          owner_id: holder_owner,
          expire_ts_ms: 0,
          applied_schema_ver: 0,
          oldest_active_start_ts: 0,
        },
        60_000,
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(
      holder
        .acquire_advisory_lock(
          tenant_id,
          db_id,
          AdvisoryLock {
            owner_id: holder_owner,
            expire_ts_ms: 0,
            kind: id.kind,
            lock_id: id.value,
          },
          60_000,
          TimeoutBudget::empty(),
        )
        .await?
        .is_some()
    );

    let manager_node = NodeId::new(4).ok_or("non-zero")?;
    let manager = AdvisoryLockManager::new(catalog(&cluster)?, manager_node, owner(4), 60_000);
    let wake = ReleaseWake {
      catalog: catalog(&cluster)?,
      tenant_id,
      db_id,
      id,
      call_cnt: Cell::new(0),
    };
    assert!(
      manager
        .acquire_blocking(
          LockReq::new(tenant_id, db_id, id, LockMode::Session, 1),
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
  })?;
  Ok(())
}

#[test]
fn advisory_manager_reclaims_a_dead_holder() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let holder = catalog(&cluster)?;
    let tenant_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Pair, 17);
    let dead_owner = owner(5);
    let dead_node = NodeId::new(5).ok_or("non-zero")?;
    // A crash leaves both rows behind: a live lock and an expired heartbeat.
    holder
      .put_raw(
        &anydb_catalog::node_lease_key(dead_node.get()),
        &NodeLease {
          node_id: dead_node,
          owner_id: dead_owner,
          expire_ts_ms: 0,
          applied_schema_ver: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    holder
      .acquire_advisory_lock(
        tenant_id,
        db_id,
        AdvisoryLock {
          owner_id: dead_owner,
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
        .get_advisory_lock(tenant_id, db_id, id, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn advisory_manager_covers_named_and_user_modes() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let manager = AdvisoryLockManager::new(
      catalog(&cluster)?,
      NodeId::new(8).ok_or("non-zero")?,
      owner(8),
      60_000,
    );
    let named = AdvisoryLockManager::<MockTiKvClient>::named_id("queue:report");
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
  })?;
  Ok(())
}

#[test]
fn delete_database_chunks_a_large_namespace() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let db = DatabaseId::new(2);
    let pair_li: Vec<_> = (0..700_u64)
      .map(|idx| (view_key(1, 2, 3, idx + 1), b"v".to_vec()))
      .collect();
    catalog.put_raw_li(&pair_li, TimeoutBudget::empty()).await?;
    catalog
      .register_database(
        TenantId::new(1),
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
      .delete_database(TenantId::new(1), db, TimeoutBudget::empty())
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
  })?;
  Ok(())
}

#[test]
fn per_database_schema_versions_are_isolated() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let tenant = TenantId::new(1);
    let ver_a = anydb_catalog::SchemaVer {
      version: 3,
      updated_ts_ms: 10,
    };
    let ver_b = anydb_catalog::SchemaVer {
      version: 9,
      updated_ts_ms: 20,
    };
    catalog
      .put_schema_ver(tenant, DatabaseId::new(2), ver_a, TimeoutBudget::empty())
      .await?;
    catalog
      .put_schema_ver(tenant, DatabaseId::new(3), ver_b, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      catalog
        .get_schema_ver(tenant, DatabaseId::new(2), TimeoutBudget::empty())
        .await?,
      Some(ver_a)
    );
    assert_eq!(
      catalog
        .get_schema_ver(tenant, DatabaseId::new(3), TimeoutBudget::empty())
        .await?,
      Some(ver_b)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
