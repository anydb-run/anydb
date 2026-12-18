//! Expired leases must not be revived by the original holder.

use std::error;

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, Catalog, DdlLease, NodeLease, SubLease,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockCluster) -> Result<Catalog<MockTiKvClient>, Box<dyn error::Error>> {
  Ok(Catalog::new(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))?)
}

#[test]
fn r9k5a_expired_lease_renew_never_revives() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner = LeaseOwnerId::new([1; 16]);
    let ttl_ms = 1;

    let gc = catalog
      .acquire_gc_lease(9, owner, 5, ttl_ms, budget)
      .await?
      .ok_or("gc lease must be acquired")?;
    let node = catalog
      .acquire_node_lease(
        NodeLease {
          node_id: NodeId::new(7).ok_or("node id")?,
          owner_id: owner,
          expire_ts_ms: 0,
          applied_schema_ver: 1,
          oldest_active_start_ts: 2,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("node lease must be acquired")?;
    let ddl = catalog
      .acquire_ddl_shard_lease(
        3,
        DdlLease {
          owner_id: owner,
          lease_epoch: 0,
          expire_ts_ms: 0,
          job_id: 11,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("ddl lease must be acquired")?;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);
    let advisory = catalog
      .acquire_advisory_lock(
        1,
        2,
        AdvisoryLock {
          owner_id: owner,
          expire_ts_ms: 0,
          kind: id.kind,
          lock_id: id.value,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("advisory lock must be acquired")?;
    let sub = catalog
      .acquire_sub_lease(
        1,
        2,
        SubLease {
          owner_id: owner,
          expire_ts_ms: 0,
          slot_id: 5,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("sub lease must be acquired")?;

    cluster.advance_physical_ms(2);

    assert!(
      catalog
        .renew_gc_lease(9, owner, gc.lease_epoch, 60_000, budget)
        .await?
        .is_none(),
      "expired gc lease must be lost"
    );
    assert!(
      catalog
        .renew_node_lease(
          NodeLease {
            node_id: node.node_id,
            owner_id: owner,
            expire_ts_ms: 0,
            applied_schema_ver: 1,
            oldest_active_start_ts: 2,
          },
          60_000,
          budget,
        )
        .await?
        .is_none(),
      "expired node lease must be lost"
    );
    assert!(
      catalog
        .renew_ddl_shard_lease(
          3,
          DdlLease {
            owner_id: owner,
            lease_epoch: ddl.lease_epoch,
            expire_ts_ms: 0,
            job_id: 11,
          },
          60_000,
          budget,
        )
        .await?
        .is_none(),
      "expired ddl lease must be lost"
    );
    assert!(
      catalog
        .renew_advisory_lock(
          1,
          2,
          AdvisoryLock {
            owner_id: owner,
            expire_ts_ms: 0,
            kind: id.kind,
            lock_id: id.value,
          },
          60_000,
          budget,
        )
        .await?
        .is_none(),
      "expired advisory lock must be lost"
    );
    assert!(
      catalog
        .renew_sub_lease(
          1,
          2,
          SubLease {
            owner_id: owner,
            expire_ts_ms: 0,
            slot_id: 5,
          },
          60_000,
          budget,
        )
        .await?
        .is_none(),
      "expired sub lease must be lost"
    );

    // A rejected renewal must leave the expired row untouched.
    assert_eq!(catalog.get_gc_lease(9, budget).await?, Some(gc));
    assert_eq!(catalog.get_node_lease(7, budget).await?, Some(node));
    assert_eq!(
      catalog.get_ddl_shard_lease(3, budget).await?,
      Some(ddl)
    );
    assert_eq!(
      catalog.get_advisory_lock(1, 2, id, budget).await?,
      Some(advisory)
    );
    assert_eq!(catalog.get_sub_lease(1, 2, 5, budget).await?, Some(sub));
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn r9k5a_live_lease_renew_and_release_still_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let owner = LeaseOwnerId::new([2; 16]);
    let ttl_ms = 60_000;

    let gc = catalog
      .acquire_gc_lease(9, owner, 5, ttl_ms, budget)
      .await?
      .ok_or("gc lease must be acquired")?;
    let renewed = catalog
      .renew_gc_lease(9, owner, gc.lease_epoch, ttl_ms, budget)
      .await?
      .ok_or("live gc lease must renew")?;
    assert!(catalog
      .release_gc_lease(9, owner, renewed.lease_epoch, budget)
      .await?);

    let node = catalog
      .acquire_node_lease(
        NodeLease {
          node_id: NodeId::new(7).ok_or("node id")?,
          owner_id: owner,
          expire_ts_ms: 0,
          applied_schema_ver: 1,
          oldest_active_start_ts: 2,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("node lease must be acquired")?;
    assert!(
      catalog
        .renew_node_lease(
          NodeLease {
            node_id: node.node_id,
            owner_id: owner,
            expire_ts_ms: 0,
            applied_schema_ver: 1,
            oldest_active_start_ts: 2,
          },
          ttl_ms,
          budget,
        )
        .await?
        .is_some()
    );
    assert!(
      catalog
        .release_node_lease(7, owner, budget)
        .await?
    );

    let ddl = catalog
      .acquire_ddl_shard_lease(
        3,
        DdlLease {
          owner_id: owner,
          lease_epoch: 0,
          expire_ts_ms: 0,
          job_id: 11,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("ddl lease must be acquired")?;
    assert!(
      catalog
        .renew_ddl_shard_lease(
          3,
          DdlLease {
            owner_id: owner,
            lease_epoch: ddl.lease_epoch,
            expire_ts_ms: 0,
            job_id: 11,
          },
          ttl_ms,
          budget,
        )
        .await?
        .is_some()
    );
    assert!(
      catalog
        .release_ddl_shard_lease(3, owner, ddl.lease_epoch, budget)
        .await?
    );

    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);
    catalog
      .acquire_advisory_lock(
        1,
        2,
        AdvisoryLock {
          owner_id: owner,
          expire_ts_ms: 0,
          kind: id.kind,
          lock_id: id.value,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("advisory lock must be acquired")?;
    assert!(
      catalog
        .renew_advisory_lock(
          1,
          2,
          AdvisoryLock {
            owner_id: owner,
            expire_ts_ms: 0,
            kind: id.kind,
            lock_id: id.value,
          },
          ttl_ms,
          budget,
        )
        .await?
        .is_some()
    );
    assert!(
      catalog
        .release_advisory_lock(1, 2, id, owner, budget)
        .await?
    );

    catalog
      .acquire_sub_lease(
        1,
        2,
        SubLease {
          owner_id: owner,
          expire_ts_ms: 0,
          slot_id: 5,
        },
        ttl_ms,
        budget,
      )
      .await?
      .ok_or("sub lease must be acquired")?;
    assert!(
      catalog
        .renew_sub_lease(
          1,
          2,
          SubLease {
            owner_id: owner,
            expire_ts_ms: 0,
            slot_id: 5,
          },
          ttl_ms,
          budget,
        )
        .await?
        .is_some()
    );
    assert!(
      catalog
        .release_sub_lease(1, 2, 5, owner, budget)
        .await?
    );

    Ok::<(), Box<dyn error::Error>>(())
  })
}
