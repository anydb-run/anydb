//! Bijective exact-name advisory lock isolation under `AdvisoryKind::Named`.

use anydb_base::{NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, Error, LockMode, LockReq, Result,
  advisory_owner_raw,
};
use anydb_mock_kv::spi::MockKvCluster;
use hio::MockRuntime;

#[test]
fn named_advisory_locks_never_collide_with_big_hash64_or_distinct_names() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cat = Catalog::new(cluster.scoped_by_name("anydb")?)?;
    let node_id = NodeId::new(7).ok_or(Error::CorruptValue)?;
    let owner = advisory_owner_raw(node_id, 1);
    let manager = AdvisoryLockManager::new(cat, node_id, owner, 60_000);
    let budget = TimeoutBudget::empty();

    assert!(
      manager
        .try_acquire_named(1, 2, "queue:report", 11, false, budget)
        .await?
    );
    let big_collision_probe =
      AdvisoryLockId::new(AdvisoryKind::Big, ihash::hash64(b"queue:report"));
    assert!(
      manager
        .try_acquire(
          LockReq::new(1, 2, big_collision_probe, LockMode::User, 12),
          budget
        )
        .await?
    );
    assert!(
      manager
        .try_acquire_named(1, 2, "queue:report2", 13, false, budget)
        .await?
    );
    assert_eq!(manager.held_cnt(), 3);
    assert!(
      manager
        .release_named(1, 2, "queue:report", 11, false, budget)
        .await?
    );
    assert!(
      manager
        .release_named(1, 2, "queue:report2", 13, false, budget)
        .await?
    );
    manager.release_transaction(1, 2, 12, budget).await?;
    assert_eq!(manager.held_cnt(), 0);
    Ok::<(), Error>(())
  }))
}
