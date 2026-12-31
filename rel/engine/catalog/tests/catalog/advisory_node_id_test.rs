//! 64-bit node identity of durable advisory lease owners.

use anydb_base::{NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, Error, LockMode, LockReq, NodeLease,
  Result, advisory_owner_raw, node_lease_key,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use hio::MockRuntime;

fn catalog(cluster: &MockKvCluster) -> Result<Catalog<ScopedMemKvStore>> {
  Catalog::new(cluster.scoped_by_name("anydb")?)
}

#[test]
fn a_node_above_u32_max_keeps_its_advisory_lease_while_its_heartbeat_is_live() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let holder_catalog = catalog(&cluster)?;
    let big_node = NodeId::new(u64::MAX).ok_or(Error::CorruptValue)?;
    let big_owner = advisory_owner_raw(big_node, 0);
    let org_id = 1_u64;
    let db_id = 2_u64;
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 0xFFFF_FFFF_0000_0001);
    let budget = TimeoutBudget::empty();

    let now_ms = holder_catalog
      .backend()
      .begin(None)
      .await?
      .start_ts()
      .physical_ms;
    holder_catalog
      .put_raw(
        &node_lease_key(big_node.get()),
        &NodeLease {
          node_id: big_node,
          owner_id: big_owner,
          expire_ts_ms: now_ms.saturating_add(60_000),
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        budget,
      )
      .await?;

    let holder = AdvisoryLockManager::new(catalog(&cluster)?, big_node, big_owner, 60_000);
    assert!(
      holder
        .try_acquire(
          LockReq::new(org_id, db_id, id, LockMode::Session, 1),
          budget
        )
        .await?
    );

    let other_node = NodeId::new(9).ok_or(Error::CorruptValue)?;
    let other = AdvisoryLockManager::new(
      catalog(&cluster)?,
      other_node,
      advisory_owner_raw(other_node, 0),
      60_000,
    );
    assert_eq!(
      other.sweep_expired_holder(budget).await?,
      0,
      "a 64-bit holder with a live heartbeat must not be reclaimed"
    );
    let held = holder_catalog
      .get_advisory_lock(org_id, db_id, id, budget)
      .await?
      .ok_or(Error::CorruptValue)?;
    assert_eq!(
      (held.owner_id, held.kind, held.lock_id),
      (holder.owner_id(), id.kind, id.value)
    );

    holder_catalog
      .release_node_lease(big_node.get(), big_owner, budget)
      .await?;
    assert_eq!(
      other.sweep_expired_holder(budget).await?,
      1,
      "the same owner is reclaimed once the node heartbeat is gone"
    );
    assert!(
      holder_catalog
        .get_advisory_lock(org_id, db_id, id, budget)
        .await?
        .is_none()
    );
    Ok(())
  }))
}
