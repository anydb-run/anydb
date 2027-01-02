//! Bijective exact-name advisory lock isolation, lifecycle, quota, and expiry sweep under
//! `AdvisoryKind::Named`.

use anydb_base::{Error as BaseError, NodeId, TimeoutBudget};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, AdvisoryLockManager, Catalog, Error, LockMode, LockReq, NodeLease,
  Result, advisory_named_lock_key, advisory_owner_raw, node_lease_key,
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
        .try_acquire_named((1, 2), "queue:report", 11, false, budget)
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
        .try_acquire_named((1, 2), "queue:report2", 13, false, budget)
        .await?
    );
    assert_eq!(manager.held_cnt(), 3);
    assert!(
      manager
        .release_named((1, 2), "queue:report", 11, false, budget)
        .await?
    );
    assert!(
      manager
        .release_named((1, 2), "queue:report2", 13, false, budget)
        .await?
    );
    manager.release_transaction(1, 2, 12, budget).await?;
    assert_eq!(manager.held_cnt(), 0);
    Ok::<(), Error>(())
  }))
}

#[test]
fn named_advisory_sweep_reclaims_six_byte_and_variable_names_with_guard_cleanup() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let dead_node = NodeId::new(10).ok_or(Error::CorruptValue)?;
    let live_node = NodeId::new(20).ok_or(Error::CorruptValue)?;
    let live_owner = advisory_owner_raw(live_node, 1);

    let now_ms = catalog.store_now_ms(budget).await?;
    catalog
      .put_raw(
        &node_lease_key(live_node.get()),
        &NodeLease {
          node_id: live_node,
          owner_id: live_owner,
          expire_ts_ms: now_ms.saturating_add(60_000),
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        budget,
      )
      .await?;

    let dead_mgr = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      dead_node,
      advisory_owner_raw(dead_node, 1),
      30_000,
    );
    let live_mgr = AdvisoryLockManager::new(Catalog::new(client)?, live_node, live_owner, 30_000);

    // Dead node acquires 6-byte name (same key width as numeric holder), 1-byte, and >6-byte names.
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "sixbyt", 1, false, budget)
        .await?
    );
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "a", 1, true, budget)
        .await?
    );
    assert!(
      dead_mgr
        .try_acquire_named((1, 2), "long_named_lock", 1, false, budget)
        .await?
    );

    // Live node holds a 6-byte named lock and a numeric Big lock that must survive sweep.
    assert!(
      live_mgr
        .try_acquire_named((1, 2), "alive6", 2, false, budget)
        .await?
    );
    let numeric_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    assert!(
      live_mgr
        .try_acquire(LockReq::new(1, 2, numeric_id, LockMode::Session, 2), budget)
        .await?
    );

    let reclaimed = live_mgr.sweep_expired_holder(budget).await?;
    assert_eq!(reclaimed, 3);

    for expired_name in ["sixbyt", "a", "long_named_lock"] {
      assert!(
        catalog
          .list_advisory_named_holder_li(1, 2, expired_name, budget)
          .await?
          .is_empty(),
        "expired named holder {expired_name} must be swept"
      );
      assert!(
        catalog
          .get_raw(&advisory_named_lock_key(1, 2, expired_name), budget)
          .await?
          .is_none(),
        "expired named guard row {expired_name} must not orphan"
      );
    }

    let alive_holders = catalog
      .list_advisory_named_holder_li(1, 2, "alive6", budget)
      .await?;
    assert_eq!(alive_holders.len(), 1);
    assert_eq!(alive_holders[0].0, live_owner);
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "alive6"), budget)
        .await?
        .is_some()
    );
    assert!(
      catalog
        .get_advisory_lock(1, 2, numeric_id, budget)
        .await?
        .is_some()
    );
    Ok(())
  }))
}

#[test]
fn named_advisory_lifecycle_renew_release_stage_and_session_cap() -> Result<()> {
  let runtime = MockRuntime::new().map_err(|_| Error::CorruptValue)?;
  runtime.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let catalog = Catalog::new(client.clone())?;
    let node_id = NodeId::new(9).ok_or(Error::CorruptValue)?;
    let owner = advisory_owner_raw(node_id, 1);
    let mgr = AdvisoryLockManager::new(Catalog::new(client)?, node_id, owner, 30_000);
    let budget = TimeoutBudget::empty();

    // 1. session_holds + renew_all + release_transaction leaves named locks intact, while
    //    release_session and release_all drop named locks from memory and durable KV.
    assert!(
      mgr
        .try_acquire_named((1, 2), "sess:lock1", 50, false, budget)
        .await?
    );
    assert!(
      mgr
        .try_acquire_named((1, 2), "sess:lock2", 50, true, budget)
        .await?
    );
    assert!(mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 2);

    let before = catalog
      .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
      .await?[0]
      .2
      .expire_ts_ms;
    cluster.advance_physical_ms(5_000);
    mgr.renew_all(budget).await?;
    let after = catalog
      .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
      .await?[0]
      .2
      .expire_ts_ms;
    assert_eq!(after, before.saturating_add(5_000));

    mgr.release_transaction(1, 2, 50, budget).await?;
    assert!(mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 2);

    mgr.release_session(1, 2, 50, budget).await?;
    assert!(!mgr.session_holds(1, 2, 50));
    assert_eq!(mgr.held_cnt(), 0);
    assert!(
      catalog
        .list_advisory_named_holder_li(1, 2, "sess:lock1", budget)
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "sess:lock1"), budget)
        .await?
        .is_none()
    );

    // 2. stage_release_all + flush_pending clears named locks synchronously and deletes durable rows.
    assert!(
      mgr
        .try_acquire_named((1, 2), "stage:lock", 51, false, budget)
        .await?
    );
    assert!(mgr.session_holds(1, 2, 51));
    mgr.stage_release_all(1, 2, 51);
    assert!(!mgr.session_holds(1, 2, 51));
    assert_eq!(mgr.held_cnt(), 0);
    mgr.flush_pending(budget).await?;
    assert!(
      catalog
        .list_advisory_named_holder_li(1, 2, "stage:lock", budget)
        .await?
        .is_empty()
    );
    assert!(
      catalog
        .get_raw(&advisory_named_lock_key(1, 2, "stage:lock"), budget)
        .await?
        .is_none()
    );

    // 3. release_all clears mixed numeric + named locks for a session.
    assert!(
      mgr
        .try_acquire_named((1, 2), "all:named", 52, false, budget)
        .await?
    );
    assert!(
      mgr
        .try_acquire(
          LockReq::new(
            1,
            2,
            AdvisoryLockId::new(AdvisoryKind::Big, 777),
            LockMode::Transaction,
            52
          ),
          budget
        )
        .await?
    );
    assert_eq!(mgr.held_cnt(), 2);
    mgr.release_all(1, 2, 52, budget).await?;
    assert!(!mgr.session_holds(1, 2, 52));
    assert_eq!(mgr.held_cnt(), 0);

    // 4. Per-session quota (ADVISORY_SESSION_LOCK_CAP = 4096) enforces LimitExceeded on named locks.
    for idx in 0..4_096_u32 {
      let name = format!("cap:{idx}");
      assert!(
        mgr
          .try_acquire_named((1, 2), &name, 60, false, budget)
          .await?
      );
    }
    let err = mgr
      .try_acquire_named((1, 2), "cap:overflow", 60, false, budget)
      .await
      .expect_err("4097th named lock in same session must exceed quota");
    assert!(matches!(err, Error::Wire(BaseError::LimitExceeded(_))));
    mgr.release_all(1, 2, 60, budget).await?;
    assert_eq!(mgr.held_cnt(), 0);
    Ok(())
  }))
}
