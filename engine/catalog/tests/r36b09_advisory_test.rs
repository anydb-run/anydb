//! Regression tests for `r36b09`: self-expired advisory lease recovery,
//! `guard_key` cleanup after last holder leaves, and non-short-circuiting
//! dual-mode renewal.

use std::{error, time::Instant};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget, strinc, tso_physical_ms};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, AdvisoryLockId, AdvisoryLockManager, Catalog, LeaseOwnerKind,
  LockMode, LockReq, advisory_lock_prefix, advisory_owner_raw,
};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const TTL_MS: u64 = 30_000;
const ORG_ID: u64 = 1;
const DB_ID: u64 = 2;

async fn scan_advisory_all(
  client: &MockTiKvClient,
  budget: TimeoutBudget,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn error::Error>> {
  let prefix = advisory_lock_prefix(ORG_ID, DB_ID);
  let end = strinc(&prefix).ok_or("advisory prefix has no successor")?;
  let ts = client.tso().await?;
  let pair_li = client
    .scan(ScanReq {
      begin: prefix,
      end,
      ts,
      limit: 100_000,
      mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("r36b09_test"),
      budget,
      now: Instant::now(),
    })
    .await?;
  Ok(pair_li)
}

#[test]
fn acquire_recovers_self_expired_same_and_opposite_modes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(1).ok_or("invalid node id")?;
    let owner_id: LeaseOwnerId = advisory_owner_raw(node_id, 0);
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
    let template = AdvisoryLock {
      owner_id,
      owner_kind: LeaseOwnerKind::Node,
      expire_ts_ms: 0,
      kind: id.kind,
      lock_id: id.value,
    };

    // Acquire exclusive row, let it expire, then re-acquire the same mode.
    assert!(
      catalog
        .acquire_advisory_holder((ORG_ID, DB_ID), template, false, TTL_MS, budget)
        .await?
        .is_some()
    );
    cluster.advance_physical_ms(TTL_MS + 1_000);
    let recovered = catalog
      .acquire_advisory_holder((ORG_ID, DB_ID), template, false, TTL_MS, budget)
      .await?;
    assert!(
      recovered.is_some(),
      "self-expired same-mode holder must be overwritten via Assertion::Exist"
    );

    // Let the exclusive row expire again, then acquire shared mode: the stale
    // opposite-mode row of the same owner must be removed atomically.
    cluster.advance_physical_ms(TTL_MS + 1_000);
    let shared = catalog
      .acquire_advisory_holder((ORG_ID, DB_ID), template, true, TTL_MS, budget)
      .await?;
    assert!(
      shared.is_some(),
      "acquiring shared must succeed after self exclusive row expired"
    );
    let pair_li = scan_advisory_all(&client, budget).await?;
    assert_eq!(
      pair_li.len(),
      2,
      "only one guard row and the new shared holder row should remain"
    );
    Ok(())
  })
}

#[test]
fn guard_keys_removed_after_last_holder_releases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(2).ok_or("invalid node id")?;
    let owner_id = advisory_owner_raw(node_id, 0);
    let mgr = AdvisoryLockManager::new(catalog, node_id, owner_id, TTL_MS);

    for idx in 1..=1_000_u64 {
      let id = AdvisoryLockId::new(AdvisoryKind::Big, idx);
      let req = LockReq::new(ORG_ID, DB_ID, id, LockMode::Session, 1);
      assert!(mgr.try_acquire(req, budget).await?);
      assert!(mgr.release(req, budget).await?);
    }
    let leftover = scan_advisory_all(&client, budget).await?;
    assert!(
      leftover.is_empty(),
      "expected zero leftover advisory/guard rows, found {}",
      leftover.len()
    );

    // Dual-owner case: releasing the first owner keeps the guard key until the
    // second owner releases.
    let node_b = NodeId::new(3).ok_or("invalid node id")?;
    let mgr_b = AdvisoryLockManager::new(
      Catalog::new(client.clone())?,
      node_b,
      advisory_owner_raw(node_b, 0),
      TTL_MS,
    );
    let shared_id = AdvisoryLockId::new(AdvisoryKind::Big, 9_999);
    let req_a = LockReq::shared(ORG_ID, DB_ID, shared_id, LockMode::Session, 10);
    let req_b = LockReq::shared(ORG_ID, DB_ID, shared_id, LockMode::Session, 20);
    assert!(mgr.try_acquire(req_a, budget).await?);
    assert!(mgr_b.try_acquire(req_b, budget).await?);
    assert!(mgr.release(req_a, budget).await?);
    assert_eq!(scan_advisory_all(&client, budget).await?.len(), 2);
    assert!(mgr_b.release(req_b, budget).await?);
    assert!(scan_advisory_all(&client, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn renew_all_keeps_live_exclusive_when_shared_row_lost() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let catalog = Catalog::new(client.clone())?;
    let budget = TimeoutBudget::empty();
    let node_id = NodeId::new(4).ok_or("invalid node id")?;
    let owner_id = advisory_owner_raw(node_id, 0);
    let mgr = AdvisoryLockManager::new(Catalog::new(client.clone())?, node_id, owner_id, TTL_MS);
    let id = AdvisoryLockId::new(AdvisoryKind::Big, 77);

    // Same session acquires both shared and exclusive rows on one key.
    assert!(
      mgr
        .try_acquire(
          LockReq::shared(ORG_ID, DB_ID, id, LockMode::Session, 1),
          budget
        )
        .await?
    );
    assert!(
      mgr
        .try_acquire(
          LockReq::new(ORG_ID, DB_ID, id, LockMode::Session, 1),
          budget
        )
        .await?
    );

    // Drop only the shared holder row directly.
    assert!(
      catalog
        .release_advisory_holder((ORG_ID, DB_ID, id), owner_id, true, budget)
        .await?
    );
    let before_ms = tso_physical_ms(client.tso().await?);
    cluster.advance_physical_ms(5_000);

    // renew_all must still renew the exclusive holder and keep tracking the key.
    mgr.renew_all(budget).await?;
    assert_eq!(mgr.held_cnt(), 1);
    let live = catalog
      .get_advisory_lock(ORG_ID, DB_ID, id, budget)
      .await?
      .ok_or("exclusive lock must stay live after shared row loss")?;
    assert!(live.expire_ts_ms >= before_ms.saturating_add(5_000 + TTL_MS));

    // Releasing the session cleans the remaining exclusive holder and guard row.
    mgr.release_session(ORG_ID, DB_ID, 1, budget).await?;
    assert_eq!(mgr.held_cnt(), 0);
    assert!(scan_advisory_all(&client, budget).await?.is_empty());
    Ok(())
  })
}
