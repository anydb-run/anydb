//! Regression tests for CDC-driven zero-RPC `ACCESS SHARE` table-lock checks.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget, now_ms};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
};
use hio::MockRuntime;

use super::support::TestCluster;

type TestResult = Result<(), Box<dyn error::Error>>;

const ACCESS_SHARE: u8 = 0;
const ROW_EXCLUSIVE: u8 = 3;
const ACCESS_EXCLUSIVE: u8 = 7;

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: LeaseOwnerId::new([owner_byte; 16]),
  }
}

fn scope(table_id: u64) -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id,
  }
}

#[test]
fn warm_access_share_skips_rpc_and_exclusive_blocks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat = Catalog::new(cluster.store()?)?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(42);
    let me = holder(1, 1);
    let other = holder(2, 2);

    // Activate node lease backing the CDC snapshot.
    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold table must fall back to storage once to populate the snapshot.
    cluster.reset_counts();
    let first = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(first, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);

    // Warm steady-state read-only ACCESS SHARE check must issue zero store calls.
    cluster.reset_counts();
    let warm = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(warm, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 0, "warm ACCESS SHARE must skip begin");
    assert_eq!(cluster.get_cnt(), 0, "warm ACCESS SHARE must skip Get");

    // Compatible ROW EXCLUSIVE mask via CDC keeps ACCESS SHARE zero-RPC.
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ROW_EXCLUSIVE));
    cluster.reset_counts();
    let compat = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(compat, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);

    // Acquire durable ACCESS EXCLUSIVE lock from another session.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, ACCESS_EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ACCESS_EXCLUSIVE));
    let blocked = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(blocked, TableLockAcquire::Conflict);

    // Release ACCESS EXCLUSIVE and report empty guard via CDC -> fast path resumes.
    let released = cat
      .release_table_lock(tbl, other, ACCESS_EXCLUSIVE, budget)
      .await?;
    assert!(released);
    cat.apply_table_lock_cdc(tbl, Some(0));
    cluster.reset_counts();
    let unblocked = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(unblocked, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);

    // Holder Put without guard (`None`) forces storage verification.
    cat.apply_table_lock_cdc(tbl, None);
    cluster.reset_counts();
    let forced = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(forced, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);

    // Expired lease disables fast path and falls back to storage.
    let guard_key = table_lock_guard_key(tbl.org_id, tbl.db_id, tbl.table_id);
    assert!(cat.get_raw(&guard_key, budget).await?.is_none());
    cat.expire_table_lock_snapshot();
    cluster.reset_counts();
    let after_exp = cat
      .check_table_lock_conflict(tbl, me, ACCESS_SHARE, budget)
      .await?;
    assert_eq!(after_exp, TableLockAcquire::Acquired);
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
