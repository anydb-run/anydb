//! Regression tests for zero-RPC weak table-lock checks (`ACCESS SHARE`,
//! `ROW SHARE`, `ROW EXCLUSIVE`) under a live node lease.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget, now_ms};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
};
use hio::MockRuntime;

use super::support::TestCluster;

type TestResult = Result<(), Box<dyn error::Error>>;

const ACCESS_SHARE: u8 = 0;
const ROW_SHARE: u8 = 1;
const ROW_EXCLUSIVE: u8 = 2;
const SHARE_UPDATE_EXCLUSIVE: u8 = 3;
const SHARE: u8 = 4;
const EXCLUSIVE: u8 = 6;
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
fn weak_modes_skip_rpc_when_warm_and_conflict_on_strong_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let cat = Catalog::new(cluster.store()?)?;
    let budget = TimeoutBudget::empty();
    let tbl = scope(77);
    let me = holder(1, 1);
    let other = holder(2, 2);

    cat.set_table_lock_snapshot_lease(now_ms().saturating_add(30_000), 0);

    // Cold table must not skip storage verification for any mode.
    for mode in [
      ACCESS_SHARE,
      ROW_SHARE,
      ROW_EXCLUSIVE,
      SHARE_UPDATE_EXCLUSIVE,
    ] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }

    // Warm via empty CDC mask -> all three weak modes pass with zero RPCs.
    cat.apply_table_lock_cdc(tbl, Some(0));
    cluster.reset_counts();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);
    assert_eq!(cluster.scan_call_cnt(), 0);
    assert_eq!(cluster.commit_cnt(), 0);

    // Strong modes never take the weak fast path even when scope is empty.
    for strong in [SHARE_UPDATE_EXCLUSIVE, SHARE, EXCLUSIVE, ACCESS_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, strong));
    }

    // Compatible weak mask (`ROW EXCLUSIVE`) keeps all weak modes zero-RPC.
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << ROW_EXCLUSIVE));
    cluster.reset_counts();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(cat.can_skip_durable_weak_table_lock(tbl, mode));
      let outcome = cat.check_table_lock_conflict(tbl, me, mode, budget).await?;
      assert_eq!(outcome, TableLockAcquire::Acquired);
    }
    assert_eq!(cluster.begin_cnt(), 0);
    assert_eq!(cluster.get_cnt(), 0);
    assert_eq!(cluster.scan_call_cnt(), 0);

    // `SHARE` conflicts with `ROW EXCLUSIVE` while allowing `ACCESS SHARE` and `ROW SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, SHARE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(cat.release_table_lock(tbl, other, SHARE, budget).await?);

    // `EXCLUSIVE` conflicts with `ROW SHARE` and `ROW EXCLUSIVE`, allows `ACCESS SHARE`.
    let (acq, _) = cat
      .acquire_table_lock_grant(tbl, other, EXCLUSIVE, budget)
      .await?;
    assert_eq!(acq, TableLockAcquire::Acquired);
    cat.apply_table_lock_cdc(tbl, Some(1_u16 << EXCLUSIVE));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ACCESS_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_SHARE));
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_SHARE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(
      cat
        .release_table_lock(tbl, other, EXCLUSIVE, budget)
        .await?
    );

    // `guard_mask: None` invalidates the scope and forces storage verification.
    cat.apply_table_lock_cdc(tbl, Some(0));
    assert!(cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    cat.apply_table_lock_cdc(tbl, None);
    assert!(!cat.can_skip_durable_weak_table_lock(tbl, ROW_EXCLUSIVE));
    cluster.reset_counts();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);
    assert_eq!(cluster.scan_call_cnt(), 1);

    // Expired lease disables the fast path for every weak mode.
    let guard_key = table_lock_guard_key(tbl.org_id, tbl.db_id, tbl.table_id);
    assert!(cat.get_raw(&guard_key, budget).await?.is_none());
    cat.expire_table_lock_snapshot();
    for mode in [ACCESS_SHARE, ROW_SHARE, ROW_EXCLUSIVE] {
      assert!(!cat.can_skip_durable_weak_table_lock(tbl, mode));
    }
    cluster.reset_counts();
    assert_eq!(
      cat
        .check_table_lock_conflict(tbl, me, ROW_EXCLUSIVE, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.begin_cnt(), 1);
    assert_eq!(cluster.get_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
