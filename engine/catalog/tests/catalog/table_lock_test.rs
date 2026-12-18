//! Durable table-lock guard validation and missing-guard residue checks.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  Catalog, Error, TableLockAcquire, TableLockHolder, TableLockHolderId, TableLockScope,
  table_lock_guard_key, table_lock_holder_key,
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

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: owner(owner_byte),
  }
}

fn scope() -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id: 4,
  }
}

fn guard_row(version: u64, mask: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(10);
  out.extend_from_slice(&version.to_be_bytes());
  out.extend_from_slice(&mask.to_be_bytes());
  out
}

#[test]
fn old_guard_format_is_rejected_as_corrupt() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let guard_key = table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id);
    // The previous 8-byte guard layout must not be migrated or double-read.
    catalog
      .put_raw(&guard_key, &7_u64.to_be_bytes(), budget)
      .await?;
    let checked = catalog
      .check_table_lock_conflict(scope, holder(11, 1), 0, budget)
      .await;
    assert!(matches!(checked, Err(Error::CorruptValue)));
    let acquired = catalog
      .acquire_table_lock(scope, holder(11, 1), 0, budget)
      .await;
    assert!(matches!(acquired, Err(Error::CorruptValue)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn missing_guard_with_live_holder_conflicts_on_both_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let holder_key =
      table_lock_holder_key(scope.org_id, scope.db_id, scope.table_id, owner(2), 21, 7);
    let row = TableLockHolder {
      owner_id: owner(2),
      mode: 7,
    };
    catalog.put_raw(&holder_key, &row.encode(), budget).await?;
    // No guard row exists, so the holder prefix must still be scanned.
    let weak = catalog
      .check_table_lock_conflict(scope, holder(22, 3), 0, budget)
      .await?;
    assert_eq!(weak, TableLockAcquire::Conflict);
    let explicit = catalog
      .acquire_table_lock(scope, holder(22, 3), 0, budget)
      .await?;
    assert_eq!(explicit, TableLockAcquire::Conflict);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn guard_summary_fast_path_avoids_holder_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let guard_key = table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id);
    catalog
      .put_raw(&guard_key, &guard_row(1, 0), budget)
      .await?;
    let scan_before = cluster.scan_call_cnt();
    let fast = catalog
      .check_table_lock_conflict(scope, holder(31, 4), 7, budget)
      .await?;
    assert_eq!(fast, TableLockAcquire::Acquired);
    assert_eq!(cluster.scan_call_cnt(), scan_before);
    // A non-conflicting advertised mode also stays on the point-read path.
    catalog
      .put_raw(&guard_key, &guard_row(2, 1_u16 << 0), budget)
      .await?;
    let scan_before = cluster.scan_call_cnt();
    let compatible = catalog
      .check_table_lock_conflict(scope, holder(31, 4), 0, budget)
      .await?;
    assert_eq!(compatible, TableLockAcquire::Acquired);
    assert_eq!(cluster.scan_call_cnt(), scan_before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn missing_guard_empty_scope_scans_once_then_stays_on_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let first = catalog
      .check_table_lock_conflict(scope, holder(41, 5), 0, budget)
      .await?;
    assert_eq!(first, TableLockAcquire::Acquired);
    let scan_before = cluster.scan_call_cnt();
    let again = catalog
      .check_table_lock_conflict(scope, holder(41, 5), 0, budget)
      .await?;
    assert_eq!(again, TableLockAcquire::Acquired);
    assert_eq!(cluster.scan_call_cnt(), scan_before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn moved_catalog_keeps_verified_empty_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let first = catalog
      .check_table_lock_conflict(scope, holder(41, 5), 0, budget)
      .await?;
    assert_eq!(first, TableLockAcquire::Acquired);
    // Moving the catalog must keep the verified-empty entry with the instance.
    let moved = Box::new(catalog);
    let scan_before = cluster.scan_call_cnt();
    let again = moved
      .check_table_lock_conflict(scope, holder(41, 5), 0, budget)
      .await?;
    assert_eq!(again, TableLockAcquire::Acquired);
    assert_eq!(cluster.scan_call_cnt(), scan_before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

type ProbeResult = Result<(Catalog<MockTiKvClient>, TableLockAcquire), Box<dyn error::Error>>;

fn probe_empty_then_release(
  rt: &MockRuntime,
  cluster: &MockCluster,
  seed_holder: bool,
) -> ProbeResult {
  let cluster = cluster.clone();
  rt.block_on(async move {
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    if seed_holder {
      let holder_key =
        table_lock_holder_key(scope.org_id, scope.db_id, scope.table_id, owner(2), 51, 7);
      let row = TableLockHolder {
        owner_id: owner(2),
        mode: 7,
      };
      catalog.put_raw(&holder_key, &row.encode(), budget).await?;
    }
    let verdict = catalog
      .check_table_lock_conflict(scope, holder(52, 6), 0, budget)
      .await?;
    Ok((catalog, verdict))
  })
}

#[test]
fn reused_address_catalog_rescans_actual_holders() -> TestResult {
  let rt = MockRuntime::new()?;
  let empty_cluster = MockCluster::new();
  let (first, verdict) = probe_empty_then_release(&rt, &empty_cluster, false)?;
  assert_eq!(verdict, TableLockAcquire::Acquired);
  // The first catalog moved out of the probe frame; a fresh catalog allocated
  // in that frame must not inherit the stale empty entry.
  let holder_cluster = MockCluster::new();
  let (second, verdict) = probe_empty_then_release(&rt, &holder_cluster, true)?;
  assert_eq!(verdict, TableLockAcquire::Conflict);
  drop(second);
  drop(first);
  Ok(())
}
