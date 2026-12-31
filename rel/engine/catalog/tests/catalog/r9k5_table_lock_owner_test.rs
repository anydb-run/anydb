//! Cross-node table-lock holder identity isolation.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, is_table_lock_key,
  parse_table_lock_holder_key, table_lock_holder_key, table_lock_holder_prefix,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &MockKvCluster) -> Result<Catalog<ScopedMemKvStore>, Box<dyn error::Error>> {
  Ok(Catalog::new(cluster.scoped_by_name("anydb")?)?)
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

#[test]
fn holder_key_round_trips_owner_and_rejects_old_layout() -> TestResult {
  let key = table_lock_holder_key(
    TableLockScope {
      org_id: 1,
      db_id: 2,
      table_id: 4,
    },
    TableLockHolderId {
      holder_id: 77,
      owner_id: owner(9),
    },
    3,
    42,
  );
  assert!(is_table_lock_key(&key));
  assert_eq!(
    parse_table_lock_holder_key(&key),
    Some((1, 2, 4, owner(9), 77, 3, 42))
  );
  // The previous 5-field layout without owner bytes must be rejected.
  let mut old = table_lock_holder_prefix(1, 2, 4);
  old.extend_from_slice(&77_u64.to_be_bytes());
  old.push(3);
  assert!(!is_table_lock_key(&old));
  assert!(parse_table_lock_holder_key(&old).is_none());
  Ok(())
}

#[test]
fn cross_node_same_session_cannot_bypass_exclusive_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let node_a = holder(1, 1);
    let node_b = holder(1, 2);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_a, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_b, 7, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert_eq!(
      catalog.acquire_table_lock(scope, node_b, 7, budget).await?,
      TableLockAcquire::Conflict
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cross_node_same_session_compatible_shared_locks_coexist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let node_a = holder(1, 1);
    let node_b = holder(1, 2);
    let node_c = holder(1, 3);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_a, 0, budget).await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_b, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      catalog.acquire_table_lock(scope, node_b, 0, budget).await?,
      TableLockAcquire::Acquired
    );
    assert!(catalog.release_table_lock(scope, node_a, 0, budget).await?);
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_c, 7, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(catalog.release_table_lock(scope, node_b, 0, budget).await?);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_c, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn same_node_same_session_accumulates_modes_and_releases_each() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let node_a = holder(1, 1);
    let node_b = holder(1, 2);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_a, 0, budget).await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      catalog.acquire_table_lock(scope, node_a, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_b, 0, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(catalog.release_table_lock(scope, node_a, 7, budget).await?);
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_b, 7, budget)
        .await?,
      TableLockAcquire::Conflict,
      "the earlier ACCESS SHARE bit must remain after releasing ACCESS EXCLUSIVE"
    );
    assert!(catalog.release_table_lock(scope, node_a, 0, budget).await?);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_b, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn release_targets_owner_qualified_holder_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let node_a = holder(1, 1);
    let node_b = holder(1, 2);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_a, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    assert!(!catalog.release_table_lock(scope, node_b, 7, budget).await?);
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, node_b, 7, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert!(catalog.release_table_lock(scope, node_a, 7, budget).await?);
    assert_eq!(
      catalog.acquire_table_lock(scope, node_b, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
