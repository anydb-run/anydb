//! Durable table-lock guard validation and missing-guard residue checks.

use std::error;

use anydb_base::{LeaseOwnerId, TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_catalog::{
  Catalog, Error, TableLockAcquire, TableLockHolder, TableLockHolderId, TableLockScope,
  table_lock_guard_key, table_lock_holder_key, table_lock_mode_conflict,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::kvrpcpb::Op;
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

/// Active-statement lock key for one weak mode.
fn active_key(scope: TableLockScope, mode: u8) -> Vec<u8> {
  let mut key = table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id);
  key.push(0xA2);
  key.push(mode);
  key
}

#[test]
fn r9k5c_active_weak_lock_uses_explicit_tso_clock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let seed_client = client.clone();
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let active = active_key(scope, 0);
    let low_ts = 500_000_u64 << TSO_LOGICAL_BIT;
    // A low physical timestamp must not bypass expiry: at clock 1_000_000ms a
    // 60s lease seeded at 500_000ms is already expired.
    seed_client.seed_lock(&active, &active, low_ts, 60_000, Op::SharedLock);
    let exclusive = holder(91, 9);
    assert_eq!(
      catalog
        .acquire_table_lock(scope, exclusive, 7, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert!(
      catalog
        .release_table_lock(scope, exclusive, 7, budget)
        .await?
    );

    // The same low-clock seed stays live only while its expiry is ahead of the
    // injected cluster clock, and expires exactly when the clock reaches it.
    let live_scope = TableLockScope {
      table_id: 5,
      ..scope
    };
    let live_active = active_key(live_scope, 0);
    seed_client.seed_lock(&live_active, &live_active, low_ts, 600_000, Op::SharedLock);
    let contention = holder(92, 9);
    assert_eq!(
      catalog
        .acquire_table_lock(live_scope, contention, 7, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    cluster.advance_physical_ms(100_000);
    assert_eq!(
      catalog
        .acquire_table_lock(live_scope, contention, 7, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert!(
      catalog
        .release_table_lock(live_scope, contention, 7, budget)
        .await?
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Decodes the active mode mask of one guard row value.
fn guard_mask(raw: &[u8]) -> u16 {
  u16::from_be_bytes([raw[8], raw[9]])
}

#[test]
fn r11k1_multi_mode_holder_union_and_release_bitset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let first = holder(7, 1);
    let third = holder(9, 2);
    let mut table_id = 100_u64;
    for first_mode in 0_u8..8 {
      for second_mode in 0_u8..8 {
        table_id += 1;
        let scope = TableLockScope {
          org_id: 1,
          db_id: 2,
          table_id,
        };
        let guard_key = table_lock_guard_key(scope.org_id, scope.db_id, table_id);
        let first_key = table_lock_holder_key(
          scope.org_id,
          scope.db_id,
          table_id,
          first.owner_id,
          first.holder_id,
          first_mode,
        );
        let second_key = table_lock_holder_key(
          scope.org_id,
          scope.db_id,
          table_id,
          first.owner_id,
          first.holder_id,
          second_mode,
        );
        assert_eq!(
          catalog
            .acquire_table_lock(scope, first, first_mode, budget)
            .await?,
          TableLockAcquire::Acquired
        );
        assert_eq!(
          catalog
            .acquire_table_lock(scope, first, second_mode, budget)
            .await?,
          TableLockAcquire::Acquired
        );
        assert!(catalog.get_raw(&first_key, budget).await?.is_some());
        assert!(catalog.get_raw(&second_key, budget).await?.is_some());
        let expected_guard = (1_u16 << first_mode) | (1_u16 << second_mode);
        let guard_raw = catalog
          .get_raw(&guard_key, budget)
          .await?
          .expect("guard row must exist while modes are held");
        assert_eq!(guard_mask(&guard_raw), expected_guard);

        for request_mode in 0_u8..8 {
          let expected = table_lock_mode_conflict(first_mode, request_mode)
            || table_lock_mode_conflict(second_mode, request_mode);
          let wanted = if expected {
            TableLockAcquire::Conflict
          } else {
            TableLockAcquire::Acquired
          };
          assert_eq!(
            catalog
              .check_table_lock_conflict(scope, third, request_mode, budget)
              .await?,
            wanted,
            "check first={first_mode} second={second_mode} request={request_mode}"
          );
          assert_eq!(
            catalog
              .acquire_table_lock(scope, third, request_mode, budget)
              .await?,
            wanted,
            "acquire first={first_mode} second={second_mode} request={request_mode}"
          );
          if !expected {
            assert!(
              catalog
                .release_table_lock(scope, third, request_mode, budget)
                .await?
            );
          }
        }

        assert!(
          catalog
            .release_table_lock(scope, first, first_mode, budget)
            .await?
        );
        if first_mode == second_mode {
          assert!(catalog.get_raw(&first_key, budget).await?.is_none());
          assert!(catalog.get_raw(&guard_key, budget).await?.is_none());
        } else {
          assert!(catalog.get_raw(&first_key, budget).await?.is_none());
          assert!(catalog.get_raw(&second_key, budget).await?.is_some());
          let guard_raw = catalog
            .get_raw(&guard_key, budget)
            .await?
            .expect("guard row must remain for the held mode");
          assert_eq!(guard_mask(&guard_raw), 1_u16 << second_mode);
          for request_mode in 0_u8..8 {
            let wanted = if table_lock_mode_conflict(second_mode, request_mode) {
              TableLockAcquire::Conflict
            } else {
              TableLockAcquire::Acquired
            };
            assert_eq!(
              catalog
                .check_table_lock_conflict(scope, third, request_mode, budget)
                .await?,
              wanted,
              "remaining second={second_mode} request={request_mode}"
            );
          }
          assert!(
            catalog
              .release_table_lock(scope, first, second_mode, budget)
              .await?
          );
          assert!(catalog.get_raw(&second_key, budget).await?.is_none());
          assert!(catalog.get_raw(&guard_key, budget).await?.is_none());
        }
        // A third holder on another node succeeds on every mode after release.
        for request_mode in 0_u8..8 {
          assert_eq!(
            catalog
              .acquire_table_lock(scope, third, request_mode, budget)
              .await?,
            TableLockAcquire::Acquired,
            "retry first={first_mode} second={second_mode} request={request_mode}"
          );
          assert!(
            catalog
              .release_table_lock(scope, third, request_mode, budget)
              .await?
          );
        }
        assert!(catalog.get_raw(&guard_key, budget).await?.is_none());
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
