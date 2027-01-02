//! Durable table-lock guard validation and missing-guard residue checks.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  Catalog, Error, LeaseOwnerKind, TableLockAcquire, TableLockHolder, TableLockHolderId,
  TableLockScope, parse_table_lock_holder_key, table_lock_guard_key, table_lock_holder_key,
  table_lock_mode_conflict,
};
use hio::MockRuntime;

use super::support::{TestCluster, TestStore};

type TestResult = Result<(), Box<dyn error::Error>>;

fn catalog(cluster: &TestCluster) -> Result<Catalog<TestStore>, Box<dyn error::Error>> {
  Ok(Catalog::new(cluster.store()?)?)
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
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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
  }))?;
  Ok(())
}

#[test]
fn missing_guard_with_live_holder_conflicts_on_both_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let holder_key = table_lock_holder_key(scope, holder(21, 2), 7, 1);
    let row = TableLockHolder {
      owner_id: owner(2),
      owner_kind: LeaseOwnerKind::Opaque,
      mode: 7,
      epoch: 1,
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
  }))?;
  Ok(())
}

#[test]
fn guard_summary_fast_path_avoids_holder_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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
  }))?;
  Ok(())
}

#[test]
fn missing_guard_empty_scope_scans_once_then_stays_on_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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
  }))?;
  Ok(())
}

#[test]
fn moved_catalog_keeps_verified_empty_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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
  }))?;
  Ok(())
}

type ProbeResult = Result<(Catalog<TestStore>, TableLockAcquire), Box<dyn error::Error>>;

fn probe_empty_then_release(
  rt: &MockRuntime,
  cluster: &TestCluster,
  seed_holder: bool,
) -> ProbeResult {
  let cluster = cluster.clone();
  rt.block_on(Box::pin(async move {
    let catalog = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    if seed_holder {
      let holder_key = table_lock_holder_key(scope, holder(51, 2), 7, 1);
      let row = TableLockHolder {
        owner_id: owner(2),
        owner_kind: LeaseOwnerKind::Opaque,
        mode: 7,
        epoch: 1,
      };
      catalog.put_raw(&holder_key, &row.encode(), budget).await?;
    }
    let verdict = catalog
      .check_table_lock_conflict(scope, holder(52, 6), 0, budget)
      .await?;
    Ok((catalog, verdict))
  }))
}

#[test]
fn reused_address_catalog_rescans_actual_holders() -> TestResult {
  let rt = MockRuntime::new()?;
  let empty_cluster = TestCluster::new();
  let (first, verdict) = probe_empty_then_release(&rt, &empty_cluster, false)?;
  assert_eq!(verdict, TableLockAcquire::Acquired);
  // The first catalog moved out of the probe frame; a fresh catalog allocated
  // in that frame must not inherit the stale empty entry.
  let holder_cluster = TestCluster::new();
  let (second, verdict) = probe_empty_then_release(&rt, &holder_cluster, true)?;
  assert_eq!(verdict, TableLockAcquire::Conflict);
  drop(second);
  drop(first);
  Ok(())
}

/// Decodes the active mode mask of one guard row value.
fn guard_mask(raw: &[u8]) -> u16 {
  u16::from_be_bytes([raw[8], raw[9]])
}

#[test]
fn r11k1_multi_mode_holder_union_and_release_bitset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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
        let (outcome, first_epoch) = catalog
          .acquire_table_lock_grant(scope, first, first_mode, budget)
          .await?;
        assert_eq!(outcome, TableLockAcquire::Acquired);
        let first_key = table_lock_holder_key(scope, first, first_mode, first_epoch);
        let second_epoch = if second_mode == first_mode {
          first_epoch
        } else {
          let (outcome, epoch) = catalog
            .acquire_table_lock_grant(scope, first, second_mode, budget)
            .await?;
          assert_eq!(outcome, TableLockAcquire::Acquired);
          epoch
        };
        let second_key = table_lock_holder_key(scope, first, second_mode, second_epoch);
        let first_raw = catalog
          .get_raw(&first_key, budget)
          .await?
          .expect("first holder row must exist");
        assert_eq!(
          TableLockHolder::decode(&first_raw)?,
          TableLockHolder {
            owner_id: first.owner_id,
            owner_kind: LeaseOwnerKind::Opaque,
            mode: first_mode,
            epoch: first_epoch,
          }
        );
        let second_raw = catalog
          .get_raw(&second_key, budget)
          .await?
          .expect("second holder row must exist");
        assert_eq!(
          TableLockHolder::decode(&second_raw)?,
          TableLockHolder {
            owner_id: first.owner_id,
            owner_kind: LeaseOwnerKind::Opaque,
            mode: second_mode,
            epoch: second_epoch,
          }
        );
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
          let second_raw = catalog
            .get_raw(&second_key, budget)
            .await?
            .expect("second holder row must remain");
          assert_eq!(
            TableLockHolder::decode(&second_raw)?,
            TableLockHolder {
              owner_id: first.owner_id,
              owner_kind: LeaseOwnerKind::Opaque,
              mode: second_mode,
              epoch: second_epoch,
            }
          );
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
  }))?;
  Ok(())
}

#[test]
fn acquire_invalidates_empty_cache_and_cross_instance_sees_exclusive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let cat_a = catalog(&cluster)?;
    let cat_b = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let reader_a = holder(61, 1);
    let reader_b = holder(62, 2);
    let writer = holder(63, 3);

    // Both catalog instances populate their verified-empty scope cache.
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      cat_b
        .check_table_lock_conflict(scope, reader_b, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    let scan_before = cluster.scan_call_cnt();
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(cluster.scan_call_cnt(), scan_before);

    // An exclusive lock written via cat_a must conflict on both instances.
    assert_eq!(
      cat_a.acquire_table_lock(scope, writer, 7, budget).await?,
      TableLockAcquire::Acquired
    );
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Conflict
    );
    assert_eq!(
      cat_b
        .check_table_lock_conflict(scope, reader_b, 0, budget)
        .await?,
      TableLockAcquire::Conflict
    );

    // After release, explicit invalidation helpers force a fresh holder scan.
    assert!(cat_a.release_table_lock(scope, writer, 7, budget).await?);
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    cat_a.invalidate_table_lock_empty(scope);
    let scan_before = cluster.scan_call_cnt();
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert!(cluster.scan_call_cnt() > scan_before);

    cat_a.clear_table_lock_empty();
    let scan_before = cluster.scan_call_cnt();
    assert_eq!(
      cat_a
        .check_table_lock_conflict(scope, reader_a, 0, budget)
        .await?,
      TableLockAcquire::Acquired
    );
    assert!(cluster.scan_call_cnt() > scan_before);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn corrupt_holder_value_fails_closed_across_acquire_verify_and_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let target = holder(61, 7);
    let challenger = holder(62, 8);
    let key = table_lock_holder_key(scope, target, 7, 11);

    // Case 1: truncated / invalid holder payload must return CorruptValue.
    let cluster = TestCluster::new();
    let cat = catalog(&cluster)?;
    cat.put_raw(&key, b"corrupt", budget).await?;

    let err = cat
      .check_table_lock_conflict(scope, challenger, 0, budget)
      .await
      .expect_err("corrupt holder value must not be skipped on conflict check");
    assert!(matches!(err, Error::CorruptValue));

    let err = cat
      .acquire_table_lock_grant_with_owner_kind(
        scope,
        challenger,
        LeaseOwnerKind::Opaque,
        0,
        budget,
      )
      .await
      .expect_err("corrupt holder value must not be skipped on acquire");
    assert!(matches!(err, Error::CorruptValue));

    let err = cat
      .verify_table_lock_grant(scope, target, 7, 11, budget)
      .await
      .expect_err("corrupt holder value must not return Ok(false) on verify");
    assert!(matches!(err, Error::CorruptValue));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn mismatched_holder_key_fields_fail_closed_across_acquire_verify_and_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let target = holder(71, 3);
    let challenger = holder(72, 4);
    let key = table_lock_holder_key(scope, target, 7, 21);

    let mismatched_rows = [
      // Mismatched epoch (key has 21, value has 99).
      TableLockHolder {
        owner_id: owner(3),
        owner_kind: LeaseOwnerKind::Opaque,
        mode: 7,
        epoch: 99,
      },
      // Mismatched mode (key has 7, value has 5).
      TableLockHolder {
        owner_id: owner(3),
        owner_kind: LeaseOwnerKind::Opaque,
        mode: 5,
        epoch: 21,
      },
      // Mismatched owner_id (key has owner(3), value has owner(9)).
      TableLockHolder {
        owner_id: owner(9),
        owner_kind: LeaseOwnerKind::Opaque,
        mode: 7,
        epoch: 21,
      },
    ];

    for bad_row in mismatched_rows {
      let cluster = TestCluster::new();
      let cat = catalog(&cluster)?;
      cat.put_raw(&key, &bad_row.encode(), budget).await?;

      let err = cat
        .check_table_lock_conflict(scope, challenger, 0, budget)
        .await
        .expect_err("key/value field mismatch must fail closed on conflict check");
      assert!(matches!(err, Error::CorruptValue));

      let err = cat
        .acquire_table_lock_grant_with_owner_kind(
          scope,
          challenger,
          LeaseOwnerKind::Opaque,
          0,
          budget,
        )
        .await
        .expect_err("key/value field mismatch must fail closed on acquire");
      assert!(matches!(err, Error::CorruptValue));

      let err = cat
        .verify_table_lock_grant(scope, target, 7, 21, budget)
        .await
        .expect_err("key/value field mismatch must fail closed on verify");
      assert!(matches!(err, Error::CorruptValue));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn corrupt_holder_key_tail_fails_closed_on_acquire_and_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let target = holder(81, 5);
    let challenger = holder(82, 6);
    let mut bad_key = table_lock_holder_key(scope, target, 7, 31);
    bad_key.push(0xaa);
    let row = TableLockHolder {
      owner_id: owner(5),
      owner_kind: LeaseOwnerKind::Opaque,
      mode: 7,
      epoch: 31,
    };

    let cluster = TestCluster::new();
    let cat = catalog(&cluster)?;
    cat.put_raw(&bad_key, &row.encode(), budget).await?;

    let err = cat
      .check_table_lock_conflict(scope, challenger, 0, budget)
      .await
      .expect_err("corrupt holder key tail must fail closed on conflict check");
    assert!(matches!(err, Error::CorruptKey));

    let err = cat
      .acquire_table_lock_grant_with_owner_kind(
        scope,
        challenger,
        LeaseOwnerKind::Opaque,
        0,
        budget,
      )
      .await
      .expect_err("corrupt holder key tail must fail closed on acquire");
    assert!(matches!(err, Error::CorruptKey));

    let err = cat
      .release_table_lock(scope, challenger, 0, budget)
      .await
      .expect_err("corrupt holder key tail must fail closed on release");
    assert!(matches!(err, Error::CorruptKey));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv7_83_rejects_out_of_range_table_lock_mode_and_high_guard_mask_bits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scope = scope();
    let holder_id = holder(91, 7);
    let bad_holder = TableLockHolder {
      owner_id: owner(7),
      owner_kind: LeaseOwnerKind::Opaque,
      mode: 8,
      epoch: 1,
    };
    assert!(matches!(
      TableLockHolder::decode(&bad_holder.encode()),
      Err(Error::CorruptValue)
    ));
    let bad_mode_key = table_lock_holder_key(scope, holder_id, 8, 1);
    assert!(parse_table_lock_holder_key(&bad_mode_key).is_none());

    let cluster = TestCluster::new();
    let cat = catalog(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mode_err = cat
      .acquire_table_lock_grant_with_owner_kind(scope, holder_id, LeaseOwnerKind::Opaque, 8, budget)
      .await
      .err()
      .ok_or("mode >= 8 must fail closed")?;
    assert!(matches!(mode_err, Error::CorruptValue));

    let guard_key = table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id);
    cat
      .put_raw(&guard_key, &guard_row(1, 0x0100), budget)
      .await?;
    let guard_err = cat
      .acquire_table_lock_grant_with_owner_kind(scope, holder_id, LeaseOwnerKind::Opaque, 0, budget)
      .await
      .err()
      .ok_or("high guard mask bits must fail closed")?;
    assert!(matches!(guard_err, Error::CorruptValue));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
