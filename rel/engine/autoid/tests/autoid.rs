//! Adaptive window sizing, batch reservation and rollback behaviour.

pub mod support;
use std::error;

use anydb_autoid::{AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache};
use anydb_base::{SQLSTATE_NUMERIC_OUT_OF_RANGE, TimeoutBudget};
use hio::MockRuntime;
use support::{MockStore, cache, key, ttl};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn system_and_column_key_use_disjoint_namespace() -> TestResult {
  let system = AutoIdKey::system(AutoIdKind::Int8, 1, 1);
  assert_eq!(system.kind(), AutoIdKind::Int8.tag());
  assert!(!system.is_column());
  // Even a tiny column id stays out of the system domain.
  let column = AutoIdKey::column(1, 1, 0, 0);
  assert!(column.is_column());
  assert_ne!(column.kind(), AutoIdKind::Int2.tag());
  assert_ne!(column.kind(), system.kind());
  assert_ne!(column, system);
  let serial = AutoIdKey::column(1, 1, 42, 1_000);
  assert!(serial.is_column());
  assert_eq!(serial.column_table_id(), 42);
  assert_eq!(serial.sub_id(), 1_000);
  // Distinct table/column pairs never share a sequence.
  assert_ne!(serial, AutoIdKey::column(1, 1, 42, 1_001));
  assert_ne!(serial, AutoIdKey::column(1, 1, 43, 1_000));
  Ok(())
}

#[test]
fn column_key_supports_full_64bit_table_id() -> TestResult {
  let small = AutoIdKey::column(1, 1, 7, 1);
  let max_31 = AutoIdKey::column(1, 1, (1_u64 << 31) - 1, 1);
  let high_32 = AutoIdKey::column(1, 1, (1_u64 << 32) + 7, 1);
  let edge = AutoIdKey::column(1, 1, u64::MAX, u32::MAX);
  assert_ne!(small, high_32);
  assert_ne!(max_31, high_32);
  assert_ne!(high_32, edge);
  assert_eq!(high_32.column_table_id(), (1_u64 << 32) + 7);
  assert_eq!(edge.column_table_id(), u64::MAX);
  assert_eq!(edge.sub_id(), u64::from(u32::MAX));
  assert!(edge.is_column());
  Ok(())
}

#[test]
fn cold_start_and_exhaust_doubling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(1);
    let mut next_id = 1i64;
    for _ in 0..8 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
          .await?,
        next_id
      );
      next_id += 1;
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    assert_eq!(cache.slot_of(hot).map(|slot| slot.step), Some(8));

    let mut step = 8u64;
    let mut now_ms = 1u64;
    while step < 32_768 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int8, now_ms, TimeoutBudget::empty())
          .await?,
        next_id
      );
      next_id += 1;
      let new_step = cache.slot_of(hot).map_or(0, |slot| slot.step);
      assert_eq!(new_step, step * 2);
      step = new_step;
      for _ in 1..step {
        assert_eq!(
          cache
            .alloc_one_budget(hot, AutoIdKind::Int8, now_ms, TimeoutBudget::empty())
            .await?,
          next_id
        );
        next_id += 1;
      }
      now_ms += 1;
    }
    assert_eq!(step, 32_768);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 32_768);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn ttl_keeps_the_consumed_window_and_shrinks_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(2);
    for _ in 0..8 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    assert!(cache.try_rollback_last(hot, 9));

    // The idle window still holds 9..24; a TTL edge must not burn it.
    let id = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, ttl() + 1, TimeoutBudget::empty())
      .await?;
    assert_eq!(id, 9);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 8);
    for expected in 10..=24 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int8, ttl() + 1, TimeoutBudget::empty())
          .await?,
        expected
      );
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, ttl() + 1, TimeoutBudget::empty())
        .await?,
      25
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn ttl_beyond_two_window_resets_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(3);
    for _ in 0..8 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    for _ in 0..7 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);

    let id = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, ttl() * 2 + 1, TimeoutBudget::empty())
      .await?;
    assert_eq!(id, 17);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 8);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn ttl_half_used_keeps_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(4);
    for _ in 0..8 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    for _ in 0..7 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }

    let id = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, ttl() + 1, TimeoutBudget::empty())
      .await?;
    assert_eq!(id, 17);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn ttl_under_half_used_shrinks_one_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(5);
    for _ in 0..8 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      9
    );
    for _ in 0..15 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      25
    );
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 32);
    for _ in 0..9 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }

    let id = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, ttl() + 1, TimeoutBudget::empty())
      .await?;
    assert_eq!(id, 35);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn int4_headroom_never_crosses_i32_max() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(6);
    let max = i32::MAX as i64;
    cache
      .rebase_budget(hot, AutoIdKind::Int4, max - 4, 0, TimeoutBudget::empty())
      .await?;

    for offset in 1..=4 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
          .await?,
        max - 4 + offset
      );
    }
    let err = match cache
      .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
      .await
    {
      Ok(id) => {
        return Err(AutoIdErr::BadCount {
          count: u64::try_from(id).unwrap_or(0),
        });
      }
      Err(err) => err,
    };
    assert!(matches!(err, AutoIdErr::Overflow { .. }));
    assert_eq!(err.sqlstate(), SQLSTATE_NUMERIC_OUT_OF_RANGE);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn int4_step_is_capped_at_max_step_i32() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(7);
    let mut next_id = 1i64;
    for _ in 0..8 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
          .await?,
        next_id
      );
      next_id += 1;
    }
    let mut step = 8u64;
    let mut now_ms = 1u64;
    while step < 4_096 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int4, now_ms, TimeoutBudget::empty())
          .await?,
        next_id
      );
      next_id += 1;
      step = cache.slot_of(hot).map_or(0, |slot| slot.step);
      for _ in 1..step {
        assert_eq!(
          cache
            .alloc_one_budget(hot, AutoIdKind::Int4, now_ms, TimeoutBudget::empty())
            .await?,
          next_id
        );
        next_id += 1;
      }
      now_ms += 1;
    }
    assert_eq!(step, 4_096);
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int4, now_ms, TimeoutBudget::empty())
        .await?,
      next_id
    );
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 4_096);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn alloc_batch_jumps_in_one_store_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(8);
    assert_eq!(
      cache
        .alloc_batch_budget(hot, AutoIdKind::Int8, 100, 0, TimeoutBudget::empty())
        .await?,
      1..=100
    );
    assert_eq!(cache.store().fetch_cnt(), 1);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 128);
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      101
    );
    assert_eq!(cache.store().fetch_cnt(), 1);

    let short = key(9);
    assert_eq!(
      cache
        .alloc_batch_budget(short, AutoIdKind::Int8, 3, 0, TimeoutBudget::empty())
        .await?,
      1..=3
    );
    assert_eq!(
      cache
        .alloc_batch_budget(short, AutoIdKind::Int8, 10, 0, TimeoutBudget::empty())
        .await?,
      9..=18
    );
    assert_eq!(cache.store().fetch_cnt(), 3);

    let large = key(10);
    assert_eq!(
      cache
        .alloc_batch_budget(large, AutoIdKind::Int8, 40_000, 0, TimeoutBudget::empty())
        .await?,
      1..=40_000
    );
    assert_eq!(cache.store().fetch_cnt(), 4);
    // A one-off oversized batch must not persist an oversized adaptive step.
    assert_eq!(cache.slot_of(large).map_or(0, |slot| slot.step), 32_768);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn kind_change_discards_the_cached_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(16);
    let max = i32::MAX as i64;
    cache
      .rebase_budget(hot, AutoIdKind::Int8, max + 10, 0, TimeoutBudget::empty())
      .await?;
    let range = cache
      .alloc_batch_budget(hot, AutoIdKind::Int8, 4, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(*range.start(), max + 11);

    let err = match cache
      .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
      .await
    {
      Ok(id) => {
        return Err(AutoIdErr::BadCount {
          count: u64::try_from(id).unwrap_or(0),
        });
      }
      Err(err) => err,
    };
    assert!(matches!(err, AutoIdErr::Overflow { .. }));
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn batch_near_type_max_keeps_remaining_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(17);
    let max = i32::MAX as i64;
    cache
      .rebase_budget(hot, AutoIdKind::Int4, max - 4, 0, TimeoutBudget::empty())
      .await?;
    assert!(matches!(
      cache
        .alloc_batch_budget(hot, AutoIdKind::Int4, 10, 0, TimeoutBudget::empty())
        .await,
      Err(AutoIdErr::Overflow { .. })
    ));
    // The short final reservation stays cached for single-row allocation.
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
        .await?,
      max - 3
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn batch_overflow_preserves_cached_short_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AutoIdCfg {
      min_step: 4,
      max_step: 4,
      max_step_i32: 4,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    let hot = key(18);
    let max = i32::MAX as i64;
    cache
      .rebase_budget(hot, AutoIdKind::Int4, max - 6, 0, TimeoutBudget::empty())
      .await?;
    let first = cache
      .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(first, max - 5);
    assert!(cache.try_rollback_last(hot, first));
    assert_eq!(
      cache.slot_of(hot).map(|slot| (slot.next, slot.end)),
      Some((max - 5, max - 2))
    );

    // The requested batch exceeds the type headroom, so it must fail without
    // discarding the cached window that single-row allocation can still use.
    assert!(matches!(
      cache
        .alloc_batch_budget(hot, AutoIdKind::Int4, 10, 0, TimeoutBudget::empty())
        .await,
      Err(AutoIdErr::Overflow { .. })
    ));
    for offset in 0..4 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
          .await?,
        max - 5 + offset
      );
    }
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn rollback_reclaims_only_the_last_identifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(11);
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert!(cache.try_rollback_last(hot, 1));
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    let second = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(second, 2);
    assert!(!cache.try_rollback_last(hot, 1));
    assert!(cache.try_rollback_last(hot, second));
    assert!(!cache.try_rollback_last(hot, 9_999));
    assert!(cache.invalidate(hot));
    assert!(!cache.try_rollback_last(hot, 1));
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}
