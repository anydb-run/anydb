//! Adaptive window sizing, bounded caching and zero-gap rollback behaviour.

use std::error;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache, DEFAULT_TTL_MS,
  MemAutoIdStore,
};
use anydb_base::SQLSTATE_NUMERIC_OUT_OF_RANGE;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn key(seq_id: u64) -> AutoIdKey {
  AutoIdKey::new(1, 1, seq_id)
}

#[test]
fn cold_start_and_exhaust_doubling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(1);
    let mut next_id = 1i64;
    for _ in 0..8 {
      assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, next_id);
      next_id += 1;
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    assert_eq!(cache.slot_of(hot).map(|slot| slot.step), Some(8));

    let mut step = 8u64;
    let mut now_ms = 1u64;
    while step < 32_768 {
      assert_eq!(
        cache.alloc_one(hot, AutoIdKind::Int8, now_ms).await?,
        next_id
      );
      next_id += 1;
      let new_step = cache.slot_of(hot).map_or(0, |slot| slot.step);
      assert_eq!(new_step, step * 2);
      step = new_step;
      for _ in 1..step {
        assert_eq!(
          cache.alloc_one(hot, AutoIdKind::Int8, now_ms).await?,
          next_id
        );
        next_id += 1;
      }
      now_ms += 1;
    }
    assert_eq!(step, 32_768);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 32_768);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn ttl_with_zero_used_resets_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(2);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    assert!(cache.try_rollback_last(hot, 9));

    let id = cache
      .alloc_one(hot, AutoIdKind::Int8, DEFAULT_TTL_MS + 1)
      .await?;
    assert_eq!(id, 25);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 8);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn ttl_beyond_two_windows_resets_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(3);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    for _ in 0..7 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);

    let id = cache
      .alloc_one(hot, AutoIdKind::Int8, DEFAULT_TTL_MS * 2 + 1)
      .await?;
    assert_eq!(id, 25);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 8);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn ttl_half_used_keeps_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(4);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    for _ in 0..7 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }

    let id = cache
      .alloc_one(hot, AutoIdKind::Int8, DEFAULT_TTL_MS + 1)
      .await?;
    assert_eq!(id, 25);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn ttl_under_half_used_shrinks_one_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(5);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    for _ in 0..15 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 25);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 32);
    for _ in 0..9 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }

    let id = cache
      .alloc_one(hot, AutoIdKind::Int8, DEFAULT_TTL_MS + 1)
      .await?;
    assert_eq!(id, 57);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn int4_headroom_never_crosses_i32_max() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(6);
    let max = i32::MAX as i64;
    cache.rebase(hot, AutoIdKind::Int4, max - 4, 0).await?;

    for offset in 1..=4 {
      assert_eq!(
        cache.alloc_one(hot, AutoIdKind::Int4, 0).await?,
        max - 4 + offset
      );
    }
    let err = match cache.alloc_one(hot, AutoIdKind::Int4, 0).await {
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
  })?;
  Ok(())
}

#[test]
fn int4_step_is_capped_at_max_step_i32() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(7);
    let mut next_id = 1i64;
    for _ in 0..8 {
      assert_eq!(cache.alloc_one(hot, AutoIdKind::Int4, 0).await?, next_id);
      next_id += 1;
    }
    let mut step = 8u64;
    let mut now_ms = 1u64;
    while step < 4_096 {
      assert_eq!(
        cache.alloc_one(hot, AutoIdKind::Int4, now_ms).await?,
        next_id
      );
      next_id += 1;
      step = cache.slot_of(hot).map_or(0, |slot| slot.step);
      for _ in 1..step {
        assert_eq!(
          cache.alloc_one(hot, AutoIdKind::Int4, now_ms).await?,
          next_id
        );
        next_id += 1;
      }
      now_ms += 1;
    }
    assert_eq!(step, 4_096);
    assert_eq!(
      cache.alloc_one(hot, AutoIdKind::Int4, now_ms).await?,
      next_id
    );
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 4_096);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn alloc_batch_jumps_in_one_store_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(8);
    assert_eq!(
      cache.alloc_batch(hot, AutoIdKind::Int8, 100, 0).await?,
      1..=100
    );
    assert_eq!(cache.store().fetch_cnt(), 1);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 128);
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 101);
    assert_eq!(cache.store().fetch_cnt(), 1);

    let short = key(9);
    assert_eq!(
      cache.alloc_batch(short, AutoIdKind::Int8, 3, 0).await?,
      1..=3
    );
    assert_eq!(
      cache.alloc_batch(short, AutoIdKind::Int8, 10, 0).await?,
      9..=18
    );
    assert_eq!(cache.store().fetch_cnt(), 3);

    let large = key(10);
    assert_eq!(
      cache
        .alloc_batch(large, AutoIdKind::Int8, 40_000, 0)
        .await?,
      1..=40_000
    );
    assert_eq!(cache.store().fetch_cnt(), 4);
    // A one-off oversized batch must not persist an oversized adaptive step.
    assert_eq!(cache.slot_of(large).map_or(0, |slot| slot.step), 32_768);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn kind_change_discards_the_cached_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(16);
    let max = i32::MAX as i64;
    cache.rebase(hot, AutoIdKind::Int8, max + 10, 0).await?;
    let range = cache.alloc_batch(hot, AutoIdKind::Int8, 4, 0).await?;
    assert_eq!(*range.start(), max + 11);

    let err = match cache.alloc_one(hot, AutoIdKind::Int4, 0).await {
      Ok(id) => {
        return Err(AutoIdErr::BadCount {
          count: u64::try_from(id).unwrap_or(0),
        });
      }
      Err(err) => err,
    };
    assert!(matches!(err, AutoIdErr::Overflow { .. }));
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn batch_near_type_max_keeps_remaining_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(17);
    let max = i32::MAX as i64;
    cache.rebase(hot, AutoIdKind::Int4, max - 4, 0).await?;
    assert!(matches!(
      cache.alloc_batch(hot, AutoIdKind::Int4, 10, 0).await,
      Err(AutoIdErr::Overflow { .. })
    ));
    // The short final reservation stays cached for single-row allocation.
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int4, 0).await?, max - 3);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn batch_overflow_preserves_cached_short_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AutoIdCfg {
      min_step: 4,
      max_step: 4,
      max_step_i32: 4,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), cfg)?;
    let hot = key(18);
    let max = i32::MAX as i64;
    cache.rebase(hot, AutoIdKind::Int4, max - 6, 0).await?;
    let first = cache.alloc_one(hot, AutoIdKind::Int4, 0).await?;
    assert_eq!(first, max - 5);
    assert!(cache.try_rollback_last(hot, first));
    assert_eq!(
      cache.slot_of(hot).map(|slot| (slot.next, slot.end)),
      Some((max - 5, max - 2))
    );

    // The requested batch exceeds the type headroom, so it must fail without
    // discarding the cached window that single-row allocation can still use.
    assert!(matches!(
      cache.alloc_batch(hot, AutoIdKind::Int4, 10, 0).await,
      Err(AutoIdErr::Overflow { .. })
    ));
    for offset in 0..4 {
      assert_eq!(
        cache.alloc_one(hot, AutoIdKind::Int4, 0).await?,
        max - 5 + offset
      );
    }
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn rollback_reclaims_only_the_last_identifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(11);
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 1);
    assert!(cache.try_rollback_last(hot, 1));
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 1);
    let second = cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    assert_eq!(second, 2);
    assert!(!cache.try_rollback_last(hot, 1));
    assert!(cache.try_rollback_last(hot, second));
    assert!(!cache.try_rollback_last(hot, 9_999));
    assert!(cache.invalidate(hot));
    assert!(!cache.try_rollback_last(hot, 1));
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn rebase_never_reuses_an_explicit_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(12);
    cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    let watermark = cache.rebase(hot, AutoIdKind::Int8, 1_000, 0).await?;
    assert!(watermark >= 1_000);
    let next = cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    assert!(next > 1_000);

    let other = key(13);
    cache.alloc_one(other, AutoIdKind::Int8, 0).await?;
    let moved = cache
      .store()
      .rebase(other, 500, i64::MAX, anydb_base::TimeoutBudget::empty())
      .await?;
    assert_eq!(moved, 500);
    cache.rebase(other, AutoIdKind::Int8, 100, 0).await?;
    let after = cache.alloc_one(other, AutoIdKind::Int8, 0).await?;
    assert!(after > 500);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn bounded_cache_evicts_reclaims_and_invalidates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AutoIdCfg {
      max_entry: 64,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), cfg)?;
    for seq in 0..10_000 {
      cache.alloc_one(key(seq), AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.len(), 64);
    assert!(cache.slot_cnt() <= 64);
    assert!(cache.slot_of(key(9_999)).is_some());
    assert!(cache.slot_of(key(0)).is_none());

    assert_eq!(cache.reclaim(16), 48);
    assert_eq!(cache.len(), 16);
    assert_eq!(cache.sweep_expired(DEFAULT_TTL_MS + 1), 16);
    assert!(cache.is_empty());

    for seq in 0..8 {
      cache
        .alloc_one(AutoIdKey::new(1, 1, seq), AutoIdKind::Int8, 0)
        .await?;
      cache
        .alloc_one(AutoIdKey::new(2, 1, seq), AutoIdKind::Int8, 0)
        .await?;
    }
    assert_eq!(cache.invalidate_tenant(1), 8);
    assert_eq!(cache.len(), 8);
    assert!(cache.slot_of(AutoIdKey::new(2, 1, 0)).is_some());
    assert!(cache.slot_of(AutoIdKey::new(1, 1, 0)).is_none());
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn single_flight_shares_one_store_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let cold = key(14);
    cache.store().pause_next_fetch();
    let ((a, b), (c, d)) = hio::join(
      hio::join(
        cache.alloc_one(cold, AutoIdKind::Int8, 0),
        cache.alloc_one(cold, AutoIdKind::Int8, 0),
      ),
      hio::join(
        cache.alloc_one(cold, AutoIdKind::Int8, 0),
        cache.alloc_one(cold, AutoIdKind::Int8, 0),
      ),
    )
    .await;
    let mut id_li = [a?, b?, c?, d?];
    id_li.sort_unstable();
    assert_eq!(id_li, [1, 2, 3, 4]);
    assert_eq!(cache.store().fetch_cnt(), 1);

    let exhausted = key(15);
    for _ in 0..8 {
      cache.alloc_one(exhausted, AutoIdKind::Int8, 0).await?;
    }
    cache.store().pause_next_fetch();
    let ((a, b), (c, d)) = hio::join(
      hio::join(
        cache.alloc_one(exhausted, AutoIdKind::Int8, 0),
        cache.alloc_one(exhausted, AutoIdKind::Int8, 0),
      ),
      hio::join(
        cache.alloc_one(exhausted, AutoIdKind::Int8, 0),
        cache.alloc_one(exhausted, AutoIdKind::Int8, 0),
      ),
    )
    .await;
    let mut id_li = [a?, b?, c?, d?];
    id_li.sort_unstable();
    assert_eq!(id_li, [9, 10, 11, 12]);
    assert_eq!(cache.store().fetch_cnt(), 3);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn rebase_after_a_durable_reset_does_not_spin_refills() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    let hot = key(19);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    // Another node resets the durable watermark; the cached cursor must follow
    // the durable value instead of issuing one refill per cached step.
    cache
      .store()
      .remove(hot, anydb_base::TimeoutBudget::empty())
      .await?;
    cache.rebase(hot, AutoIdKind::Int8, 0, 0).await?;
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 1);
    assert_eq!(cache.store().fetch_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}
