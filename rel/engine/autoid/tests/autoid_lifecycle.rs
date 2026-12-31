//! Cache lifecycle, reset fencing, rebase and purge behaviour.

pub mod support;
use std::error;

use anydb_autoid::{AutoIdCfg, AutoIdErr, AutoIdKind, AutoIdStore, BoundedAutoIdCache, FetchReq};
use anydb_base::TimeoutBudget;
use hio::MockRuntime;
use support::{MemAutoIdStore, MockStore, cache, column, key, ttl};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn rebase_never_reuses_an_explicit_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(12);
    cache
      .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    let watermark = cache
      .rebase_budget(hot, AutoIdKind::Int8, 1_000, 0, TimeoutBudget::empty())
      .await?;
    assert!(watermark >= 1_000);
    let next = cache
      .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert!(next > 1_000);

    let other = key(13);
    cache
      .alloc_one_budget(other, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    let moved = cache
      .store()
      .rebase(other, 500, i64::MAX, TimeoutBudget::empty())
      .await?;
    assert_eq!(moved, 500);
    cache
      .rebase_budget(other, AutoIdKind::Int8, 100, 0, TimeoutBudget::empty())
      .await?;
    let after = cache
      .alloc_one_budget(other, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert!(after > 500);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn bounded_cache_evicts_reclaims_and_invalidates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AutoIdCfg {
      max_entry: 64,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    for seq in 0..10_000 {
      cache
        .alloc_one_budget(key(seq), AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(cache.len(), 64);
    assert!(cache.slot_cnt() <= 64);
    let recent = cache
      .slot_of(key(9_999))
      .expect("most recent slot must stay cached");
    assert_eq!(recent.next, 2);
    assert!(recent.end >= 2);
    assert!(cache.slot_of(key(0)).is_none());

    assert_eq!(cache.reclaim(16), 48);
    assert_eq!(cache.len(), 16);
    assert_eq!(cache.sweep_expired(ttl() + 1), 16);
    assert!(cache.is_empty());

    for seq in 0..8 {
      cache
        .alloc_one_budget(
          column(1, 1, seq),
          AutoIdKind::Int8,
          0,
          TimeoutBudget::empty(),
        )
        .await?;
      cache
        .alloc_one_budget(
          column(2, 1, seq),
          AutoIdKind::Int8,
          0,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    assert_eq!(cache.invalidate_org(1), 8);
    assert_eq!(cache.len(), 8);
    assert_eq!(
      cache
        .slot_of(column(2, 1, 0))
        .expect("org 2 slot must survive")
        .next,
      2
    );
    assert!(cache.slot_of(column(1, 1, 0)).is_none());

    for seq in 0..4 {
      cache
        .alloc_one_budget(
          column(3, 1, seq),
          AutoIdKind::Int8,
          0,
          TimeoutBudget::empty(),
        )
        .await?;
      cache
        .alloc_one_budget(
          column(3, 2, seq),
          AutoIdKind::Int8,
          0,
          TimeoutBudget::empty(),
        )
        .await?;
    }
    assert_eq!(cache.invalidate_db(3, 1), 4);
    assert!(cache.slot_of(column(3, 1, 0)).is_none());
    assert_eq!(
      cache
        .slot_of(column(3, 2, 0))
        .expect("db 2 slot must survive")
        .next,
      2
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn single_flight_shares_one_store_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let cold = key(14);
    cache.store().pause_next_fetch();
    let ((a, b), (c, d)) = hio::join(
      hio::join(
        cache.alloc_one_budget(cold, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
        cache.alloc_one_budget(cold, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      ),
      hio::join(
        cache.alloc_one_budget(cold, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
        cache.alloc_one_budget(cold, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      ),
    )
    .await;
    let mut id_li = [a?, b?, c?, d?];
    id_li.sort_unstable();
    assert_eq!(id_li, [1, 2, 3, 4]);
    assert_eq!(cache.store().fetch_cnt(), 1);

    let exhausted = key(15);
    for _ in 0..8 {
      cache
        .alloc_one_budget(exhausted, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    cache.store().pause_next_fetch();
    let ((a, b), (c, d)) = hio::join(
      hio::join(
        cache.alloc_one_budget(exhausted, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
        cache.alloc_one_budget(exhausted, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      ),
      hio::join(
        cache.alloc_one_budget(exhausted, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
        cache.alloc_one_budget(exhausted, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      ),
    )
    .await;
    let mut id_li = [a?, b?, c?, d?];
    id_li.sort_unstable();
    assert_eq!(id_li, [9, 10, 11, 12]);
    assert_eq!(cache.store().fetch_cnt(), 3);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn rebase_after_a_durable_reset_does_not_spin_refill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(19);
    for _ in 0..8 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    // Another node resets the durable watermark; the cached cursor must follow
    // the durable value instead of issuing one refill per cached step.
    cache.store().remove(hot, TimeoutBudget::empty()).await?;
    cache
      .rebase_budget(hot, AutoIdKind::Int8, 0, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(cache.store().fetch_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn reset_fence_discards_a_stale_in_flight_refill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(20);
    cache.store().pause_next_fetch();
    // The refill reserves `1..=8` and parks before installing. The concurrent
    // reset moves the durable watermark to 500, so the stale window must be
    // discarded instead of handing out `1` again.
    let (allocated, watermark) = hio::join(
      cache.alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      cache.rebase_budget(hot, AutoIdKind::Int8, 500, 0, TimeoutBudget::empty()),
    )
    .await;
    assert_eq!(watermark?, 500);
    let id = allocated?;
    assert!(id > 500, "stale window escaped the reset fence: {id}");
    assert_eq!(cache.store().fetch_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn reset_rewrites_the_watermark_downward() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(21);
    for _ in 0..32 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    assert!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?
        > 32
    );
    let watermark = cache
      .reset_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(watermark, 0);
    assert!(cache.slot_of(hot).is_none());
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn empty_slot_refill_follows_a_downward_remote_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AutoIdCfg {
      min_step: 2_000,
      max_step: 2_000,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    let hot = key(23);
    for expected in 1..=2_000 {
      assert_eq!(
        cache
          .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
          .await?,
        expected
      );
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    // Another node truncates with RESTART IDENTITY and no invalidation message
    // reaches this node. The exhausted slot must adopt the authoritative
    // `[1, 2000]` window instead of clamping it against the stale `end`.
    cache
      .store()
      .reset(hot, 0, i64::MAX, TimeoutBudget::empty())
      .await?;
    let fetched = cache.store().fetch_cnt();
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(cache.store().fetch_cnt(), fetched + 1);
    let slot = cache.slot_of(hot).ok_or(AutoIdErr::Config {
      reason: "slot must stay resident",
    })?;
    assert!(slot.has_batch);
    assert_eq!((slot.next, slot.end), (2, 2_000));
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      2
    );
    assert_eq!(cache.store().fetch_cnt(), fetched + 1);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn empty_slot_headroom_ignores_stale_end_after_downward_remote_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AutoIdCfg {
      min_step: 4,
      max_step: 4,
      max_step_i32: 4,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    let hot = key(24);
    let max = i32::MAX as i64;
    cache
      .store()
      .reset(hot, max - 4, i64::MAX, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      max - 3
    );
    // A remote downward reset lands before the type switch is observed.
    cache
      .store()
      .reset(hot, 0, i64::MAX, TimeoutBudget::empty())
      .await?;
    // The type switch marks the slot empty while its stale end sits at the
    // Int4 ceiling; that boundary must not zero out the next reservation's
    // headroom.
    assert_eq!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int4, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn force_rebase_never_lowers_a_reserved_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let hot = key(22);
    for _ in 0..32 {
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?;
    }
    let reserved = cache.slot_of(hot).map_or(0, |slot| slot.end);
    assert!(reserved >= 32);
    let watermark = cache
      .force_rebase_budget(hot, AutoIdKind::Int8, 1, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      watermark, reserved,
      "a forward-only advance must keep the reserved watermark"
    );
    assert!(cache.slot_of(hot).is_none());
    assert!(
      cache
        .alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?
        > reserved
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn remove_db_drops_only_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = cache()?;
    let first = column(1, 2, 1);
    let second = column(2, 2, 1);
    cache
      .alloc_one_budget(first, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    cache
      .alloc_one_budget(second, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    cache.remove_db_budget(1, 2, TimeoutBudget::empty()).await?;
    assert!(cache.slot_of(first).is_none());
    assert_eq!(
      cache.slot_of(second).expect("db 2 slot must survive").next,
      2
    );
    assert_eq!(
      cache
        .alloc_one_budget(first, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      1
    );
    assert_eq!(
      cache
        .alloc_one_budget(second, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?,
      2
    );
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn failed_cold_fetch_keeps_a_healthy_tail_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AutoIdCfg {
      max_entry: 2,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    cache
      .alloc_one_budget(key(30), AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    cache
      .alloc_one_budget(key(31), AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    cache.store().fail_next_fetch();
    assert!(matches!(
      cache
        .alloc_one_budget(key(32), AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await,
      Err(AutoIdErr::Config {
        reason: "injected fetch failure"
      })
    ));
    // A failed cold refill must not evict the least recently used healthy slot.
    assert_eq!(
      cache
        .slot_of(key(30))
        .expect("lru slot 30 must survive")
        .next,
      2
    );
    assert_eq!(
      cache
        .slot_of(key(31))
        .expect("mru slot 31 must survive")
        .next,
      2
    );
    assert!(cache.slot_of(key(32)).is_none());
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}

#[test]
fn oversized_min_count_is_rejected_instead_of_truncated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let store = MemAutoIdStore::new();
    let err = store
      .fetch_add(
        FetchReq::new(key(1), 8, u64::MAX, 1, i64::MAX),
        TimeoutBudget::empty(),
      )
      .await
      .err();
    assert!(matches!(err, Some(AutoIdErr::BadCount { .. })));
    assert_eq!(store.fetch_cnt(), 0);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}
