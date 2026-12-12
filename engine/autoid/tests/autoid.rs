//! Adaptive window sizing, bounded caching and zero-gap rollback behaviour.

pub mod support;
use std::{cell::Cell, error};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache, FetchReq,
  Result as AutoResult,
};
use anydb_base::{SQLSTATE_NUMERIC_OUT_OF_RANGE, TimeoutBudget};
use hio::MockRuntime;
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

/// In-memory store with deterministic pause and failure hooks for one call.
struct MockStore {
  inner: MemAutoIdStore,
  pause_after_fetch: Cell<bool>,
  fail_next_fetch: Cell<bool>,
}

impl MockStore {
  fn new() -> Self {
    Self {
      inner: MemAutoIdStore::new(),
      pause_after_fetch: Cell::new(false),
      fail_next_fetch: Cell::new(false),
    }
  }

  fn pause_next_fetch(&self) {
    self.pause_after_fetch.set(true);
  }

  fn fail_next_fetch(&self) {
    self.fail_next_fetch.set(true);
  }

  fn fetch_cnt(&self) -> u64 {
    self.inner.fetch_cnt()
  }
}

impl AutoIdStore for MockStore {
  async fn fetch_add(&self, req: FetchReq, budget: TimeoutBudget) -> AutoResult<(i64, i64, u64)> {
    if self.fail_next_fetch.replace(false) {
      return Err(AutoIdErr::Config {
        reason: "injected fetch failure",
      });
    }
    let window = self.inner.fetch_add(req, budget).await?;
    if self.pause_after_fetch.replace(false) {
      hio::yield_now().await;
    }
    Ok(window)
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self.inner.rebase(key, min_next_val, type_max, budget).await
  }

  async fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self
      .inner
      .force_rebase(key, next_val, type_max, budget)
      .await
  }

  async fn reset(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self.inner.reset(key, next_val, type_max, budget).await
  }

  async fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove(key, budget).await
  }

  async fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> AutoResult<()> {
    self
      .inner
      .remove_table(tenant_id, db_id, table_id, budget)
      .await
  }

  async fn remove_tenant(&self, tenant_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_tenant(tenant_id, budget).await
  }

  async fn remove_db(&self, tenant_id: u64, db_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_db(tenant_id, db_id, budget).await
  }
}

/// Builds one column key with `table_id` zero so the sequence id survives.
fn column(tenant_id: u64, db_id: u64, seq_id: u64) -> AutoIdKey {
  AutoIdKey::column(
    tenant_id,
    db_id,
    0,
    u32::try_from(seq_id).expect("sequence id must fit a column id"),
  )
  .expect("column key")
}

fn key(seq_id: u64) -> AutoIdKey {
  column(1, 1, seq_id)
}

fn cache() -> AutoResult<BoundedAutoIdCache<MockStore>> {
  BoundedAutoIdCache::new(MockStore::new(), AutoIdCfg::default())
}

fn ttl() -> u64 {
  AutoIdCfg::default().ttl_ms
}

#[test]
fn system_and_column_key_use_disjoint_namespace() -> TestResult {
  let system = AutoIdKey::system(AutoIdKind::Int8, 1, 1);
  assert_eq!(system.seq_id(), anydb_autoid::SYS_DOMAIN_FLAG | 2);
  // Even a tiny column id stays out of the system domain.
  let column = AutoIdKey::column(1, 1, 0, 0).expect("column key");
  assert_eq!(column.seq_id(), 0);
  assert_eq!(column.seq_id() & anydb_autoid::SYS_DOMAIN_FLAG, 0);
  let serial = AutoIdKey::column(1, 1, 42, 1_000).expect("column key");
  assert_eq!(serial.seq_id(), 42_u64 << 32 | 1_000);
  assert_eq!(serial.seq_id() & anydb_autoid::SYS_DOMAIN_FLAG, 0);
  // Distinct table/column pairs never share a sequence.
  assert_ne!(
    serial,
    AutoIdKey::column(1, 1, 42, 1_001).expect("column key")
  );
  assert_ne!(
    serial,
    AutoIdKey::column(1, 1, 43, 1_000).expect("column key")
  );
  Ok(())
}

#[test]
fn column_key_rejects_a_table_id_above_the_injective_range() -> TestResult {
  let table_id = AutoIdKey::MAX_COLUMN_TABLE_ID + 1;
  assert!(matches!(
    AutoIdKey::column(1, 1, table_id, 1),
    Err(AutoIdErr::Overflow { max }) if max == AutoIdKey::MAX_COLUMN_TABLE_ID as i64
  ));
  let edge =
    AutoIdKey::column(1, 1, AutoIdKey::MAX_COLUMN_TABLE_ID, u32::MAX).expect("edge column key");
  assert_eq!(edge.seq_id() >> 32, AutoIdKey::MAX_COLUMN_TABLE_ID);
  assert_eq!(edge.seq_id() & u32::MAX as u64, u32::MAX as u64);
  assert_eq!(edge.seq_id() & anydb_autoid::SYS_DOMAIN_FLAG, 0);
  Ok(())
}

#[test]
fn cold_start_and_exhaust_doubling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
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
    let cache = cache()?;
    let hot = key(2);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 16);
    assert!(cache.try_rollback_last(hot, 9));

    let id = cache.alloc_one(hot, AutoIdKind::Int8, ttl() + 1).await?;
    assert_eq!(id, 25);
    assert_eq!(cache.slot_of(hot).map_or(0, |slot| slot.step), 8);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn ttl_beyond_two_window_resets_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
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
      .alloc_one(hot, AutoIdKind::Int8, ttl() * 2 + 1)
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
    let cache = cache()?;
    let hot = key(4);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 9);
    for _ in 0..7 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }

    let id = cache.alloc_one(hot, AutoIdKind::Int8, ttl() + 1).await?;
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
    let cache = cache()?;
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

    let id = cache.alloc_one(hot, AutoIdKind::Int8, ttl() + 1).await?;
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
    let cache = cache()?;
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
    let cache = cache()?;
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
    let cache = cache()?;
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
    let cache = cache()?;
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
fn batch_near_type_max_keeps_remaining_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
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
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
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
    let cache = cache()?;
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
    let cache = cache()?;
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
      .rebase(other, 500, i64::MAX, TimeoutBudget::empty())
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
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    for seq in 0..10_000 {
      cache.alloc_one(key(seq), AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.len(), 64);
    assert!(cache.slot_cnt() <= 64);
    assert!(cache.slot_of(key(9_999)).is_some());
    assert!(cache.slot_of(key(0)).is_none());

    assert_eq!(cache.reclaim(16), 48);
    assert_eq!(cache.len(), 16);
    assert_eq!(cache.sweep_expired(ttl() + 1), 16);
    assert!(cache.is_empty());

    for seq in 0..8 {
      cache
        .alloc_one(column(1, 1, seq), AutoIdKind::Int8, 0)
        .await?;
      cache
        .alloc_one(column(2, 1, seq), AutoIdKind::Int8, 0)
        .await?;
    }
    assert_eq!(cache.invalidate_tenant(1), 8);
    assert_eq!(cache.len(), 8);
    assert!(cache.slot_of(column(2, 1, 0)).is_some());
    assert!(cache.slot_of(column(1, 1, 0)).is_none());

    for seq in 0..4 {
      cache
        .alloc_one(column(3, 1, seq), AutoIdKind::Int8, 0)
        .await?;
      cache
        .alloc_one(column(3, 2, seq), AutoIdKind::Int8, 0)
        .await?;
    }
    assert_eq!(cache.invalidate_db(3, 1), 4);
    assert!(cache.slot_of(column(3, 1, 0)).is_none());
    assert!(cache.slot_of(column(3, 2, 0)).is_some());
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn single_flight_shares_one_store_call() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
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
fn rebase_after_a_durable_reset_does_not_spin_refill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
    let hot = key(19);
    for _ in 0..8 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert_eq!(cache.store().fetch_cnt(), 1);
    // Another node resets the durable watermark; the cached cursor must follow
    // the durable value instead of issuing one refill per cached step.
    cache.store().remove(hot, TimeoutBudget::empty()).await?;
    cache.rebase(hot, AutoIdKind::Int8, 0, 0).await?;
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 1);
    assert_eq!(cache.store().fetch_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn reset_fence_discards_a_stale_in_flight_refill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
    let hot = key(20);
    cache.store().pause_next_fetch();
    // The refill reserves `1..=8` and parks before installing. The concurrent
    // reset moves the durable watermark to 500, so the stale window must be
    // discarded instead of handing out `1` again.
    let (allocated, watermark) = hio::join(
      cache.alloc_one(hot, AutoIdKind::Int8, 0),
      cache.rebase(hot, AutoIdKind::Int8, 500, 0),
    )
    .await;
    assert_eq!(watermark?, 500);
    let id = allocated?;
    assert!(id > 500, "stale window escaped the reset fence: {id}");
    assert_eq!(cache.store().fetch_cnt(), 2);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn reset_rewrites_the_watermark_downward() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
    let hot = key(21);
    for _ in 0..32 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
    }
    assert!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await? > 32);
    let watermark = cache
      .reset_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty())
      .await?;
    assert_eq!(watermark, 0);
    assert!(cache.slot_of(hot).is_none());
    assert_eq!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await?, 1);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn force_rebase_never_lowers_a_reserved_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
    let hot = key(22);
    for _ in 0..32 {
      cache.alloc_one(hot, AutoIdKind::Int8, 0).await?;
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
    assert!(cache.alloc_one(hot, AutoIdKind::Int8, 0).await? > reserved);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn remove_db_drops_only_one_database() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = cache()?;
    let first = column(1, 2, 1);
    let second = column(2, 2, 1);
    cache.alloc_one(first, AutoIdKind::Int8, 0).await?;
    cache.alloc_one(second, AutoIdKind::Int8, 0).await?;
    cache.remove_db_budget(1, 2, TimeoutBudget::empty()).await?;
    assert!(cache.slot_of(first).is_none());
    assert!(cache.slot_of(second).is_some());
    assert_eq!(cache.alloc_one(first, AutoIdKind::Int8, 0).await?, 1);
    assert_eq!(cache.alloc_one(second, AutoIdKind::Int8, 0).await?, 2);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn failed_cold_fetch_keeps_a_healthy_tail_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AutoIdCfg {
      max_entry: 2,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(MockStore::new(), cfg)?;
    cache.alloc_one(key(30), AutoIdKind::Int8, 0).await?;
    cache.alloc_one(key(31), AutoIdKind::Int8, 0).await?;
    cache.store().fail_next_fetch();
    assert!(cache.alloc_one(key(32), AutoIdKind::Int8, 0).await.is_err());
    // A failed cold refill must not evict the least recently used healthy slot.
    assert!(cache.slot_of(key(30)).is_some());
    assert!(cache.slot_of(key(31)).is_some());
    assert!(cache.slot_of(key(32)).is_none());
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn oversized_min_count_is_rejected_instead_of_truncated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}
