//! Regression tests for LRU tail eviction and secondary-index invalidation.

pub mod support;
use std::error;

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache};
use anydb_base::TimeoutBudget;
use hio::MockRuntime;
use support::MockStore;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn trim_evicts_lru_tail_and_preserves_hot_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let store = MockStore::new();
    let cfg = AutoIdCfg {
      max_entry: 8,
      min_step: 4,
      max_step: 4,
      ttl_ms: 60_000,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(store, cfg)?;
    let budget = TimeoutBudget::empty();
    let k1 = AutoIdKey::column(1, 1, 10, 1);
    let k2 = AutoIdKey::column(1, 1, 20, 1);
    let k3 = AutoIdKey::column(1, 1, 30, 1);
    let k4 = AutoIdKey::column(1, 1, 40, 1);

    // Populate in order k1 (oldest) -> k4 (newest).
    for k in [k1, k2, k3, k4] {
      let _ = cache
        .alloc_one_budget(k, AutoIdKind::Int8, 0, budget)
        .await?;
    }
    // Touch k1 so it becomes MRU; k2 becomes the oldest tail entry.
    let _ = cache
      .alloc_one_budget(k1, AutoIdKind::Int8, 0, budget)
      .await?;
    let fetch_before = cache.store().fetch_cnt();

    // Trim to 2 entries: must evict k2 and k3, preserving k4 and hot k1.
    let dropped = cache.reclaim(2);
    assert_eq!(dropped, 2);

    let _ = cache
      .alloc_one_budget(k1, AutoIdKind::Int8, 0, budget)
      .await?;
    let _ = cache
      .alloc_one_budget(k4, AutoIdKind::Int8, 0, budget)
      .await?;
    assert_eq!(
      cache.store().fetch_cnt(),
      fetch_before,
      "hot k1 and k4 must stay cached"
    );

    let _ = cache
      .alloc_one_budget(k2, AutoIdKind::Int8, 0, budget)
      .await?;
    assert!(
      cache.store().fetch_cnt() > fetch_before,
      "cold tail k2 must have been evicted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn invalidate_org_and_db_use_secondary_indices() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let store = MockStore::new();
    let cfg = AutoIdCfg {
      max_entry: 16,
      min_step: 4,
      max_step: 4,
      ttl_ms: 60_000,
      ..AutoIdCfg::default()
    };
    let cache = BoundedAutoIdCache::new(store, cfg)?;
    let budget = TimeoutBudget::empty();
    let o1_d1 = AutoIdKey::column(1, 1, 10, 1);
    let o1_d2 = AutoIdKey::column(1, 2, 10, 1);
    let o2_d1 = AutoIdKey::column(2, 1, 10, 1);
    for k in [o1_d1, o1_d2, o2_d1] {
      let _ = cache
        .alloc_one_budget(k, AutoIdKind::Int8, 0, budget)
        .await?;
    }

    assert_eq!(cache.invalidate_org(999), 0);
    assert_eq!(cache.invalidate_db(1, 1), 1);
    assert_eq!(cache.invalidate_org(1), 1);
    let fetch_before = cache.store().fetch_cnt();
    let _ = cache
      .alloc_one_budget(o2_d1, AutoIdKind::Int8, 0, budget)
      .await?;
    assert_eq!(
      cache.store().fetch_cnt(),
      fetch_before,
      "unrelated org 2 must stay cached"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
