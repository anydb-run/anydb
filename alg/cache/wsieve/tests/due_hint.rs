use core::cell::Cell;

use wsieve::{DEFAULT_DUE_HINT_CAP, DueHintCache};

#[test]
fn clone_handles_share_hints_and_invalidation() {
  let cache = DueHintCache::<u64>::new(8);
  let sibling = cache.clone();
  assert_eq!(cache.get(&1), None);
  cache.put(1, Some(250));
  assert_eq!(sibling.get(&1), Some(Some(250)));
  cache.put(2, None);
  assert_eq!(sibling.get(&2), Some(None));

  sibling.invalidate(&1);
  assert_eq!(cache.get(&1), None);
  assert_eq!(cache.len(), 1);
  sibling.clear();
  assert!(cache.is_empty());
  assert_eq!(cache.capacity(), 8);
}

#[test]
fn cache_entries_stay_bounded_after_million_tenant_writes() {
  const TENANT_CNT: u64 = 1_000_000;
  let cache = DueHintCache::<u64>::new(DEFAULT_DUE_HINT_CAP);
  for tenant_raw in 1..=TENANT_CNT {
    cache.put(tenant_raw, Some(tenant_raw));
    assert!(
      cache.len() <= cache.capacity(),
      "cache exceeded configured capacity at tenant {tenant_raw}"
    );
  }
  assert_eq!(cache.capacity(), DEFAULT_DUE_HINT_CAP);
  assert_eq!(cache.len(), DEFAULT_DUE_HINT_CAP);
}

#[test]
fn zero_capacity_is_clamped_to_single_entry() {
  let hits = Cell::new(0);
  let cache = DueHintCache::<u64>::new(0);
  cache.put(1, Some(1));
  cache.put(2, Some(2));
  if cache.get(&2).is_some() {
    hits.set(hits.get() + 1);
  }
  assert_eq!(cache.capacity(), 1);
  assert_eq!(cache.len(), 1);
  assert_eq!(hits.get(), 1);
}
