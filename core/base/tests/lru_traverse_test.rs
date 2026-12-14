//! BoundedLru traversal and predicate removal.

use std::error::Error;

use anydb_base::BoundedLru;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn for_each_visits_entries_in_recency_order() -> TestResult {
  let lru = BoundedLru::new(3)?;
  assert!(lru.insert(1_u32, 10_u32).is_none());
  assert!(lru.insert(2, 20).is_none());
  assert!(lru.insert(3, 30).is_none());
  assert_eq!(lru.get(&1), Some(10));

  let mut seen = Vec::new();
  lru.for_each(|key, value| seen.push((*key, *value)));
  assert_eq!(seen, vec![(1, 10), (3, 30), (2, 20)]);
  assert_eq!(lru.len(), 3);
  assert!(lru.slot_cnt() <= lru.capacity());
  Ok(())
}

#[test]
fn remove_where_returns_matching_pairs() -> TestResult {
  let lru = BoundedLru::new(4)?;
  for key in 0_u32..4 {
    assert!(lru.insert(key, key * 10).is_none());
  }
  let removed = lru.remove_where(|_, value| *value >= 20);
  let mut removed = removed;
  removed.sort_by_key(|(key, _)| *key);
  assert_eq!(removed, vec![(2, 20), (3, 30)]);
  assert_eq!(lru.len(), 2);
  assert!(lru.remove_where(|_, _| false).is_empty());
  Ok(())
}
