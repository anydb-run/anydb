//! Fixed-capacity least-recently-used map.

use anydb_base::BoundedLru;

#[test]
fn recency_orders_eviction() {
  let mut lru = BoundedLru::new(2).unwrap();
  assert!(lru.is_empty());
  assert_eq!(lru.insert(String::from("a"), 1), None);
  assert_eq!(lru.insert(String::from("b"), 2), None);
  assert_eq!(lru.get("a"), Some(&1));
  // `b` is now the least recently used entry.
  assert_eq!(lru.insert(String::from("c"), 3), Some(2));
  assert!(!lru.contains("b"));
  assert!(lru.contains("a"));
  assert!(lru.contains("c"));
  assert_eq!(lru.len(), 2);
}

#[test]
fn replace_and_remove_keep_the_index_consistent() {
  let mut lru = BoundedLru::new(2).unwrap();
  lru.insert(String::from("a"), 1);
  assert_eq!(lru.insert(String::from("a"), 9), Some(1));
  assert_eq!(lru.peek("a"), Some(&9));
  assert_eq!(lru.remove("a"), Some(9));
  assert!(lru.is_empty());
  assert_eq!(lru.remove("a"), None);
  // The freed slot is reused instead of growing the vector.
  lru.insert(String::from("b"), 2);
  assert_eq!(lru.len(), 1);
}

#[test]
fn reclaim_trims_to_half_and_releases_state() {
  let mut lru = BoundedLru::new(4).unwrap();
  for index in 0..4_u32 {
    lru.insert(index.to_string(), index);
  }
  assert!(lru.needs_reclaim());
  lru.reclaim();
  assert_eq!(lru.len(), 2);
  assert!(!lru.needs_reclaim());
  lru.clear();
  assert!(lru.is_empty());
}
