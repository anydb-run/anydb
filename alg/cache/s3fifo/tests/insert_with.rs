use aok::{OK, Void};
use s3fifo::S3Fifo;

#[test]
fn insert_with_reports_evicted_keys_and_skips_explicit_invalidation() -> Void {
  let mut cache = S3Fifo::new(200);
  let mut evicted = Vec::new();
  for i in 0_u32..2 {
    assert!(cache.insert_with(i, format!("v{i}"), 100, |k| evicted.push(*k)));
  }
  assert!(evicted.is_empty());

  assert!(cache.insert_with(2, "v2".to_owned(), 100, |k| evicted.push(*k)));
  assert_eq!(evicted, vec![0]);
  assert!(cache.peek(&0).is_none());

  evicted.clear();
  assert!(cache.insert_with(1, "v1b".to_owned(), 100, |k| evicted.push(*k)));
  assert!(evicted.is_empty());
  assert_eq!(cache.peek(&1).map(String::as_str), Some("v1b"));

  assert!(!cache.insert_with(2, "too_big".to_owned(), 300, |k| evicted.push(*k)));
  assert!(evicted.is_empty());
  assert!(cache.peek(&2).is_none());

  evicted.clear();
  cache.set_max_byte_with(50, |k| evicted.push(*k));
  assert_eq!(evicted, vec![1]);
  assert!(cache.is_empty());
  OK
}

#[test]
fn zero_weight_entries_are_bounded_by_max_entry() -> Void {
  let mut cache = S3Fifo::with_limits(1024, 5);
  assert_eq!(cache.max_entry(), 5);
  let mut evicted = Vec::new();
  for i in 0_u32..12 {
    assert!(cache.insert_with(i, i, 0, |k| evicted.push(*k)));
    assert!(cache.len() <= 5);
  }
  assert_eq!(cache.len(), 5);
  assert_eq!(cache.used_byte(), 0);
  assert_eq!(evicted.len(), 7);

  cache.set_max_entry_with(3, |k| evicted.push(*k));
  assert_eq!(cache.max_entry(), 3);
  assert_eq!(cache.len(), 3);
  assert_eq!(evicted.len(), 9);

  // Default new(0) also bounds unbounded zero-weight growth instead of growing forever.
  let mut min_cache = S3Fifo::new(0);
  let cap = min_cache.max_entry();
  assert!(cap >= 64);
  for i in 0..(cap + 40) {
    assert!(min_cache.insert(i, i, 0));
    assert!(min_cache.len() <= cap);
  }
  assert_eq!(min_cache.len(), cap);
  assert_eq!(min_cache.used_byte(), 0);
  OK
}
