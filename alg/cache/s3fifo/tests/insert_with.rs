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
