use bounded_dedup::BoundedDedup;

#[test]
fn zero_capacity_disables_retention() {
  let mut dedup = BoundedDedup::new(0);
  assert_eq!(dedup.capacity(), 0);
  assert!(dedup.is_empty());
  assert!(!dedup.insert(1_u64));
  assert!(!dedup.insert(1_u64));
  assert!(!dedup.contains(&1));
  assert_eq!(dedup.len(), 0);
  assert_eq!(dedup.iter().count(), 0);
}

#[test]
fn fifo_eviction_and_duplicate_semantics() {
  let mut dedup = BoundedDedup::new(2);
  assert_eq!(dedup.capacity(), 2);
  assert!(dedup.insert(1));
  assert!(dedup.insert(2));
  assert!(!dedup.insert(1));
  assert_eq!(dedup.len(), 2);
  assert_eq!(dedup.iter().copied().collect::<Vec<_>>(), vec![1, 2]);

  assert!(dedup.insert(3));
  assert!(!dedup.contains(&1));
  assert!(dedup.contains(&2));
  assert!(dedup.contains(&3));
  assert_eq!(dedup.iter().copied().collect::<Vec<_>>(), vec![2, 3]);

  assert!(dedup.insert(1));
  assert!(!dedup.contains(&2));
  assert_eq!(dedup.iter().copied().collect::<Vec<_>>(), vec![3, 1]);
}

#[test]
fn capacity_one_keeps_latest_key() {
  let mut dedup = BoundedDedup::new(1);
  assert!(dedup.insert("a"));
  assert!(!dedup.insert("a"));
  assert!(dedup.insert("b"));
  assert!(!dedup.contains(&"a"));
  assert_eq!(dedup.iter().copied().collect::<Vec<_>>(), vec!["b"]);
}
