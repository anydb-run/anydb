use anydb_cache_mem::S3Fifo;

#[test]
fn sequential_scan_does_not_evict_hot_entries() {
  // 1000-byte budget => ~100-byte small queue, ~900-byte main queue.
  let mut cache = S3Fifo::new(1000);
  for i in 0_u32..5 {
    assert!(cache.insert(i, vec![i as u8; 50], 50));
    // Touch twice so hot entries promote to main with frequency remaining.
    assert!(cache.get(&i).is_some());
    assert!(cache.get(&i).is_some());
  }

  // Trigger promotion to main queue by filling small queue slightly.
  for i in 100_u32..110 {
    assert!(cache.insert(i, vec![0_u8; 50], 50));
  }
  // Keep hot keys warm before giant sequential scan.
  for i in 0_u32..5 {
    assert!(cache.get(&i).is_some());
    assert!(cache.get(&i).is_some());
  }

  // 10x capacity one-hit sequential scan.
  for i in 1000_u32..1200 {
    assert!(cache.insert(i, vec![9_u8; 50], 50));
    assert!(cache.used_byte() <= cache.max_byte());
  }

  for i in 0_u32..5 {
    assert_eq!(cache.peek(&i).map(Vec::len), Some(50), "hot key {i} evicted");
  }
}

#[test]
fn byte_budget_shrink_update_and_remove_stay_exact() {
  let mut cache = S3Fifo::new(300);
  assert!(!cache.insert(99_u32, vec![0_u8; 400], 400));
  assert_eq!(cache.used_byte(), 0);

  assert!(cache.insert(1, vec![1_u8; 100], 100));
  assert!(cache.insert(2, vec![2_u8; 100], 100));
  assert!(cache.insert(3, vec![3_u8; 100], 100));
  assert_eq!(cache.used_byte(), 300);

  assert!(cache.insert(2, vec![7_u8; 120], 120));
  assert!(cache.used_byte() <= 300);

  cache.set_max_byte(150);
  assert!(cache.used_byte() <= 150);

  let _ = cache.remove(&2);
  assert!(cache.used_byte() <= 150);
  cache.clear();
  assert_eq!(cache.used_byte(), 0);
  assert!(cache.is_empty());
}
