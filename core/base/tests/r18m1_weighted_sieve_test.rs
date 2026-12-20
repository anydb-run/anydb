use std::{
  cell::{Cell, RefCell},
  rc::{Rc, Weak},
};

use anydb_base::WeightedSieve;

type SpyCache = WeightedSieve<u64, Rc<DropSpy>>;

struct DropSpy {
  cache: Rc<RefCell<Weak<SpyCache>>>,
  dropped: Rc<Cell<usize>>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    // Re-enter the live cache during drop; must not panic with RefCell borrow error.
    if let Some(cache) = self.cache.borrow().upgrade() {
      let _ = cache.len();
    }
    self.dropped.set(self.dropped.get() + 1);
  }
}

#[test]
fn weighted_sieve_enforces_entry_and_byte_caps() {
  let cache: WeightedSieve<u64, u64> = WeightedSieve::new(4, 100).unwrap();
  assert_eq!(cache.capacity(), 4);
  assert_eq!(cache.max_bytes(), 100);
  assert!(cache.is_empty());

  assert!(cache.insert(1, 10, 40).is_empty());
  assert!(cache.insert(2, 20, 40).is_empty());
  assert_eq!(cache.size_bytes(), 80);
  assert_eq!(cache.len(), 2);

  // Inserting weight 30 forces eviction to keep size_bytes <= 100.
  let evicted = cache.insert(3, 30, 30);
  assert_eq!(evicted.len(), 1);
  assert_eq!(cache.size_bytes(), 70);
  assert_eq!(cache.len(), 2);

  // Entry cap still applies even when weights are small.
  let _ = cache.insert(4, 40, 1);
  let _ = cache.insert(5, 50, 1);
  let evicted = cache.insert(6, 60, 1);
  assert_eq!(evicted.len(), 1);
  assert!(cache.len() <= 4);
  assert!(cache.size_bytes() <= 100);
}

#[test]
fn weighted_sieve_is_scan_resistant_and_tracks_replacements() {
  let cache: WeightedSieve<u64, u64> = WeightedSieve::new(4, 40).unwrap();
  assert!(cache.insert(1, 100, 10).is_empty());
  assert!(cache.insert(2, 200, 10).is_empty());
  assert!(cache.insert(3, 300, 10).is_empty());
  assert!(cache.insert(4, 400, 10).is_empty());

  // Mark key 1 as hot (visited = true).
  assert_eq!(cache.get(&1), Some(100));

  // Scan keys 10..13; hot key 1 should survive while cold keys rotate out.
  for k in 10..13 {
    let _ = cache.insert(k, k * 10, 10);
  }
  assert_eq!(cache.peek(&1), Some(100));
  assert_eq!(cache.size_bytes(), 40);

  // Replace existing key with a larger weight.
  let evicted = cache.insert(1, 101, 25);
  assert!(!evicted.is_empty());
  assert_eq!(cache.peek(&1), Some(101));
  assert_eq!(cache.weight_of(&1), Some(25));
  assert!(cache.size_bytes() <= 40);

  // Oversized insert removes old entry for key 1 and never breaches max_bytes.
  let evicted = cache.insert(1, 999, 100);
  assert_eq!(evicted.len(), 2);
  assert!(!cache.contains(&1));
  assert!(cache.size_bytes() <= 40);
}

#[test]
fn weighted_sieve_reclaim_remove_and_reentrant_drop() {
  let cache: Rc<WeightedSieve<u64, Rc<DropSpy>>> = Rc::new(WeightedSieve::new(8, 80).unwrap());
  let cache_slot = Rc::new(RefCell::new(Rc::downgrade(&cache)));
  let dropped = Rc::new(Cell::new(0));
  for k in 0..8 {
    let spy = Rc::new(DropSpy {
      cache: Rc::clone(&cache_slot),
      dropped: Rc::clone(&dropped),
    });
    let _ = cache.insert(k, spy, 10);
  }
  assert_eq!(cache.len(), 8);
  assert_eq!(cache.size_bytes(), 80);

  assert!(cache.needs_reclaim());
  let evicted = cache.reclaim();
  assert_eq!(evicted.len(), 4);
  drop(evicted);
  assert_eq!(cache.len(), 4);
  assert_eq!(cache.size_bytes(), 40);

  let removed = cache.remove_where(|k, _| *k % 2 == 0);
  let remaining = cache.len();
  drop(removed);
  assert!(remaining < 4);

  cache.clear();
  assert!(cache.is_empty());
  assert_eq!(cache.size_bytes(), 0);
  assert_eq!(dropped.get(), 8);
}

#[test]
fn weighted_sieve_cold_burst_stays_within_byte_budget() {
  let max_bytes = 64 * 1024;
  let cache: WeightedSieve<u64, Vec<u8>> = WeightedSieve::with_bytes(max_bytes).unwrap();
  for k in 0..50_000_u64 {
    let weight = 64 + ((k as usize) % 256);
    let _ = cache.insert(k, Vec::new(), weight);
    assert!(cache.size_bytes() <= max_bytes);
  }
  assert!(cache.size_bytes() <= max_bytes);
  assert!(!cache.is_empty());
}
