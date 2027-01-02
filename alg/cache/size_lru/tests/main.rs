use std::{
  borrow,
  cell::{Cell, RefCell},
  hash::{Hash, Hasher},
  rc::Rc,
};

use aok::{OK, Void};
use log::trace;
#[cfg(feature = "sys-probe")]
use size_lru::SysMemProbe;
use size_lru::{
  AdaptiveBudget, AdaptiveCfg, ENTRY_OVERHEAD, Lhd, MemProbe, NoCache, OnRm, SizeLru,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn total(payload: u32) -> usize {
  payload as usize + ENTRY_OVERHEAD as usize
}

#[test]
fn basic_operations() -> Void {
  trace!("> basic operations");
  let mut cache: Lhd<&str, &str> = Lhd::new(1024);
  cache.set("k1", "v1", 10);
  cache.set("k2", "v2", 20);
  cache.set("k3", "v3", 30);

  assert_eq!(cache.len(), 3);
  assert_eq!(cache.size(), 60 + 3 * ENTRY_OVERHEAD as usize);
  assert_eq!(cache.peek(&"k1"), Some(&"v1"));
  assert_eq!(cache.get(&"k1"), Some(&"v1"));
  assert_eq!(cache.get(&"k2"), Some(&"v2"));
  assert_eq!(cache.get(&"k3"), Some(&"v3"));
  assert_eq!(cache.get(&"missing"), None);

  cache.rm(&"k2");
  assert_eq!(cache.get(&"k2"), None);
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.size(), 40 + 2 * ENTRY_OVERHEAD as usize);
  OK
}

#[test]
fn update_in_place() -> Void {
  let mut cache: Lhd<&str, &str> = Lhd::new(1024);
  cache.set("k", "old", 10);
  assert_eq!(cache.size(), total(10));

  cache.set("k", "new", 20);
  assert_eq!(cache.get(&"k"), Some(&"new"));
  assert_eq!(cache.len(), 1);
  assert_eq!(cache.size(), total(20));
  OK
}

#[test]
fn update_over_capacity_evicts_others() -> Void {
  let max = 2 * total(10);
  let mut cache: Lhd<i32, i32> = Lhd::new(max);
  cache.set(1, 1, 10);
  cache.set(2, 2, 10);
  assert_eq!(cache.size(), max);

  cache.set(1, 11, 50);
  assert_eq!(cache.get(&1), Some(&11));
  assert_eq!(cache.get(&2), None);
  assert_eq!(cache.len(), 1);
  assert!(cache.size() <= max);
  OK
}

#[test]
fn eviction_respects_budget() -> Void {
  let max = 10 * total(10);
  let mut cache: Lhd<i32, i32> = Lhd::new(max);
  (0..10).for_each(|i| cache.set(i, i * 10, 10));
  assert_eq!(cache.size(), max);
  assert_eq!(cache.len(), 10);

  cache.set(100, 1000, 10);
  assert_eq!(cache.get(&100), Some(&1000));
  assert!(cache.len() <= 10);
  assert!(cache.size() <= max);
  let alive = (0..10).filter(|i| cache.peek(i).is_some()).count();
  assert_eq!(alive, 9);
  OK
}

#[test]
fn size_aware_eviction_prefers_large_cold_entry() -> Void {
  let max = 6 * total(10);
  let mut cache: Lhd<i32, i32> = Lhd::new(max);
  (0..5).for_each(|i| {
    cache.set(i, i, 10);
    (0..20).for_each(|_| {
      cache.get(&i);
    });
  });

  // A large entry fits, but leaves no room for another small entry.
  cache.set(100, 100, 100);
  assert_eq!(cache.peek(&100), Some(&100));

  // Refresh the small hot set, then insert one more small entry.
  (0..5).for_each(|_| {
    (0..5).for_each(|i| {
      cache.get(&i);
    });
  });
  cache.set(5, 5, 10);

  assert_eq!(cache.get(&100), None, "cold large entry should be evicted");
  let small_alive = (0..6).filter(|i| cache.peek(i).is_some()).count();
  assert!(
    small_alive >= 4,
    "hot small entries should survive: {small_alive}"
  );
  assert!(cache.size() <= max);
  OK
}

#[test]
fn edge_cases() -> Void {
  let mut cache: Lhd<i32, i32> = Lhd::new(1 + ENTRY_OVERHEAD as usize);
  cache.set(1, 1, 1);
  cache.set(2, 2, 1);
  assert_eq!(cache.get(&1), None);
  assert_eq!(cache.get(&2), Some(&2));
  assert_eq!(cache.len(), 1);

  let mut cache: Lhd<i32, i32> = Lhd::new(0);
  assert!(cache.is_empty());
  cache.rm(&999);
  assert_eq!(cache.size(), 0);

  // Entries larger than the whole budget are not stored.
  let mut cache: Lhd<i32, i32> = Lhd::new(8);
  cache.set(1, 1, 100);
  assert_eq!(cache.get(&1), None);
  assert_eq!(cache.len(), 0);

  // Oversized overwrite removes the existing key.
  let mut cache: Lhd<i32, i32> = Lhd::new(1024);
  cache.set(1, 1, 10);
  assert_eq!(cache.len(), 1);
  cache.set(1, 2, 10_000);
  assert_eq!(cache.get(&1), None);
  assert_eq!(cache.len(), 0);
  assert_eq!(cache.size(), 0);

  // A full-width payload still requires room for the overhead.
  let mut cache = Lhd::new(u32::MAX as usize);
  cache.set(1, 1, u32::MAX);
  assert!(cache.is_empty());
  cache.set(1, 1, u32::MAX - ENTRY_OVERHEAD);
  assert_eq!(cache.size(), u32::MAX as usize);
  cache.set(2, 2, 1);
  assert_eq!(cache.size(), total(1));
  assert_eq!(cache.peek(&1), None);
  #[cfg(target_pointer_width = "64")]
  {
    let mut cache = Lhd::new(usize::MAX);
    cache.set(1, 1, u32::MAX);
    assert_eq!(cache.size(), total(u32::MAX));
    cache.rm(&1);
    assert_eq!(cache.size(), 0);
  }
  OK
}

#[test]
fn borrowed_key_lookup() -> Void {
  let mut cache: Lhd<String, u32> = Lhd::new(4096);
  cache.set(String::from("alpha"), 1, 5);
  cache.set(String::from("beta"), 2, 4);
  assert_eq!(cache.peek("alpha"), Some(&1));
  assert_eq!(cache.get("beta"), Some(&2));
  cache.rm("alpha");
  assert_eq!(cache.get("alpha"), None);
  assert_eq!(cache.len(), 1);
  OK
}

#[test]
fn swap_removal_reuses_stored_hash() {
  #[derive(PartialEq, Eq)]
  struct Key<'a>(&'a str, &'a Cell<usize>);

  impl Hash for Key<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
      self.1.set(self.1.get() + 1);
      self.0.hash(state);
    }
  }

  impl borrow::Borrow<str> for Key<'_> {
    fn borrow(&self) -> &str {
      self.0
    }
  }

  let count = Cell::new(0);
  let mut cache = Lhd::new(2 * total(32));
  cache.set(Key("removed", &count), 1, 32);
  cache.set(Key("moved", &count), 2, 32);
  cache.rm("removed");
  assert_eq!(cache.get("moved"), Some(&2));
  assert_eq!(count.get(), 2);
}

#[test]
fn index_integrity_under_swap_remove() -> Void {
  let mut cache: Lhd<u32, u32> = Lhd::new(5000 * total(10));
  (0..2000).for_each(|i| cache.set(i, i, 10));
  (0..2000).step_by(2).for_each(|i| cache.rm(&i));
  assert_eq!(cache.len(), 1000);
  (0..2000).for_each(|i| {
    assert_eq!(cache.peek(&i).is_some(), i % 2 == 1, "key {i}");
  });
  (2000..4000).for_each(|i| cache.set(i, i, 10));
  assert_eq!(cache.len(), 3000);
  assert_eq!(cache.size(), 3000 * total(10));
  (0..4000).for_each(|i| {
    let expected = i >= 2000 || i % 2 == 1;
    assert_eq!(cache.get(&i).is_some(), expected, "key {i}");
  });
  OK
}

#[test]
fn sampled_eviction_large_cache() -> Void {
  let max = 300 * total(10);
  let mut cache: Lhd<i32, i32> = Lhd::new(max);
  (0..400).for_each(|i| cache.set(i, i, 10));
  assert_eq!(cache.len(), 300);
  assert_eq!(cache.size(), max);
  assert_eq!(cache.get(&399), Some(&399));
  let alive = (0..400).filter(|i| cache.peek(i).is_some()).count();
  assert_eq!(alive, 300);
  OK
}

#[test]
fn churn_and_reconfig() -> Void {
  let max = 100 * total(10);
  let mut cache: Lhd<i32, i32> = Lhd::new(max);
  // More than RECONFIG operations to exercise decay and age-shift updates.
  (0..40_000).for_each(|i| {
    cache.set(i % 1000, i, 10);
  });
  assert!(cache.len() <= 100);
  assert!(cache.size() <= max);
  let alive = (0..1000).filter(|i| cache.peek(i).is_some()).count();
  assert_eq!(alive, cache.len());
  OK
}

struct Recorder {
  removed: Rc<RefCell<Vec<(i32, i32)>>>,
}

impl OnRm<i32, Lhd<i32, i32, Recorder>> for Recorder {
  fn call(&mut self, key: &i32, cache: &Lhd<i32, i32, Recorder>) {
    let val = cache.peek(key).copied().unwrap_or(-1);
    self.removed.borrow_mut().push((*key, val));
  }
}

#[test]
fn on_rm_callback_sees_value_before_removal() -> Void {
  let removed = Rc::new(RefCell::new(Vec::new()));
  let cb = Recorder {
    removed: removed.clone(),
  };
  let max = 2 * total(10);
  let mut cache: Lhd<i32, i32, Recorder> = Lhd::with_on_rm(max, cb);
  cache.set(1, 100, 10);
  cache.set(2, 200, 10);

  cache.rm(&2);
  assert_eq!(removed.borrow().as_slice(), &[(2, 200)]);

  cache.set(3, 300, 10);
  assert_eq!(removed.borrow().len(), 1);
  cache.set(4, 400, 10);
  assert_eq!(removed.borrow().len(), 2);
  let key = removed.borrow()[1].0;
  assert!(key == 1 || key == 3);
  let val = if key == 1 { 100 } else { 300 };
  assert_eq!(removed.borrow()[1].1, val);

  // Oversized overwrite removes key 4 and notifies with the previous value.
  cache.set(4, 999, 100_000);
  assert_eq!(cache.get(&4), None);
  assert_eq!(removed.borrow().last().copied(), Some((4, 400)));
  OK
}

fn exercise_trait<C: SizeLru<i32, i32>>(cache: &mut C) {
  cache.set(7, 70, 5);
  assert_eq!(cache.get(&7), Some(&70));
  cache.rm(&7);
  assert_eq!(cache.peek(&7), None);
}

fn exercise_noop<C: SizeLru<i32, i32>>(cache: &mut C) {
  cache.set(7, 70, 5);
  assert_eq!(cache.get(&7), None);
  cache.rm(&7);
  assert_eq!(cache.peek(&7), None);
  assert_eq!(cache.len(), 0);
  assert_eq!(cache.size(), 0);
  assert!(cache.is_empty());
}

#[test]
fn trait_impls() -> Void {
  let mut lhd: Lhd<i32, i32> = Lhd::new(1024);
  exercise_trait(&mut lhd);
  assert_eq!(lhd.len(), 0);

  let mut no_cache = NoCache::new();
  exercise_noop(&mut no_cache);
  assert!(no_cache.is_empty());
  assert_eq!(no_cache.size(), 0);
  assert_eq!(no_cache.len(), 0);

  struct Noop;
  impl OnRm<i32, Lhd<i32, i32, Noop>> for Noop {
    fn call(&mut self, _: &i32, _: &Lhd<i32, i32, Noop>) {}
  }
  let mut with_cb: Lhd<i32, i32, Noop> = Lhd::with_on_rm(1024, Noop);
  exercise_trait(&mut with_cb);
  OK
}

#[test]
fn mixed_object_churn_preserves_accounting() {
  let max = 1 << 20;
  let mut cache = Lhd::new(max);
  for i in 0..70000_u32 {
    let key = i.wrapping_mul(2654435761) % 1021;
    let size = if i % 11 == 0 {
      128 << 10
    } else {
      512 << (i % 5)
    };
    if i % 7 == 0 {
      cache.rm(&key);
    } else if cache.get(&key).is_none() || i % 13 == 0 {
      cache.set(key, size, size);
    }
    if i % 997 == 0 {
      let sum: usize = (0..1021)
        .filter_map(|key| cache.peek(&key))
        .map(|&v| total(v))
        .sum();
      assert_eq!(cache.size(), sum);
      assert!(sum <= max);
    }
  }
}

struct MockProbe {
  avail: Rc<Cell<Option<u64>>>,
}

impl MemProbe for MockProbe {
  fn available_bytes(&self) -> Option<u64> {
    self.avail.get()
  }
}

#[test]
fn set_max_shrinks_and_fires_on_rm() -> Void {
  let removed = Rc::new(RefCell::new(Vec::new()));
  let cb = Recorder {
    removed: removed.clone(),
  };
  let max = 4 * total(10);
  let mut cache: Lhd<i32, i32, Recorder> = Lhd::with_on_rm(max, cb);
  assert_eq!(cache.max(), max);
  for i in 0..4 {
    cache.set(i, i * 10, 10);
  }
  assert_eq!(cache.len(), 4);
  assert_eq!(cache.size(), max);

  let half = 2 * total(10);
  cache.set_max(half);
  assert_eq!(cache.max(), half);
  assert!(cache.size() <= half);
  assert_eq!(cache.len(), 2);
  assert_eq!(removed.borrow().len(), 2);

  // Zero budget clamps to 1 and evicts remaining entries.
  cache.set_max(0);
  assert_eq!(cache.max(), 1);
  assert!(cache.is_empty());
  assert_eq!(cache.size(), 0);
  assert_eq!(removed.borrow().len(), 4);

  // Expanding allows inserting again.
  cache.set_max(total(20));
  cache.set(99, 990, 20);
  assert_eq!(cache.get(&99), Some(&990));

  // NoCache reports zero max and ignores set_max.
  let mut no = NoCache::new();
  assert_eq!(no.max(), 0);
  no.set_max(4096);
  assert_eq!(no.max(), 0);
  OK
}

#[test]
fn adaptive_budget_hysteresis_and_clamp() -> Void {
  let avail = Rc::new(Cell::new(Some(1_000_000_u64)));
  let cfg = AdaptiveCfg {
    ratio: 0.2,
    min_bytes: 50_000,
    max_bytes: 500_000,
    shard_cnt: 2,
    hysteresis_pct: 10,
  };
  // 1_000_000 * 0.2 / 2 = 100_000 (starts at min_bytes = 50_000).
  let mut budget = AdaptiveBudget::new(
    MockProbe {
      avail: avail.clone(),
    },
    cfg,
  );
  assert_eq!(budget.current(), 50_000);

  let mut cache: Lhd<i32, i32> = Lhd::new(50_000);
  assert_eq!(budget.adjust(&mut cache), Some(100_000));
  assert_eq!(cache.max(), 100_000);

  // Small 5% change stays within 10% hysteresis deadband.
  avail.set(Some(1_050_000));
  assert_eq!(budget.adjust(&mut cache), None);
  assert_eq!(cache.max(), 100_000);

  // Large 25% drop shrinks budget immediately and updates cache.
  avail.set(Some(750_000));
  assert_eq!(budget.adjust(&mut cache), Some(75_000));
  assert_eq!(cache.max(), 75_000);

  // Extreme values clamp to max_bytes and min_bytes.
  avail.set(Some(100_000_000));
  assert_eq!(budget.adjust(&mut cache), Some(500_000));
  avail.set(Some(1_000));
  assert_eq!(budget.adjust(&mut cache), Some(50_000));

  // None reading leaves budget untouched.
  avail.set(None);
  assert_eq!(budget.adjust(&mut cache), None);
  assert_eq!(budget.current(), 50_000);

  // System probe is callable on supported platforms without panicking.
  #[cfg(feature = "sys-probe")]
  {
    let _ = SysMemProbe.available_bytes();
  }
  OK
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SameHash(u32);

impl Hash for SameHash {
  fn hash<H: Hasher>(&self, state: &mut H) {
    0xDEAD_BEEF_CAFE_BABE_u64.hash(state);
  }
}

#[test]
fn hash_collisions_and_swap_remove_preserve_all_keys() -> Void {
  let max = 32 * total(16);
  let mut cache: Lhd<SameHash, u32> = Lhd::new(max);
  for i in 0..32_u32 {
    cache.set(SameHash(i), i * 10, 16);
  }
  assert_eq!(cache.len(), 32);
  assert_eq!(cache.size(), max);

  // Remove half of the colliding keys so swap_remove moves colliding peers across slots.
  for i in (0..32_u32).step_by(2) {
    cache.rm(&SameHash(i));
  }
  assert_eq!(cache.len(), 16);
  assert_eq!(cache.size(), 16 * total(16));
  for i in 0..32_u32 {
    let expected = (i % 2 == 1).then_some(i * 10);
    assert_eq!(cache.get(&SameHash(i)).copied(), expected, "key {i}");
  }

  // Trigger eviction among colliding keys and verify exact byte accounting & new entry survival.
  for i in 100..124_u32 {
    cache.set(SameHash(i), i * 10, 16);
  }
  assert_eq!(cache.len(), 32);
  assert_eq!(cache.size(), max);
  assert_eq!(cache.peek(&SameHash(123)), Some(&1230));
  OK
}

#[test]
fn high_freq_swap_remove_shrink_and_replace_preserve_invariants() -> Void {
  let cap = 64 * total(32);
  let mut cache: Lhd<u32, u32> = Lhd::new(cap);
  let mut expected_bytes = 0_usize;

  for k in 0_u32..64 {
    let payload = 16 + (k % 4) * 4;
    cache.set(k, k * 100, payload);
    expected_bytes += total(payload);
  }
  assert_eq!(cache.len(), 64);
  assert_eq!(cache.size(), expected_bytes);

  // Access a subset to raise hit weights, then swap_remove across head/middle/tail.
  for k in (0_u32..64).step_by(3) {
    assert_eq!(cache.get(&k), Some(&(k * 100)));
  }
  for k in (0_u32..64).step_by(2) {
    let payload = 16 + (k % 4) * 4;
    cache.rm(&k);
    expected_bytes -= total(payload);
  }
  assert_eq!(cache.len(), 32);
  assert_eq!(cache.size(), expected_bytes);

  for k in 0_u32..64 {
    if k % 2 == 0 {
      assert_eq!(cache.peek(&k), None);
    } else {
      assert_eq!(cache.peek(&k), Some(&(k * 100)));
    }
  }

  // Replace existing entries with larger payloads to force remove_at + eviction.
  for k in (1_u32..64).step_by(4) {
    cache.set(k, k * 1000, 128);
    assert!(cache.size() <= cap);
  }
  assert!(cache.len() <= 32);
  assert_eq!(cache.peek(&61), Some(&61_000));

  // Shrink budget sharply and down to zero; accounting must converge cleanly.
  let small_cap = 2 * total(128);
  cache.set_max(small_cap);
  assert!(cache.size() <= small_cap);
  assert!(!cache.is_empty() && cache.len() <= small_cap / total(16));

  cache.set_max(0);
  assert_eq!(cache.len(), 0);
  assert_eq!(cache.size(), 0);
  OK
}

struct FixedMemProbe(u64);

impl MemProbe for FixedMemProbe {
  fn available_bytes(&self) -> Option<u64> {
    Some(self.0)
  }
}

#[test]
fn adaptive_budget_clamps_nan_ratio_to_min_bytes() -> Void {
  let mut budget = AdaptiveBudget::new(
    FixedMemProbe(1024 * 1024),
    AdaptiveCfg {
      ratio: f64::NAN,
      min_bytes: 4096,
      max_bytes: 65536,
      shard_cnt: 2,
      hysteresis_pct: 5,
    },
  );
  assert_eq!(budget.current(), 4096);
  assert_eq!(budget.sample(), None);
  assert_eq!(budget.current(), 4096);

  let mut pos_inf_budget = AdaptiveBudget::new(
    FixedMemProbe(1024 * 1024),
    AdaptiveCfg {
      ratio: f64::INFINITY,
      min_bytes: 4096,
      max_bytes: 65536,
      shard_cnt: 2,
      hysteresis_pct: 5,
    },
  );
  assert_eq!(pos_inf_budget.sample(), Some(65536));
  assert_eq!(pos_inf_budget.current(), 65536);
  OK
}
