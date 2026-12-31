use core::{
  cell::Cell,
  hash::{Hash, Hasher},
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
  thread,
};

use aok::{OK, Void};
use ihash::{HashMap, HashMapExt};
use s3fifo::S3Fifo;

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn sequential_scan_does_not_evict_hot_entries() -> Void {
  // 1000-byte budget => ~100-byte small queue, ~900-byte main queue.
  let mut cache = S3Fifo::new(1000);
  for i in 0_u32..5 {
    assert!(cache.insert(i, vec![i as u8; 50], 50));
    // Touch twice so hot entries promote to main with remaining frequency.
    assert!(cache.get(&i).is_some());
    assert!(cache.get(&i).is_some());
  }

  // Trigger promotion to main queue by filling small queue slightly.
  for i in 100_u32..110 {
    assert!(cache.insert(i, vec![0_u8; 50], 50));
  }
  // Keep hot entries warm before giant sequential scan.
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
    assert_eq!(
      cache.peek(&i).map(Vec::len),
      Some(50),
      "hot key {i} evicted"
    );
  }
  OK
}

#[test]
fn ghost_queue_promotes_reinserted_small_eviction() -> Void {
  // 1000-byte budget => small_max = 100, main ~ 900.
  let mut cache = S3Fifo::new(1000);

  // Fill main queue with hot entries totaling 800 bytes.
  for i in 0_u32..8 {
    assert!(cache.insert(i, i, 100));
    assert!(cache.get(&i).is_some());
  }

  // Insert cold target key (500) and overflow capacity so 0..8 promote to main and 500 is evicted from small.
  assert!(cache.insert(500, 500, 100));
  assert!(cache.insert(501, 501, 100));
  assert!(cache.insert(502, 502, 100));
  assert!(cache.peek(&500).is_none());

  // Re-inserting 500 hits ghost and promotes directly into main queue.
  assert!(cache.insert(500, 500, 100));
  // Flood small queue with fresh one-hit entries; 500 in main survives small churn.
  for i in 600_u32..608 {
    assert!(cache.insert(i, i, 100));
  }
  assert_eq!(cache.peek(&500), Some(&500));
  OK
}

#[test]
fn peek_does_not_bump_frequency() -> Void {
  let mut cache = S3Fifo::new(300);
  // small_max = 30. Insert key 1 (weight 100) and only peek it.
  assert!(cache.insert(1_u32, 10_u32, 100));
  assert_eq!(cache.peek(&1), Some(&10));
  assert_eq!(cache.peek(&1), Some(&10));

  // Insert keys 2..=4 (each weight 100) to push key 1 out of small without promotion.
  assert!(cache.insert(2, 20, 100));
  assert!(cache.insert(3, 30, 100));
  assert!(cache.insert(4, 40, 100));
  assert_eq!(cache.peek(&1), None);
  OK
}

#[test]
fn byte_budget_shrink_update_remove_and_clear() -> Void {
  let mut cache = S3Fifo::new(300);
  assert!(!cache.insert(99_u32, vec![0_u8; 400], 400));
  assert_eq!(cache.used_byte(), 0);
  assert!(cache.is_empty());

  assert!(cache.insert(1, vec![1_u8; 100], 100));
  assert!(cache.insert(2, vec![2_u8; 100], 100));
  assert!(cache.insert(3, vec![3_u8; 100], 100));
  assert_eq!(cache.used_byte(), 300);
  assert_eq!(cache.len(), 3);

  // Overwrite key 2 with larger weight triggers eviction to stay <= 300.
  assert!(cache.insert(2, vec![7_u8; 120], 120));
  assert!(cache.used_byte() <= 300);

  // Overwrite key 2 with oversized payload removes old key 2 and returns false.
  assert!(!cache.insert(2, vec![8_u8; 400], 400));
  assert_eq!(cache.peek(&2), None);
  assert!(cache.used_byte() <= 300);

  // Shrink budget and verify immediate eviction.
  cache.set_max_byte(100);
  assert_eq!(cache.max_byte(), 100);
  assert!(cache.used_byte() <= 100);

  // Remove absent key returns None; removing existing releases bytes.
  assert_eq!(cache.remove(&999), None);
  if cache.peek(&3).is_some() {
    assert_eq!(cache.remove(&3).map(|v| v.len()), Some(100));
  }
  assert!(cache.used_byte() <= 100);

  cache.clear();
  assert_eq!(cache.used_byte(), 0);
  assert_eq!(cache.len(), 0);
  assert!(cache.is_empty());
  OK
}

#[test]
fn zero_weight_and_min_budget_edge_cases() -> Void {
  // Zero budget clamps to 1 byte.
  let mut cache = S3Fifo::new(0);
  assert_eq!(cache.max_byte(), 1);
  assert!(!cache.insert(1_u32, "too_big", 2));
  assert!(cache.insert(2, "fit_one", 1));
  assert_eq!(cache.used_byte(), 1);

  // Zero-weight entries fit even when byte budget is already full.
  for i in 10_u32..30 {
    assert!(cache.insert(i, "zero", 0));
  }
  assert_eq!(cache.used_byte(), 1);
  assert_eq!(cache.len(), 21);

  // Shrinking to 0 clamps to 1 and keeps valid state.
  cache.set_max_byte(0);
  assert_eq!(cache.max_byte(), 1);
  assert!(cache.used_byte() <= 1);

  // Remove zero-weight entry leaves byte budget intact.
  assert_eq!(cache.remove(&15), Some("zero"));
  assert_eq!(cache.len(), 20);
  assert_eq!(cache.used_byte(), 1);
  OK
}

#[test]
fn mixed_workload_maintains_exact_byte_accounting() -> Void {
  let mut cache = S3Fifo::new(4096);
  let mut state: u64 = 0x1234_5678_9ABC_DEF0;
  let mut mirror: HashMap<u32, (u32, usize)> = HashMap::new();

  for step in 0_u32..5000 {
    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
    let key = (state >> 32) as u32 % 300;
    let op = (state >> 16) % 10;
    let weight = (((state >> 24) as usize) % 256).saturating_mul(2);

    match op {
      0..=4 => {
        let val = step;
        let ok = cache.insert(key, val, weight);
        assert_eq!(ok, weight <= cache.max_byte());
        if ok {
          mirror.insert(key, (val, weight));
        } else {
          mirror.remove(&key);
        }
      }
      5..=7 => {
        let got = cache.get(&key).copied();
        if let Some(v) = got {
          assert_eq!(mirror.get(&key).map(|entry| entry.0), Some(v));
        }
      }
      8 => {
        let removed = cache.remove(&key);
        let expected = mirror.remove(&key).map(|entry| entry.0);
        if removed.is_some() {
          assert_eq!(removed, expected);
        }
      }
      _ => {
        let new_max = if step % 2 == 0 { 2048 } else { 4096 };
        cache.set_max_byte(new_max);
      }
    }

    assert!(cache.used_byte() <= cache.max_byte());
    mirror.retain(|k, _| cache.peek(k).is_some());
    let expected_byte: usize = mirror.values().map(|entry| entry.1).sum();
    assert_eq!(cache.used_byte(), expected_byte);
    assert_eq!(cache.len(), mirror.len());
  }
  OK
}

struct DropSpy {
  id: u32,
  count: Rc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    let _ = self.id;
    self.count.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn drop_accounting_has_no_leaks_or_double_drops() -> Void {
  let dropped = Rc::new(AtomicUsize::new(0));
  let mut live_created = 0_usize;

  {
    let mut cache = S3Fifo::new(500);
    for i in 0_u32..40 {
      live_created += 1;
      let ok = cache.insert(
        format!("k-{i}"),
        DropSpy {
          id: i,
          count: Rc::clone(&dropped),
        },
        100,
      );
      assert!(ok);
    }
    // Overwrite an existing entry.
    live_created += 1;
    assert!(cache.insert(
      "k-39".to_owned(),
      DropSpy {
        id: 39,
        count: Rc::clone(&dropped),
      },
      100,
    ));
    // Oversized overwrite removes existing and drops the oversized value.
    live_created += 1;
    assert!(!cache.insert(
      "k-39".to_owned(),
      DropSpy {
        id: 39,
        count: Rc::clone(&dropped),
      },
      600,
    ));
    // Explicit remove returns ownership to caller, then drops at end of scope.
    let removed = cache.remove(&"k-38".to_owned());
    drop(removed);
    // Clear drops remaining live items without double-dropping freed slots.
    cache.clear();
    assert_eq!(dropped.load(Ordering::Relaxed), live_created);

    live_created += 1;
    assert!(cache.insert(
      "final".to_owned(),
      DropSpy {
        id: 99,
        count: Rc::clone(&dropped),
      },
      50,
    ));
  }

  assert_eq!(dropped.load(Ordering::Relaxed), live_created);
  OK
}

#[test]
fn usize_max_budget_evicts_without_overflow() -> Void {
  let mut cache = S3Fifo::new(usize::MAX);
  assert!(cache.insert(1_u32, "full", usize::MAX));
  assert_eq!(cache.used_byte(), usize::MAX);

  // Inserting weight 1 must evict key 1 rather than saturating to no-op and overflowing.
  assert!(cache.insert(2_u32, "one", 1));
  assert_eq!(cache.peek(&1), None);
  assert_eq!(cache.peek(&2), Some(&"one"));
  assert_eq!(cache.used_byte(), 1);
  assert_eq!(cache.len(), 1);

  // Overwriting an existing entry to push total past usize::MAX must evict the other entry.
  cache.clear();
  assert!(cache.insert(1_u32, "big", usize::MAX - 5));
  assert!(cache.insert(2_u32, "small", 5));
  assert_eq!(cache.used_byte(), usize::MAX);
  assert!(cache.insert(2_u32, "bigger", 10));
  assert_eq!(cache.peek(&1), None);
  assert_eq!(cache.peek(&2), Some(&"bigger"));
  assert_eq!(cache.used_byte(), 10);

  // Increasing an existing entry from usize::MAX - 10 to usize::MAX evicts a 10-byte peer.
  cache.clear();
  assert!(cache.insert(1_u32, "almost", usize::MAX - 10));
  assert!(cache.insert(2_u32, "peer", 10));
  assert_eq!(cache.used_byte(), usize::MAX);
  assert!(cache.insert(1_u32, "full_now", usize::MAX));
  assert_eq!(cache.peek(&2), None);
  assert_eq!(cache.peek(&1), Some(&"full_now"));
  assert_eq!(cache.used_byte(), usize::MAX);

  // Zero-weight entries coexist at usize::MAX and survive shrink cleanly.
  cache.clear();
  assert!(cache.insert(2_u32, "ten", 10));
  assert!(cache.insert(3_u32, "zero", 0));
  assert!(cache.insert(4_u32, "cap", usize::MAX - 10));
  assert_eq!(cache.used_byte(), usize::MAX);
  cache.set_max_byte(100);
  assert!(cache.used_byte() <= 100);
  OK
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct SameHashKey(u32);

impl Hash for SameHashKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    0xDEAD_BEEF_u64.hash(state);
  }
}

#[test]
fn hash_collisions_disambiguate_get_remove_and_evict() -> Void {
  let mut cache = S3Fifo::new(256);
  for i in 0..8_u32 {
    assert!(cache.insert(SameHashKey(i), i * 10, 32));
  }
  assert_eq!(cache.len(), 8);
  for i in 0..8_u32 {
    assert_eq!(cache.get(&SameHashKey(i)), Some(&(i * 10)));
  }
  assert_eq!(cache.remove(&SameHashKey(3)), Some(30));
  assert_eq!(cache.peek(&SameHashKey(3)), None);
  assert_eq!(cache.peek(&SameHashKey(4)), Some(&40));

  // Force eviction among remaining colliding keys; surviving entries stay intact.
  assert!(cache.insert(SameHashKey(99), 990, 128));
  assert!(cache.used_byte() <= 256);
  assert_eq!(cache.peek(&SameHashKey(99)), Some(&990));
  OK
}

#[test]
fn large_cache_ghost_scales_beyond_fixed_1024_for_scan_resistance() -> Void {
  let n = 50_000_u32;
  let mut cache = S3Fifo::new(n as usize);

  for k in 0..n {
    assert!(cache.insert(k, k, 1));
  }
  for k in 100_000..(100_000 + n) {
    assert!(cache.insert(k, k, 1));
  }
  for k in 0..n {
    assert!(cache.insert(k, k, 1));
  }
  for k in 200_000..(200_000 + n) {
    assert!(cache.insert(k, k, 1));
  }

  let survived = (0..n).filter(|k| cache.peek(k).is_some()).count();
  assert!(
    survived >= 40_000,
    "expected dynamic ghost (>= 16_384) to promote working set into main, got {survived} survivors"
  );

  cache.set_max_byte(2048);
  assert!(cache.used_byte() <= 2048);
  OK
}

#[test]
fn ghost_take_followed_by_push_does_not_shrink_effective_window() -> Void {
  for cap in [1024_u32, 4096_u32] {
    let mut cache = S3Fifo::new(cap as usize);
    let half = cap / 2;
    let quarter = cap / 4;
    let window_end = cap / 2;

    for k in 0..cap {
      assert!(cache.insert(k, k, 1));
    }
    for k in 10_000..(10_000 + cap) {
      assert!(cache.insert(k, k, 1));
    }

    // Trigger ghost `take` on the middle quarter while small evicts an equal batch into ghost.
    for k in half..(half + quarter) {
      assert!(cache.insert(k, k, 1));
    }
    // Push another quarter of small evictions; live keys at `quarter..window_end` must not be evicted.
    for k in 20_000..(20_000 + quarter) {
      assert!(cache.insert(k, k, 1));
    }

    // Reinsert `quarter..window_end` (should still hit ghost -> main) and flush small with a full scan.
    for k in quarter..window_end {
      assert!(cache.insert(k, k, 1));
    }
    for k in 30_000..(30_000 + cap) {
      assert!(cache.insert(k, k, 1));
    }

    let survived = (quarter..window_end)
      .filter(|k| cache.peek(k).is_some())
      .count();
    assert!(
      survived >= (quarter as usize).saturating_sub(4),
      "cap={cap}: ghost window shrank after take+push; only {survived}/{quarter} promoted to main"
    );
  }
  OK
}

#[test]
fn bounded_eviction_when_small_and_main_at_max_freq() -> Void {
  let cap = 2000_usize;
  let mut cache = S3Fifo::new(cap);

  for k in 0_u32..1800 {
    assert!(cache.insert(k, k, 1));
    assert!(cache.get(&k).is_some());
  }
  // Overflow small once so 0..1800 enter main, then bump main entries to MAX_FREQ.
  for k in 1800_u32..2500 {
    assert!(cache.insert(k, k, 1));
    assert!(cache.get(&k).is_some());
  }
  for k in 0_u32..1800 {
    if cache.get(&k).is_some() {
      let _ = cache.get(&k);
      let _ = cache.get(&k);
      let _ = cache.get(&k);
    }
  }

  // Insert one entry while both small and main have positive frequencies; verify single-eviction bound.
  assert!(cache.insert(99_999, 99_999, 1));
  assert_eq!(cache.used_byte(), cap);
  assert_eq!(cache.peek(&99_999), Some(&99_999));

  cache.set_max_byte(500);
  assert!(cache.used_byte() <= 500);
  assert_eq!(cache.len(), cache.used_byte());
  OK
}

#[test]
fn drop_panic_in_evict_slot_maintains_index_and_prevents_uaf_or_double_drop() -> Void {
  struct DropGuard {
    id: u32,
    panic_id: Option<u32>,
    drops: Rc<AtomicUsize>,
  }

  impl Drop for DropGuard {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::Relaxed);
      if self.panic_id == Some(self.id) && !thread::panicking() {
        panic!("simulated drop panic for {}", self.id);
      }
    }
  }

  let drops = Rc::new(AtomicUsize::new(0));
  let mut cache = S3Fifo::new(2);
  assert!(cache.insert(
    0_u32,
    DropGuard {
      id: 0,
      panic_id: Some(0),
      drops: Rc::clone(&drops),
    },
    1,
  ));
  assert!(cache.insert(
    1_u32,
    DropGuard {
      id: 1,
      panic_id: None,
      drops: Rc::clone(&drops),
    },
    1,
  ));

  // Inserting key 2 forces eviction of key 0, whose Drop panics.
  let res = catch_unwind(AssertUnwindSafe(|| {
    cache.insert(
      2_u32,
      DropGuard {
        id: 2,
        panic_id: None,
        drops: Rc::clone(&drops),
      },
      1,
    )
  }));
  let Err(payload) = res else {
    panic!("expected panic from DropGuard(0)");
  };
  let msg = payload
    .downcast_ref::<String>()
    .map(String::as_str)
    .or_else(|| payload.downcast_ref::<&str>().copied())
    .unwrap_or("");
  assert!(
    msg.contains("simulated drop panic for 0"),
    "unexpected panic payload: {msg}"
  );

  // Key 0 must already be unindexed, freed, and accounted for once; key 2 also dropped on unwind.
  assert!(cache.peek(&0).is_none());
  assert!(cache.get(&0).is_none());
  assert_eq!(cache.len(), 1);
  assert_eq!(cache.used_byte(), 1);
  assert_eq!(drops.load(Ordering::Relaxed), 2);

  // Free slot reuse and normal operations must continue cleanly.
  assert!(cache.insert(
    3_u32,
    DropGuard {
      id: 3,
      panic_id: None,
      drops: Rc::clone(&drops),
    },
    1,
  ));
  assert_eq!(cache.len(), 2);
  assert_eq!(cache.used_byte(), 2);
  assert_eq!(cache.peek(&1).map(|v| v.id), Some(1));
  assert_eq!(cache.peek(&3).map(|v| v.id), Some(3));

  drop(cache);
  // Constructed items: 0, 1, 2 (dropped on unwind), 3 => exactly 4 drops, zero double drops.
  assert_eq!(drops.load(Ordering::Relaxed), 4);
  OK
}

#[test]
fn small_cache_ghost_stays_proportional_and_blocks_scan_promotion() -> Void {
  let cap = 64_usize;
  let mut cache = S3Fifo::new(cap);

  // Seed hot keys and promote them to main with positive frequency.
  for k in 1000_u32..1004 {
    assert!(cache.insert(k, k, 1));
    assert_eq!(cache.get(&k), Some(&k));
    assert_eq!(cache.get(&k), Some(&k));
  }

  // Feed 300 one-hit scan keys into a 64-entry cache; ghost must never bloat to 1024.
  for k in 0_u32..300 {
    assert!(cache.insert(k, k, 1));
    assert!(
      cache.ghost_len() <= cap,
      "ghost_len={} exceeded cap={cap} at key {k}",
      cache.ghost_len()
    );
  }
  assert_eq!(cache.len(), cap);
  assert_eq!(cache.used_byte(), cap);

  // Refresh hot keys once, then replay older scan keys 0..200; since ghost <= 64,
  // replayed keys miss ghost and stay in small instead of flooding main.
  for k in 1000_u32..1004 {
    assert_eq!(cache.get(&k), Some(&k));
  }
  for k in 0_u32..200 {
    assert!(cache.insert(k, k, 1));
    assert!(cache.ghost_len() <= cap);
  }
  for k in 1000_u32..1004 {
    assert_eq!(cache.peek(&k), Some(&k), "hot key {k} evicted by replay");
  }

  // Explicit removals must shrink ghost cap proportionally with live len.
  for k in 152_u32..200 {
    assert_eq!(cache.remove(&k), Some(k));
  }
  assert_eq!(cache.len(), 16);
  assert!(
    cache.ghost_len() <= cache.len(),
    "ghost_len={} exceeded live len={} after remove",
    cache.ghost_len(),
    cache.len()
  );

  // Shrinking max_byte must also shrink ghost proportionally.
  cache.set_max_byte(8);
  assert_eq!(cache.len(), 8);
  assert!(
    cache.ghost_len() <= cache.len(),
    "ghost_len={} exceeded live len={} after shrink",
    cache.ghost_len(),
    cache.len()
  );
  OK
}

struct Probe<'a> {
  id: usize,
  count: Option<&'a Cell<usize>>,
  fail: bool,
}

impl Probe<'_> {
  fn plain(id: usize) -> Self {
    Self {
      id,
      count: None,
      fail: false,
    }
  }
}

impl PartialEq for Probe<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

impl Eq for Probe<'_> {}

impl Hash for Probe<'_> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.id.hash(state);
  }
}

impl Drop for Probe<'_> {
  fn drop(&mut self) {
    if let Some(counter) = self.count {
      counter.set(counter.get() + 1);
      assert!(!self.fail || counter.get() != 1, "injected drop failure");
    }
  }
}

#[test]
fn clear_recovers_after_key_or_value_drop_panics() {
  for cap in [1, 3] {
    for fail_at in 0..2 * cap {
      let count = vec![Cell::new(0); 2 * cap];
      let tracked = |id| Probe {
        id,
        count: Some(&count[id]),
        fail: id == fail_at,
      };
      let mut cache = S3Fifo::new(cap);
      // Evict a full queue to seed ghost history, then leave one free slot.
      for id in 0..cap {
        assert!(cache.insert(Probe::plain(100 + id), Probe::plain(id), 1));
      }
      for id in 0..cap {
        assert!(cache.insert(tracked(2 * id), tracked(2 * id + 1), 1));
      }
      assert!(cache.insert(Probe::plain(99), Probe::plain(99), 0));
      assert!(cache.remove(&Probe::plain(99)).is_some());
      assert!(cache.ghost_len() > 0);

      assert!(catch_unwind(AssertUnwindSafe(|| cache.clear())).is_err());
      assert!(cache.is_empty());
      assert_eq!(cache.used_byte(), 0);
      assert_eq!(cache.ghost_len(), 0);
      for id in 0..cap {
        let key = Probe::plain(2 * id);
        assert!(cache.peek(&key).is_none());
        assert!(cache.get(&key).is_none());
      }
      assert!(count.iter().all(|v| v.get() == 1));

      assert!(cache.insert(Probe::plain(0), Probe::plain(1), cap));
      assert!(cache.insert(Probe::plain(2), Probe::plain(3), cap));
      assert!(cache.peek(&Probe::plain(0)).is_none());
      assert_eq!(cache.peek(&Probe::plain(2)).map(|v| v.id), Some(3));
      cache.clear();
      drop(cache);
      assert!(count.iter().all(|v| v.get() == 1));
    }
  }
}

#[test]
fn replacement_restores_old_slot_if_another_drop_panics() {
  for main in [false, true] {
    for fail_at in 2..6 {
      let counts = [const { Cell::new(0) }; 8];
      let tracked = |id| Probe {
        id,
        count: Some(&counts[id]),
        fail: id == fail_at,
      };
      let mut cache = S3Fifo::new(3);
      assert!(cache.insert(tracked(0), tracked(1), 1));
      if main {
        // One hit moves the target to Main when a cold key is evicted.
        assert!(cache.get(&Probe::plain(0)).is_some());
        for id in 10..13 {
          assert!(cache.insert(Probe::plain(id), Probe::plain(id), 1));
        }
        assert!(cache.remove(&Probe::plain(10)).is_none());
        assert!(cache.remove(&Probe::plain(11)).is_some());
        assert!(cache.remove(&Probe::plain(12)).is_some());
      }
      assert!(cache.insert(tracked(2), tracked(3), 1));
      assert!(cache.insert(tracked(4), tracked(5), 1));
      let result = catch_unwind(AssertUnwindSafe(|| {
        cache.insert(Probe::plain(0), tracked(6), 3)
      }));
      assert!(result.is_err());
      assert_eq!(cache.peek(&Probe::plain(0)).map(|v| v.id), Some(1));
      assert_eq!(cache.len(), 3 - fail_at / 2);
      assert_eq!(cache.used_byte(), cache.len());
      assert_eq!(counts[6].get(), 1);
      assert!(cache.insert(Probe::plain(8), tracked(7), 2));
      assert_eq!(cache.remove(&Probe::plain(0)).map(|v| v.id), Some(1));
      cache.set_max_byte(1);
      assert_eq!(cache.used_byte(), 0);
      assert!(cache.is_empty());
      assert!(cache.get(&Probe::plain(8)).is_none());
      assert!(cache.insert(Probe::plain(0), Probe::plain(9), 1));
      cache.clear();
      assert!(counts.iter().all(|n| n.get() == 1));
    }
  }
}

#[test]
fn shrink_commits_budget_only_after_victim_drops_succeed() {
  for fail_at in 0..4 {
    let counts = [const { Cell::new(0) }; 6];
    let tracked = |id| Probe {
      id,
      count: Some(&counts[id]),
      fail: id == fail_at,
    };
    let mut cache = S3Fifo::new(100);
    for id in 0..3 {
      assert!(cache.insert(tracked(2 * id), tracked(2 * id + 1), 30));
    }
    assert!(catch_unwind(AssertUnwindSafe(|| cache.set_max_byte(1))).is_err());
    assert_eq!(cache.max_byte(), 100);
    assert_eq!(cache.len(), 2 - fail_at / 2);
    assert_eq!(cache.used_byte(), 30 * cache.len());
    assert_eq!(cache.peek(&Probe::plain(4)).map(|v| v.id), Some(5));
    cache.set_max_byte(1);
    assert_eq!(cache.max_byte(), 1);
    assert_eq!(cache.used_byte(), 0);
    assert!(cache.is_empty());
    assert!(counts.iter().all(|n| n.get() == 1));
    assert!(cache.insert(Probe::plain(4), Probe::plain(9), 1));
    assert_eq!(cache.get(&Probe::plain(4)).map(|v| v.id), Some(9));
  }
}
