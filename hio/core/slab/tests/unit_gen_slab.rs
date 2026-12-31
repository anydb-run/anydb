//! Per-index generation behaviour of [`GenSlab::reset`].

use hio_slab::GenSlab;

/// `reset` keeps one next generation per index instead of one shared floor.
#[test]
fn reset_keeps_a_generation_per_index() {
  let mut slab = GenSlab::with_gen_max(1, 3);
  let zero = slab.insert(0u32);
  let one = slab.insert(1u32);
  let two = slab.insert(2u32);
  // Leave index zero at generation one, index one at two and index two at
  // three, so a shared floor would fold to three and reissue generation one.
  slab.remove(one);
  let one = slab.insert(1u32);
  slab.remove(two);
  let two = slab.insert(2u32);
  slab.remove(two);
  let two = slab.insert(2u32);
  assert_eq!((zero.r#gen, one.r#gen, two.r#gen), (1, 2, 3));

  slab.reset();
  let rebuilt: Vec<_> = (0..3u32).map(|val| slab.insert(val)).collect();
  let gens: Vec<u32> = rebuilt.iter().map(|key| key.r#gen).collect();
  assert_eq!(
    gens,
    vec![2, 3, 1],
    "each index steps its own generation instead of skipping to the floor"
  );
  for old in [zero, one, two] {
    assert!(slab.get(old).is_none());
    assert!(slab.get_mut(old).is_none());
    assert_eq!(slab.remove(old), None);
  }
}

/// A release at a custom cap wraps the generation back to one.
#[test]
fn a_custom_generation_cap_wraps_early() {
  let mut slab = GenSlab::with_gen_max(3, 3);
  let key = slab.insert(0u32);
  assert_eq!(key.r#gen, 3);
  assert_eq!(slab.remove(key), Some(0));
  assert_eq!(
    slab.insert(0u32).r#gen,
    1,
    "the generation wraps at the cap"
  );
}

/// The record keeps its allocation and rewrites a partial rebuild in place.
#[test]
fn a_partial_rebuild_keeps_the_untouched_tail() {
  let mut slab = GenSlab::new();
  for val in 0..3u32 {
    slab.insert(val);
  }
  drop(slab.drain());
  // Rebuild only index zero; the drained tail keeps generation two.
  let rebuilt = slab.insert(3);
  assert_eq!((rebuilt.idx, rebuilt.r#gen), (0, 2));
  drop(slab.drain());
  let gens: Vec<_> = (0..3u32)
    .map(|val| {
      let key = slab.insert(val);
      (key.idx, key.r#gen)
    })
    .collect();
  assert_eq!(
    gens,
    vec![(0, 3), (1, 2), (2, 2)],
    "the rewritten prefix advances while the untouched tail stays put"
  );
}

/// Thread-local allocator probe measuring allocations on the calling thread.
mod alloc_probe {
  use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    thread_local,
  };

  thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  }

  struct Counting;

  // SAFETY: every method forwards to `System` with the caller's layout unchanged.
  unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      }
      // SAFETY: the caller upholds the `GlobalAlloc` contract.
      unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      // SAFETY: the caller upholds the `GlobalAlloc` contract.
      unsafe { System.dealloc(ptr, layout) }
    }
  }

  #[global_allocator]
  static ALLOC: Counting = Counting;

  /// Runs `f` and returns the allocations the calling thread made inside it.
  pub fn probe(f: impl FnOnce()) -> usize {
    ALLOC_CNT.with(|cnt| cnt.set(0));
    COUNTING.with(|flag| flag.set(true));
    f();
    COUNTING.with(|flag| flag.set(false));
    ALLOC_CNT.with(Cell::get)
  }
}

/// Rebuilding a warmed table reuses its internal buffers without allocating,
/// and an empty drain neither allocates nor advances any slot generation.
#[test]
fn the_record_reuses_its_buffer_across_clears() {
  let mut slab = GenSlab::new();
  for _ in 0..2 {
    for val in 0..8u8 {
      slab.insert(val);
    }
    drop(slab.drain());
  }

  let allocs = alloc_probe::probe(|| {
    for val in 0..8u8 {
      let key = slab.insert(val);
      assert_eq!(key.r#gen, 3);
    }
    drop(slab.drain());
    // An empty drain must neither allocate nor double-step recorded generations.
    drop(slab.drain());
    for val in 0..8u8 {
      let key = slab.insert(val);
      assert_eq!(key.r#gen, 4);
    }
  });
  assert_eq!(allocs, 0, "warmed drain/refill cycles must not allocate");
  assert_eq!(slab.slot_cnt(), 8);
}

/// A scan from a start slot visits each later slot once and reports the key.
#[test]
fn first_live_from_skips_vacant_slots() {
  let mut slab = GenSlab::new();
  let first = slab.insert(0u8);
  let second = slab.insert(1u8);
  let third = slab.insert(2u8);
  assert_eq!(slab.remove(second), Some(1));

  assert_eq!(slab.first_live_from(0), Some(first));
  assert_eq!(slab.first_live_from(first.idx as usize + 1), Some(third));
  assert_eq!(slab.first_live_from(third.idx as usize), Some(third));
  assert_eq!(slab.first_live_from(third.idx as usize + 1), None);
  assert_eq!(slab.first_live_from(0).map(|key| key.idx), Some(0));
}
