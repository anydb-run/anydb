//! Generation-guarded dense slot table: reuse, wrap and reset boundaries.

use core::cell::Cell;
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  rc::Rc,
};

use hio_slab::{GEN_MAX, GenSlab, ReadyKey};

/// Value that reports its release to a shared counter.
struct Counted(Rc<Cell<usize>>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.set(self.0.get() + 1);
  }
}

#[test]
fn insert_resolves_and_remove_releases() {
  let mut slab = GenSlab::new();
  let first = slab.insert(10u32);
  let second = slab.insert(20u32);
  assert_eq!(slab.len(), 2);
  assert!(!slab.is_empty());
  assert_eq!(slab.get(first), Some(&10));
  assert_eq!(slab.get(second), Some(&20));
  assert!(slab.contains(second));
  *slab.get_mut(first).expect("a live key must resolve") = 11;
  assert_eq!(slab.get(first), Some(&11));
  assert_eq!(slab.remove(second), Some(20));
  assert_eq!(slab.len(), 1);
  assert!(
    slab.get(second).is_none(),
    "a released key must not resolve"
  );
  assert_eq!(slab.remove(second), None, "a release happens once");
}

#[test]
fn reuse_advances_the_generation_and_rejects_the_stale_key() {
  let mut slab = GenSlab::new();
  let first = slab.insert(1u8);
  assert_eq!(first.idx, 0, "the first handout is the first slot");
  assert_eq!(first.r#gen, 1, "the first key carries generation one");
  assert_eq!(slab.remove(first), Some(1));
  let next = slab.insert(2u8);
  assert_eq!(next.idx, first.idx, "the freed index is reused first");
  assert_ne!(next.r#gen, first.r#gen, "reuse must advance the generation");
  assert!(slab.get(first).is_none(), "the stale key must miss");
  assert_eq!(slab.get(next), Some(&2));
  assert_eq!(slab.remove(first), None, "a stale release changes nothing");
  assert_eq!(slab.len(), 1);
}

#[test]
fn foreign_and_zero_keys_resolve_nothing() {
  let mut slab = GenSlab::new();
  let key = slab.insert(7u32);
  let outside = ReadyKey::new(key.idx + 9, key.r#gen);
  let zero_gen = ReadyKey::new(key.idx, 0);
  assert!(slab.get(outside).is_none());
  assert!(slab.get(zero_gen).is_none());
  assert!(slab.get_mut(zero_gen).is_none());
  assert_eq!(slab.remove(outside), None);
  assert_eq!(slab.remove(zero_gen), None);
  assert_eq!(slab.len(), 1, "rejected keys never release a live entry");
}

#[test]
fn exhausted_generation_wraps_to_one() {
  let mut slab = GenSlab::with_gen(GEN_MAX);
  let key = slab.insert(1u8);
  assert_eq!(key.r#gen, GEN_MAX, "the floor is the configured generation");
  assert_eq!(slab.remove(key), Some(1));
  let next = slab.insert(2u8);
  assert_eq!(next.idx, key.idx, "the wrapped slot is reused in place");
  assert_eq!(next.r#gen, 1, "the generation wraps to one at the cap");
  assert!(slab.get(key).is_none(), "the stale key still misses");
  assert_eq!(slab.get(next), Some(&2));
}

#[test]
fn reset_at_the_generation_ceiling_wraps_the_floor() {
  let mut slab = GenSlab::with_gen(GEN_MAX);
  let key = slab.insert(1u8);
  slab.reset();
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0, "the slot array is released");
  let fresh = slab.insert(2u8);
  assert_eq!(fresh.idx, key.idx, "indices restart after a reset");
  assert_eq!(fresh.r#gen, 1, "the floor wraps to one past the cap");
  assert!(slab.get(key).is_none());
  assert_eq!(slab.get(fresh), Some(&2));
}

#[test]
fn reset_invalidates_every_earlier_key() {
  let mut slab = GenSlab::new();
  let first = slab.insert(1u8);
  let second = slab.insert(2u8);
  slab.reset();
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0, "the slot array is released");
  assert!(slab.get(first).is_none() && slab.get(second).is_none());
  let fresh = slab.insert(3u8);
  assert_eq!(fresh.idx, 0, "indices restart after a reset");
  assert_ne!(
    fresh.r#gen, first.r#gen,
    "the floor rises above every old key"
  );
  assert!(slab.get(first).is_none());
  assert_eq!(slab.get(fresh), Some(&3));
}

#[test]
fn drain_invalidates_every_earlier_key() {
  let mut slab = GenSlab::new();
  let first = slab.insert(1u8);
  let second = slab.insert(2u8);
  let drained: Vec<u8> = slab.drain().map(|(_, val)| val).collect();
  assert_eq!(drained, vec![1, 2]);
  assert!(slab.is_empty());
  assert!(slab.get(first).is_none() && slab.get(second).is_none());
  let fresh = slab.insert(3u8);
  assert_eq!(fresh.idx, 0, "indices restart after a drain");
  assert_ne!(
    fresh.r#gen, first.r#gen,
    "the floor rises above every old key"
  );
  assert!(slab.get(first).is_none());
  assert_eq!(slab.get(fresh), Some(&3));
}

#[test]
fn overflowing_generations_are_rejected() {
  let mut slab = GenSlab::new();
  let key = slab.insert(1u8);
  for bad in [
    ReadyKey::new(key.idx, GEN_MAX + 1),
    ReadyKey::new(key.idx, u32::MAX),
  ] {
    assert!(slab.get(bad).is_none());
    assert!(slab.get_mut(bad).is_none());
    assert_eq!(slab.remove(bad), None);
  }
  assert_eq!(
    slab.len(),
    1,
    "a rejected generation never releases the live entry"
  );
}

#[test]
#[should_panic(expected = "generation floor outside 1..=gen_max")]
fn with_gen_zero_panics() {
  let _ = GenSlab::<u8>::with_gen(0);
}

#[test]
#[should_panic(expected = "generation cap outside 1..=GEN_MAX")]
fn with_gen_max_zero_panics() {
  let _ = GenSlab::<u8>::with_gen_max(1, 0);
}

#[test]
#[should_panic(expected = "generation cap outside 1..=GEN_MAX")]
fn with_gen_max_above_the_ceiling_panics() {
  let _ = GenSlab::<u8>::with_gen_max(1, GEN_MAX + 1);
}

#[test]
#[should_panic(expected = "generation floor outside 1..=gen_max")]
fn with_gen_above_the_cap_panics() {
  let _ = GenSlab::<u8>::with_gen_max(2, 1);
}

#[test]
fn reset_wraps_the_floor_past_the_ceiling() {
  let mut slab = GenSlab::with_gen(GEN_MAX - 2);
  let first = slab.insert(1u8);
  slab.insert(2u8);
  // Promote both holes up to the ceiling before the reset.
  assert_eq!(slab.remove(first), Some(1));
  let promoted = slab.insert(3u8);
  assert_eq!((promoted.idx, promoted.r#gen), (first.idx, GEN_MAX - 1));
  assert_eq!(slab.remove(promoted), Some(3));
  assert_eq!(slab.insert(4u8).r#gen, GEN_MAX);

  // The reset releases every slot and wraps the floor to one, so the first
  // index starts a fresh cycle.
  slab.reset();
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0);
  let reused = slab.insert(5u8);
  assert_eq!((reused.idx, reused.r#gen), (0, 1));
}

#[test]
fn free_list_reuses_the_most_recent_hole_first() {
  let mut slab = GenSlab::new();
  let key_li: Vec<_> = (0..3u8).map(|val| slab.insert(val)).collect();
  for &key in &key_li {
    assert!(slab.remove(key).is_some());
  }
  assert_eq!(slab.slot_cnt(), 3);
  let reused: Vec<u32> = (0..3u8).map(|val| slab.insert(val).idx).collect();
  assert_eq!(
    reused,
    vec![key_li[2].idx, key_li[1].idx, key_li[0].idx],
    "the intrusively linked free list reuses holes in LIFO order"
  );
  assert_eq!(slab.slot_cnt(), 3, "every hole is recycled in place");
}

#[test]
fn reset_and_drop_release_every_live_value_once() {
  let log = Rc::new(Cell::new(0));
  let mut slab = GenSlab::new();
  slab.insert(Counted(Rc::clone(&log)));
  slab.insert(Counted(Rc::clone(&log)));
  assert_eq!(log.get(), 0);

  // The slot array is released, so every live `ManuallyDrop` must run its
  // destructor before the entries go away.
  slab.reset();
  assert_eq!(log.get(), 2);
  assert_eq!(slab.slot_cnt(), 0);

  // A reset at the ceiling releases the slots and drops their values too.
  let mut ceiling = GenSlab::with_gen(GEN_MAX);
  ceiling.insert(Counted(Rc::clone(&log)));
  ceiling.reset();
  assert_eq!(log.get(), 3);
  assert_eq!(ceiling.slot_cnt(), 0);

  // A plain drop releases the values still live in the table.
  slab.insert(Counted(Rc::clone(&log)));
  drop(slab);
  assert_eq!(log.get(), 4);
  assert_eq!(Rc::strong_count(&log), 1);
}

#[test]
fn iter_yields_every_live_entry_with_its_key() {
  let mut slab = GenSlab::new();
  let first = slab.insert(10u8);
  let second = slab.insert(20u8);
  let third = slab.insert(30u8);
  slab.remove(second);
  let seen: Vec<(u32, u8)> = slab.iter().map(|(key, val)| (key.idx, *val)).collect();
  assert_eq!(seen, vec![(first.idx, 10), (third.idx, 30)]);
  for (key, val) in slab.iter_mut() {
    if key.idx == first.idx {
      *val = 11;
    }
  }
  assert_eq!(slab.get(first), Some(&11));
  assert_eq!(slab.get(third), Some(&30));
}

#[test]
fn drain_dropped_early_releases_every_remaining_value() {
  let log = Rc::new(Cell::new(0));
  let mut slab = GenSlab::new();
  for _ in 0..3 {
    slab.insert(Counted(Rc::clone(&log)));
  }
  drop(slab.drain());
  assert_eq!(
    log.get(),
    3,
    "dropping the drain without consuming it must release every value"
  );
  assert_eq!(slab.slot_cnt(), 0);
}

#[test]
fn drain_partial_consumption_releases_the_rest() {
  let log = Rc::new(Cell::new(0));
  let mut slab = GenSlab::new();
  for _ in 0..3 {
    slab.insert(Counted(Rc::clone(&log)));
  }
  {
    let mut drain = slab.drain();
    let (_, first) = drain.next().expect("one live entry");
    assert_eq!(log.get(), 0);
    drop(first);
    assert_eq!(log.get(), 1);
  }
  assert_eq!(log.get(), 3, "the unconsumed tail must be released once");
  assert_eq!(slab.slot_cnt(), 0);
}

#[test]
fn drain_skips_vacant_slots_without_a_second_drop() {
  let log = Rc::new(Cell::new(0));
  let mut slab = GenSlab::new();
  let hole = slab.insert(Counted(Rc::clone(&log)));
  slab.insert(Counted(Rc::clone(&log)));
  drop(slab.remove(hole));
  assert_eq!(log.get(), 1);

  let drained: Vec<_> = slab.drain().collect();
  assert_eq!(drained.len(), 1);
  assert_eq!(log.get(), 1, "the drained value is owned by the collector");
  drop(drained);
  assert_eq!(log.get(), 2, "the vacant slot owns no value to drop");
}

#[test]
fn reset_survives_a_panicking_destructor() {
  struct MaybePanic(bool);

  impl Drop for MaybePanic {
    fn drop(&mut self) {
      if self.0 {
        panic!("destructor panic");
      }
    }
  }

  let mut slab = GenSlab::new();
  let bomb = slab.insert(MaybePanic(true));
  let caught = catch_unwind(AssertUnwindSafe(|| slab.reset()));
  assert!(caught.is_err(), "reset must propagate the destructor panic");
  assert_eq!(slab.len(), 0, "the panicked entry is no longer live");
  assert!(slab.get(bomb).is_none(), "the old key must not resolve");
  let fresh = slab.insert(MaybePanic(false));
  assert!(slab.get(fresh).is_some(), "the table stays usable");

  // A later clear after a caught panic must not reuse the generation the
  // panicked slot held, on either the reset or the drain path.
  for drain in [false, true] {
    let mut slab = GenSlab::new();
    let old = slab.insert(MaybePanic(true));
    assert!(catch_unwind(AssertUnwindSafe(|| slab.reset())).is_err());
    if drain {
      drop(slab.drain());
    } else {
      slab.reset();
    }
    let fresh = slab.insert(MaybePanic(false));
    assert_eq!((fresh.idx, fresh.r#gen), (old.idx, 2));
    assert!(slab.get(old).is_none());
    assert!(slab.get_mut(old).is_none());
    assert!(slab.remove(old).is_none());
    assert!(slab.get(fresh).is_some());
  }

  // A panic on the second live slot advances both exited slots exactly once,
  // while the slot after it keeps its key until the next clear.
  let mut slab = GenSlab::new();
  let first = slab.insert(MaybePanic(false));
  let bomb = slab.insert(MaybePanic(true));
  let last = slab.insert(MaybePanic(false));
  assert!(catch_unwind(AssertUnwindSafe(|| slab.reset())).is_err());
  assert_eq!(slab.len(), 1, "only the untouched slot stays live");
  assert!(slab.get(first).is_none(), "the first exited slot advances");
  assert!(slab.get(bomb).is_none(), "the panicking slot advances");
  assert!(slab.get(last).is_some(), "the untouched slot stays live");
  slab.reset();
  let fresh0 = slab.insert(MaybePanic(false));
  let fresh1 = slab.insert(MaybePanic(false));
  let fresh2 = slab.insert(MaybePanic(false));
  for (fresh, old) in [(fresh0, first), (fresh1, bomb), (fresh2, last)] {
    assert_eq!((fresh.idx, fresh.r#gen), (old.idx, 2));
    assert!(slab.get(old).is_none(), "every cleared key must miss");
  }
}

/// Builds three live slots whose generations are one, two and three on a ring
/// of three, so a single shared floor would wrap back onto a live generation.
fn skewed_slab() -> (GenSlab<u8>, [ReadyKey; 3]) {
  let mut slab = GenSlab::with_gen_max(1, 3);
  let zero = slab.insert(10);
  let one = slab.insert(20);
  let two = slab.insert(30);
  assert_eq!(slab.remove(one), Some(20));
  let one = slab.insert(21);
  assert_eq!(slab.remove(two), Some(30));
  let two = slab.insert(31);
  assert_eq!(slab.remove(two), Some(31));
  let two = slab.insert(32);
  assert_eq!((zero.r#gen, one.r#gen, two.r#gen), (1, 2, 3));
  (slab, [zero, one, two])
}

/// Asserts every key released by a clear misses the rebuilt entries.
fn assert_stale(slab: &mut GenSlab<u8>, key_li: impl IntoIterator<Item = ReadyKey>) {
  for key in key_li {
    assert!(slab.get(key).is_none(), "a cleared key must not resolve");
    assert!(
      slab.get_mut(key).is_none(),
      "a cleared key must not resolve"
    );
    assert_eq!(slab.remove(key), None, "a cleared key must not release");
  }
}

#[test]
fn reset_rebuilds_each_index_at_its_own_generation() {
  let (mut slab, old) = skewed_slab();
  slab.reset();
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0, "the slot array is released");
  let fresh: Vec<_> = (0..3u8).map(|val| slab.insert(val + 40)).collect();
  let layout: Vec<_> = fresh.iter().map(|key| (key.idx, key.r#gen)).collect();
  assert_eq!(
    layout,
    vec![(0, 2), (1, 3), (2, 1)],
    "each index steps its own generation while the array restarts at zero"
  );
  assert_stale(&mut slab, old);
  for (idx, key) in fresh.iter().enumerate() {
    assert_eq!(slab.get(*key), Some(&(idx as u8 + 40)));
  }
}

#[test]
fn drain_rebuilds_each_index_at_its_own_generation() {
  let (mut slab, old) = skewed_slab();
  let drained: Vec<u8> = slab.drain().map(|(_, val)| val).collect();
  assert_eq!(drained, vec![10, 21, 32]);
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0, "the slot array is released");
  let fresh: Vec<_> = (0..3u8).map(|val| slab.insert(val + 50)).collect();
  let layout: Vec<_> = fresh.iter().map(|key| (key.idx, key.r#gen)).collect();
  assert_eq!(layout, vec![(0, 2), (1, 3), (2, 1)]);
  assert_stale(&mut slab, old);
  for (idx, key) in fresh.iter().enumerate() {
    assert_eq!(slab.get(*key), Some(&(idx as u8 + 50)));
  }
}

#[test]
fn a_second_reset_advances_the_rebuilt_prefix_and_keeps_the_tail() {
  let (mut slab, old) = skewed_slab();
  slab.reset();
  let first = slab.insert(60);
  assert_eq!((first.idx, first.r#gen), (0, 2));

  // Indices one and two were never rebuilt, so their recorded generations stay
  // while the rebuilt index zero steps again.
  slab.reset();
  let fresh: Vec<_> = (0..3u8).map(|val| slab.insert(val + 70)).collect();
  let layout: Vec<_> = fresh.iter().map(|key| (key.idx, key.r#gen)).collect();
  assert_eq!(layout, vec![(0, 3), (1, 3), (2, 1)]);
  assert_stale(&mut slab, old.into_iter().chain([first]));
  for (idx, key) in fresh.iter().enumerate() {
    assert_eq!(slab.get(*key), Some(&(idx as u8 + 70)));
  }
}

#[test]
fn small_ring_reset_invalidates_two_live_generations() {
  let mut slab = GenSlab::with_gen_max(1, 2);
  let zero = slab.insert(1u8);
  let one = slab.insert(2u8);
  assert_eq!(slab.remove(one), Some(2));
  let one = slab.insert(3u8);
  assert_eq!((zero.r#gen, one.r#gen), (1, 2));

  slab.reset();
  let fresh: Vec<_> = (0..2u8).map(|val| slab.insert(val + 10)).collect();
  let layout: Vec<_> = fresh.iter().map(|key| (key.idx, key.r#gen)).collect();
  assert_eq!(layout, vec![(0, 2), (1, 1)]);
  assert_stale(&mut slab, [zero, one]);
  for (idx, key) in fresh.iter().enumerate() {
    assert_eq!(slab.get(*key), Some(&(idx as u8 + 10)));
  }

  let drained: Vec<u8> = slab.drain().map(|(_, val)| val).collect();
  assert_eq!(drained, vec![10, 11]);
  let again: Vec<_> = (0..2u8).map(|val| slab.insert(val + 20)).collect();
  let layout: Vec<_> = again.iter().map(|key| (key.idx, key.r#gen)).collect();
  assert_eq!(layout, vec![(0, 1), (1, 2)]);
  assert_stale(&mut slab, fresh);
}
