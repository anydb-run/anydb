//! Fixed-capacity least-recently-used map.

use core::{
  borrow::Borrow,
  hash::{Hash, Hasher},
};
use std::{cell::Cell, io, rc::Rc};

use anydb_base::BoundedLru;
use hio::MockRuntime;

/// Key that deliberately has no `Clone` implementation.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OpaqueKey(u32);

impl Borrow<u32> for OpaqueKey {
  fn borrow(&self) -> &u32 {
    &self.0
  }
}

#[test]
fn const_capacity_constructor_is_infallible() {
  let lru = BoundedLru::<u32, u32>::with_const_cap::<3>();
  assert_eq!(lru.capacity(), 3);
  assert!(lru.is_empty());
  for key in 0..3_u32 {
    assert_eq!(lru.insert(key, key), None);
  }
  // The fourth insert evicts the least recently used entry instead of growing.
  assert_eq!(
    lru.insert(3, 3).map(|(key, _)| key),
    Some(0),
    "the oldest entry must be evicted"
  );
  assert_eq!(lru.len(), 3);
  assert!(!lru.contains(&0));
  assert!(lru.contains(&3));
}

#[test]
fn recency_orders_eviction() {
  let lru = BoundedLru::new(2).unwrap();
  assert!(lru.is_empty());
  assert_eq!(lru.insert(String::from("a"), 1), None);
  assert_eq!(lru.insert(String::from("b"), 2), None);
  assert_eq!(lru.get("a"), Some(1));
  // `b` is now the least recently used entry.
  assert_eq!(
    lru.insert(String::from("c"), 3).map(|(_, value)| value),
    Some(2)
  );
  assert!(!lru.contains("b"));
  assert!(lru.contains("a"));
  assert!(lru.contains("c"));
  assert_eq!(lru.len(), 2);
}

#[test]
fn replace_and_remove_keep_the_index_consistent() {
  let lru = BoundedLru::new(2).unwrap();
  lru.insert(String::from("a"), 1);
  assert_eq!(lru.insert(String::from("a"), 9), None);
  assert_eq!(lru.peek("a"), Some(9));
  assert_eq!(lru.remove("a"), Some(9));
  assert!(lru.is_empty());
  assert_eq!(lru.remove("a"), None);
  // The freed slot is reused instead of growing the vector.
  lru.insert(String::from("b"), 2);
  assert_eq!(lru.len(), 1);
  assert_eq!(
    lru.with_mut("b", |value| {
      *value += 1;
      *value
    }),
    Some(3)
  );
  assert_eq!(lru.peek("b"), Some(3));
}

#[test]
fn non_clone_key_supports_borrowed_lookup() {
  let lru = BoundedLru::<OpaqueKey, u32>::new(4).unwrap();
  lru.insert(OpaqueKey(7), 70);
  assert_eq!(lru.get(&7_u32), Some(70));
  assert_eq!(lru.peek(&7_u32), Some(70));
  assert!(lru.contains(&7_u32));
  assert!(lru.update(&7_u32, |value| *value += 1));
  assert_eq!(lru.remove(&7_u32), Some(71));
  assert!(lru.is_empty());
}

#[test]
fn slot_count_stays_within_capacity() {
  let lru = BoundedLru::new(8).unwrap();
  for step in 0..512_u32 {
    lru.insert(step % 11, step);
    assert!(lru.slot_cnt() <= lru.capacity());
    assert!(lru.len() <= lru.capacity());
    if step % 3 == 0 {
      lru.remove(&(step % 11));
    }
    if step % 37 == 0 {
      let _evicted = lru.reclaim();
    }
    assert!(lru.slot_cnt() <= lru.capacity());
  }
  lru.clear();
  assert!(lru.slot_cnt() <= lru.capacity());
}

#[test]
fn reclaim_hook_survives_construction_and_drop() {
  let lru = BoundedLru::with_reclaim(4).unwrap();
  for index in 0..4_u32 {
    lru.insert(index, index);
  }
  assert!(lru.needs_reclaim());
  assert_eq!(lru.reclaim().len(), 2);
  assert_eq!(lru.len(), 2);
  drop(lru);
  // A second instance proves construction and drop stay safe when the thread
  // has no running reclaim registry.
  let again = BoundedLru::<u32, u32>::with_reclaim(2).unwrap();
  assert_eq!(again.capacity(), 2);
  drop(again);
}

#[test]
fn reclaim_hook_registers_inside_a_runtime() -> io::Result<()> {
  let rt = MockRuntime::new()?;
  let registered = rt.block_on(async { BoundedLru::<u32, u32>::with_reclaim(4).is_ok() });
  assert!(
    registered,
    "a running executor must accept the reclaim hook"
  );
  Ok(())
}

#[test]
fn reclaim_trims_to_half_and_releases_state() {
  let lru = BoundedLru::new(4).unwrap();
  for index in 0..4_u32 {
    lru.insert(index.to_string(), index);
  }
  assert!(lru.needs_reclaim());
  assert_eq!(lru.reclaim().len(), 2);
  assert_eq!(lru.len(), 2);
  assert!(!lru.needs_reclaim());
  lru.clear();
  assert!(lru.is_empty());
}

/// Key that counts how often the map hashes it.
#[derive(Debug)]
struct CountingKey {
  raw: u32,
  hash_cnt: Rc<Cell<u32>>,
}

impl PartialEq for CountingKey {
  fn eq(&self, other: &Self) -> bool {
    self.raw == other.raw
  }
}

impl Eq for CountingKey {}

impl Hash for CountingKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.hash_cnt.set(self.hash_cnt.get() + 1);
    self.raw.hash(state);
  }
}

/// Value whose destructor re-enters the map that owns it.
struct ReenterValue {
  lru: Rc<BoundedLru<u32, ReenterValue>>,
  drop_cnt: Rc<Cell<u32>>,
}

impl Drop for ReenterValue {
  fn drop(&mut self) {
    // A borrow here panics if the value is dropped while the map is still
    // mutably borrowed.
    assert!(!self.lru.contains(&u32::MAX));
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

#[test]
fn probe_by_external_hash_does_not_rehash() {
  let hash_cnt = Rc::new(Cell::new(0));
  let lru = BoundedLru::new(4).unwrap();
  lru.insert(
    CountingKey {
      raw: 7,
      hash_cnt: Rc::clone(&hash_cnt),
    },
    70,
  );
  let query = CountingKey {
    raw: 7,
    hash_cnt: Rc::clone(&hash_cnt),
  };
  let hash = BoundedLru::<CountingKey, u32>::hash_key(&query);
  hash_cnt.set(0);
  assert_eq!(
    lru.probe_hashed(hash, |stored| stored.raw == 7, |value| *value),
    Some(70)
  );
  assert_eq!(hash_cnt.get(), 0, "the probe must not hash the key again");
  assert_eq!(
    lru.probe_hashed(hash, |_| false, |value| *value),
    None,
    "a rejecting predicate must report a miss"
  );
}

#[test]
fn replaced_value_drops_after_the_borrow_is_released() {
  let drop_cnt = Rc::new(Cell::new(0));
  let lru = Rc::new(BoundedLru::<u32, ReenterValue>::new(2).unwrap());
  for _ in 0..2 {
    lru.insert(
      1,
      ReenterValue {
        lru: Rc::clone(&lru),
        drop_cnt: Rc::clone(&drop_cnt),
      },
    );
  }
  assert_eq!(drop_cnt.get(), 1);
  lru.clear();
  assert_eq!(drop_cnt.get(), 2);
  assert!(lru.is_empty());
}

#[test]
fn cleared_values_drop_after_the_borrow_is_released() {
  let drop_cnt = Rc::new(Cell::new(0));
  let lru = Rc::new(BoundedLru::<u32, ReenterValue>::new(4).unwrap());
  for key in 0..3_u32 {
    lru.insert(
      key,
      ReenterValue {
        lru: Rc::clone(&lru),
        drop_cnt: Rc::clone(&drop_cnt),
      },
    );
  }
  assert_eq!(drop_cnt.get(), 0);
  lru.clear();
  assert_eq!(drop_cnt.get(), 3);
  assert!(lru.is_empty());
}
