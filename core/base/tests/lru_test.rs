//! Fixed-capacity least-recently-used map.

use core::borrow::Borrow;

use anydb_base::BoundedLru;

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
