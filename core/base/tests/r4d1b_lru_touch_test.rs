//! Borrowed-key recency refresh and tail eviction for [`BoundedLru`].

use anydb_base::BoundedLru;

#[test]
fn touch_hashed_moves_a_borrowed_hit_to_the_front() {
  let lru = BoundedLru::new(3).unwrap();
  assert_eq!(lru.insert(1_u32, 10_u32), None);
  assert_eq!(lru.insert(2, 20), None);
  assert_eq!(lru.insert(3, 30), None);

  // Refresh key 1 through its precomputed hash alone, with no owned key.
  let hash = BoundedLru::<u32, u32>::hash_key(&1);
  assert_eq!(
    lru.touch_hashed(hash, |stored| *stored == 1, |value| *value),
    Some(10)
  );

  // The tail is now key 2, the oldest entry never touched again.
  assert_eq!(lru.pop_tail(), Some((2, 20)));
  assert_eq!(lru.pop_tail(), Some((3, 30)));
  assert_eq!(lru.pop_tail(), Some((1, 10)));
  assert!(lru.is_empty());
}

#[test]
fn touch_hashed_miss_keeps_the_order() {
  let lru = BoundedLru::new(2).unwrap();
  assert_eq!(lru.insert(1_u32, 10_u32), None);
  assert_eq!(lru.insert(2, 20), None);

  let hash = BoundedLru::<u32, u32>::hash_key(&9);
  assert!(
    lru
      .touch_hashed(hash, |stored| *stored == 9, |value| *value)
      .is_none()
  );
  // A miss must not reorder anything, so key 1 is still the tail.
  assert_eq!(lru.pop_tail(), Some((1, 10)));
  assert_eq!(lru.pop_tail(), Some((2, 20)));
}

#[test]
fn pop_tail_drains_from_the_lru_end() {
  let lru = BoundedLru::<u32, u32>::new(2).unwrap();
  assert_eq!(lru.pop_tail(), None);

  assert_eq!(lru.insert(1, 10), None);
  assert_eq!(lru.insert(2, 20), None);
  assert_eq!(lru.get(&2), Some(20));

  assert_eq!(lru.pop_tail(), Some((1, 10)));
  assert_eq!(lru.pop_tail(), Some((2, 20)));
  assert_eq!(lru.pop_tail(), None);
  assert!(lru.is_empty());
}
