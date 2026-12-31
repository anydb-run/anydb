//! Generation and page-reclaim behaviour of [`PagedGenSlab`].

use hio_slab::{PAGE_SLOT_CNT, PagedGenSlab, SlabKey};

/// Reclaims with an advancing clock until the watermark lets every page go.
fn reclaim_all<T>(slab: &mut PagedGenSlab<T>) -> usize {
  let mut total = 0;
  let mut now_ns = 0;
  while slab.page_cnt() != 0 {
    total += slab.reclaim_idle(now_ns);
    now_ns += 1_000_000_000;
  }
  total
}

#[test]
fn insert_get_and_remove_round_trip() {
  let mut slab = PagedGenSlab::new();
  let first = slab.insert(10u32);
  let second = slab.insert(20u32);
  assert_eq!(slab.len(), 2);
  assert_eq!(slab.get(first), Some(&10));
  assert_eq!(slab.get(second), Some(&20));

  *slab.get_mut(first).expect("first value") = 11;
  assert_eq!(slab.get(first), Some(&11));

  assert_eq!(slab.remove(first), Some(11));
  assert_eq!(slab.len(), 1);
  assert_eq!(slab.get(first), None);
  assert_eq!(slab.remove(first), None);
}

#[test]
fn a_stale_key_never_reaches_the_reused_slot() {
  let mut slab = PagedGenSlab::new();
  let old = slab.insert(1u8);
  assert_eq!(slab.remove(old), Some(1));

  // The same slot is handed out again because the table prefers the lowest free
  // index; the generation guard keeps the old key out.
  let new = slab.insert(2u8);
  assert_eq!(new.idx, old.idx);
  assert_ne!(new.r#gen, old.r#gen);
  assert_eq!(slab.get(old), None);
  assert!(slab.get_mut(old).is_none());
  assert_eq!(slab.get(new), Some(&2));
  assert_eq!(slab.remove(old), None);
  assert_eq!(slab.remove(new), Some(2));
}

#[test]
fn the_key_packs_and_unpacks_both_side() {
  let key = SlabKey::new(7, 9);
  assert_eq!(key.idx, 7);
  assert_eq!(key.r#gen, 9);
  assert_eq!(SlabKey::decode(key.encode()), key);
}

#[test]
fn reclaim_idle_releases_an_empty_page() {
  let mut slab = PagedGenSlab::new();
  let mut key_li = Vec::new();
  for idx in 0..(PAGE_SLOT_CNT * 3) {
    key_li.push(slab.insert(idx));
  }
  let stale = key_li[0];
  let page_cnt = slab.page_cnt();
  assert_eq!(page_cnt, 3);
  assert_eq!(slab.capacity(), PAGE_SLOT_CNT * 3);

  for key in key_li.drain(..) {
    assert!(slab.remove(key).is_some());
  }
  assert!(slab.is_empty());
  let retained = slab.reclaim_idle(0);
  assert!(
    retained < page_cnt,
    "the water mark keeps part of a burst open"
  );
  assert_eq!(reclaim_all(&mut slab), page_cnt - retained);
  assert_eq!(slab.page_cnt(), 0);
  assert_eq!(slab.capacity(), 0);

  // A reopened slot starts past every generation the released pages handed out,
  // so an old key stays unreachable.
  let fresh = slab.insert(3usize);
  assert_eq!(
    slab.get(stale),
    None,
    "the released page cannot revive a key"
  );
  assert_eq!(slab.get(fresh), Some(&3));
}

#[test]
fn iter_visits_exactly_a_live_value() {
  let mut slab = PagedGenSlab::new();
  let keep = slab.insert(100u32);
  let drop_key = slab.insert(200u32);
  let _ = slab.remove(drop_key);

  let live: Vec<_> = slab.iter().map(|(_, val)| *val).collect();
  assert_eq!(live, vec![100]);

  for (key, val) in slab.iter_mut() {
    assert_eq!(key, keep);
    *val += 1;
  }
  assert_eq!(slab.get(keep), Some(&101));
}

#[test]
fn sparse_iter_and_page_cnt_track_holes_across_pages() {
  let mut slab = PagedGenSlab::new();
  let mut key_li = Vec::new();
  for idx in 0..(PAGE_SLOT_CNT * 3 + 5) {
    key_li.push(slab.insert(idx));
  }
  assert_eq!(slab.page_cnt(), 4);

  // Empty page #1 completely while keeping pages #0, #2 and #3 occupied.
  for key in key_li.drain(PAGE_SLOT_CNT..(PAGE_SLOT_CNT * 2)) {
    assert!(slab.remove(key).is_some());
  }
  assert_eq!(slab.reclaim_idle(0), 1);
  assert_eq!(slab.page_cnt(), 3);
  assert_eq!(slab.capacity(), PAGE_SLOT_CNT * 4);

  let mut sum = 0usize;
  for (_, val) in slab.iter_mut() {
    *val += 1;
    sum += *val;
  }
  let live_cnt = slab.iter().count();
  assert_eq!(live_cnt, slab.len());
  assert!(sum > 0);

  // Draining everything shrinks both the live pages and the directory.
  for key in key_li {
    assert!(slab.remove(key).is_some());
  }
  assert_eq!(reclaim_all(&mut slab), 3);
  assert_eq!(slab.page_cnt(), 0);
  assert_eq!(slab.capacity(), 0);
}

#[test]
fn drop_and_try_insert_with_are_leak_and_rollback_safe() {
  use core::cell::Cell;
  use std::rc::Rc;

  struct Counted {
    live: Rc<Cell<usize>>,
  }

  impl Counted {
    fn new(live: &Rc<Cell<usize>>) -> Self {
      live.set(live.get() + 1);
      Self {
        live: Rc::clone(live),
      }
    }
  }

  impl Drop for Counted {
    fn drop(&mut self) {
      self.live.set(self.live.get() - 1);
    }
  }

  let live = Rc::new(Cell::new(0));
  {
    let mut slab = PagedGenSlab::new();
    let k1 = slab
      .try_insert_with::<()>(|_k| Ok(Counted::new(&live)))
      .expect("insert ok");
    assert_eq!(live.get(), 1);
    assert!(
      slab
        .try_insert_with::<&'static str>(|_| Err("boom"))
        .is_err()
    );
    assert_eq!(slab.len(), 1);
    assert_eq!(live.get(), 1);

    let k2 = slab.insert(Counted::new(&live));
    assert_eq!(k2.idx, k1.idx + 1, "rollback left the next slot untouched");
    assert_eq!(live.get(), 2);

    drop(slab.remove(k1));
    assert_eq!(live.get(), 1);
  }
  assert_eq!(live.get(), 0, "Page::drop must drop remaining live slots");
}

#[test]
fn reclaim_idle_with_and_hole_reuse() {
  let mut slab = PagedGenSlab::new();
  let mut key_li = Vec::new();
  for idx in 0..(PAGE_SLOT_CNT * 3 + 1) {
    key_li.push(slab.insert(idx));
  }
  for key in key_li.drain(PAGE_SLOT_CNT..(PAGE_SLOT_CNT * 2)) {
    assert!(slab.remove(key).is_some());
  }
  let mut freed_idx_li = Vec::new();
  let freed = slab.reclaim_idle_with(0, |idx| freed_idx_li.push(idx));
  assert_eq!(freed, 1);
  assert_eq!(freed_idx_li, vec![1]);

  // Refilling past the last page's remaining slots reuses hole #1 in O(1).
  let mut reuse_key_li = Vec::new();
  for idx in 0..PAGE_SLOT_CNT {
    reuse_key_li.push(slab.insert(idx));
  }
  assert_eq!(slab.page_cnt(), 4);
  assert!(
    reuse_key_li
      .iter()
      .any(|k| (k.idx as usize / PAGE_SLOT_CNT) == 1)
  );
}

#[test]
fn reclaim_then_insert_prefers_the_lowest_available_page() {
  let mut slab = PagedGenSlab::new();
  let mut key_li = Vec::new();
  for idx in 0..(PAGE_SLOT_CNT * 4) {
    key_li.push(slab.insert(idx));
  }
  // Leave pages #0 and #1 one slot short of full and empty pages #2/#3, so the
  // reclaim keeps #2 as an empty page and frees only the trailing #3.
  assert!(slab.remove(key_li[0]).is_some());
  assert!(slab.remove(key_li[PAGE_SLOT_CNT]).is_some());
  for key in key_li.drain(PAGE_SLOT_CNT * 2..) {
    assert!(slab.remove(key).is_some());
  }
  assert_eq!(slab.reclaim_idle(0), 1);
  assert_eq!(slab.page_cnt(), 3);

  // The lowest free page must win over the retained empty page #2 instead of
  // the old LIFO high-page preference.
  let key = slab.insert(999);
  assert_eq!(key.idx as usize / PAGE_SLOT_CNT, 0);
}
