//! Generation wrap behaviour of the paged generation slab.

use hio_slab::{PAGE_SLOT_CNT, PagedGenSlab, SlabKey};

/// A floor near the cap follows a slot that wrapped to two instead of stalling.
#[test]
fn floor_advances_past_a_wrapped_slot() {
  let mut slab = PagedGenSlab::with_gen_floor(u32::MAX - 2);
  let stale = slab.insert(1u8);
  assert_eq!(stale.r#gen, u32::MAX - 2);
  assert_eq!(slab.remove(stale), Some(1));
  // The slot wrapped all the way back to two while its siblings stayed near the
  // cap.
  slab.set_page_gen(0, 0..1, 2);

  assert_eq!(slab.reclaim_idle(0), 1);
  assert_eq!(slab.gen_floor(), 2, "the floor follows the wrapped slot");
  assert_eq!(slab.page_cnt(), 0);

  let fresh = slab.insert(2u8);
  assert_eq!(fresh.idx, stale.idx);
  assert_eq!(fresh.r#gen, 2);
  assert_eq!(slab.get(stale), None);
}

/// Partial wrap does not drag the floor back to one.
#[test]
fn floor_does_not_fall_back_to_one() {
  let mut slab = PagedGenSlab::new();
  let stale = slab.insert(1u8);
  assert_eq!(slab.remove(stale), Some(1));
  slab.set_page_gen(0, 0..1, 2);
  slab.set_page_gen(0, 1..PAGE_SLOT_CNT, u32::MAX);

  assert_eq!(slab.reclaim_idle(0), 1);
  assert_eq!(slab.gen_floor(), 2, "the floor must not fall back to one");

  let fresh = slab.insert(2u8);
  assert_eq!(fresh.idx, stale.idx);
  assert_eq!(fresh.r#gen, 2);
  assert_eq!(slab.get(stale), None);
}

/// A slot crossing `u32::MAX` wraps to one and its page still reclaims.
#[test]
fn generation_wraps_and_page_reclaims() {
  let mut slab = PagedGenSlab::new();
  let key = slab.insert(1u8);
  slab.set_page_gen(0, 0..1, u32::MAX - 2);
  let mut key = SlabKey::new(key.idx, u32::MAX - 2);
  let expect_gen_li = [u32::MAX - 1, u32::MAX, 1, 2];

  // The same slot serves every round; the generation crosses the cap and wraps
  // to one without opening another page.
  for expect_gen in expect_gen_li {
    assert_eq!(slab.remove(key), Some(1));
    key = slab.insert(1u8);
    assert_eq!(key.idx, 0);
    assert_eq!(key.r#gen, expect_gen);
    assert_eq!(slab.page_cnt(), 1, "the slot must stay on its page");
  }

  assert_eq!(slab.remove(key), Some(1));
  // A page whose newest generation is the cap still reclaims, and the floor
  // wraps instead of saturating.
  slab.set_page_gen(0, 0..PAGE_SLOT_CNT, u32::MAX);
  assert_eq!(
    slab.reclaim_idle(0),
    1,
    "an empty page is always reclaimable"
  );
  assert_eq!(slab.page_cnt(), 0);
  assert_eq!(slab.gen_floor(), 1, "the floor wraps instead of saturating");

  // A reopened slot starts past the released page and never revives the key.
  let stale = key;
  let fresh = slab.insert(2u8);
  assert_eq!(fresh.idx, 0);
  assert_eq!(slab.get(stale), None);
  assert_eq!(slab.get(fresh), Some(&2));
}

#[test]
fn steady_state_headroom_stops_has_reclaimable_spin() {
  let mut slab = PagedGenSlab::new();
  // Warm EWMA near 53 live items so 25% headroom requires 2 pages (53 + 13 = 66 > 64).
  let mut k_li = Vec::new();
  for i in 0..53usize {
    k_li.push(slab.insert(i));
  }
  for step in 0..24u64 {
    let _ = slab.reclaim_idle(step * 10_000_000);
  }
  // Spike to 65 items (opening page 1) then return to 53 live items (empty page 1).
  for i in 53..65usize {
    k_li.push(slab.insert(i));
  }
  for k in k_li.drain(53..) {
    assert!(slab.remove(k).is_some());
  }
  assert_eq!(slab.len(), 53);
  assert_eq!(slab.page_cnt(), 2);

  // Page 1 is intentional 25% headroom at steady 53 live items: reclaim frees 0 pages and has_reclaimable() is false.
  assert_eq!(slab.reclaim_idle(1_500_000_000), 0);
  assert!(!slab.has_reclaimable());

  // Drop to 10 live items (steady_target(10) = 12 -> keep_page = 1): empty page 1 becomes reclaimable.
  for k in k_li.drain(10..) {
    assert!(slab.remove(k).is_some());
  }
  assert!(slab.has_reclaimable());
  let mut t = 2_500_000_000u64;
  while slab.page_cnt() > 1 {
    t += 1_000_000_000;
    slab.reclaim_idle(t);
  }
  assert_eq!(slab.page_cnt(), 1);
  assert!(!slab.has_reclaimable());
}
