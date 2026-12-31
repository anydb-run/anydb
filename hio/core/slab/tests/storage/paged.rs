//! Behavior of the reclaimable 4KB page table under Tree Borrows.
//!
//! Every payload is `!Send` on purpose: a page holds payloads from dropped
//! futures, so reclaim and drop must release them on the owning thread and Miri
//! checks that none is leaked.

use core::{cell::Cell, mem::size_of, ptr::copy_nonoverlapping};
use std::rc::Rc;

use hio_slab::{
  CompleteAction, IN_FLIGHT_GEN_MAX, InFlightSlot, PagedSlab, SLOT_PER_PAGE, SlotKey, SlotState,
};

/// Burst size: the full flood natively, a Miri-sized sample under the model.
#[cfg(miri)]
const BURST_CNT: usize = 512;
#[cfg(not(miri))]
const BURST_CNT: usize = 100_000;

/// An `OVERLAPPED`-shaped overlay a driver would hand to the kernel.
const OVERLAY: [u8; 32] = *b"0123456789abcdefghijklmnopqrstuv";

/// A 40 B frame handle, above the inline orphan cap and not cross-core safe.
#[repr(C)]
struct Frame {
  data: [u8; 32],
  log: Rc<Cell<usize>>,
}

const _: () = assert!(size_of::<Frame>() == 40);

impl Frame {
  fn new(log: &Rc<Cell<usize>>) -> Self {
    Self {
      data: [9; 32],
      log: Rc::clone(log),
    }
  }
}

impl Drop for Frame {
  fn drop(&mut self) {
    let seen = self.log.get();
    self.log.set(seen + 1);
    // Read the payload so the drop is observably bound to this value.
    assert_eq!(self.data[0], 9);
  }
}

#[test]
fn burst_orphan_shield_then_shrink() {
  let log = Rc::new(Cell::new(0_usize));
  let mut slab = PagedSlab::new();
  let mut key_li = Vec::with_capacity(BURST_CNT);
  for _ in 0..BURST_CNT {
    key_li.push(slab.alloc(1, 7));
  }
  assert_eq!(slab.live_slot_cnt(), BURST_CNT);
  let page_cnt = BURST_CNT.div_ceil(SLOT_PER_PAGE);
  assert_eq!(slab.live_page_cnt(), page_cnt);
  assert_eq!(slab.live_page_cnt() * 4096, page_cnt * 4096);

  // Orphan slot zero of every other page and free everything else.
  let mut orphan_cnt = 0;
  for (idx, &key) in key_li.iter().enumerate() {
    if idx % (2 * SLOT_PER_PAGE) == 0 {
      let slot = slab.get_checked_mut(key).expect("slot is live");
      assert!(!slot.abandon(Frame::new(&log)).0, "submitted slot orphans");
      orphan_cnt += 1;
    } else {
      assert!(slab.free(key));
    }
  }
  assert_eq!(slab.live_slot_cnt(), orphan_cnt);
  assert_eq!(log.get(), 0);

  // A page holding an orphan is never fully free, so reclaim leaves it alone.
  let mut now_ns = 1_000_000_000_u64;
  for _ in 0..64 {
    slab.reclaim_idle(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(slab.live_page_cnt(), orphan_cnt);
  for (idx, &key) in key_li.iter().enumerate() {
    if idx % (2 * SLOT_PER_PAGE) == 0 {
      let slot = slab.get_checked(key).expect("orphan slot is live");
      assert!(slot.has_orphan_ctx());
      assert_eq!(slot.take_result(), None);
    }
  }

  // Complete and release every orphan, then reclaim again.
  for (idx, &key) in key_li.iter().enumerate() {
    if idx % (2 * SLOT_PER_PAGE) == 0 {
      let slot = slab.get_checked_mut(key).expect("orphan slot is live");
      assert!(matches!(
        slot.complete(0, 3, false),
        CompleteAction::ReleaseSlot
      ));
      assert_eq!(slot.take_result(), Some((0, 3)));
      assert!(slab.free(key));
    }
  }
  assert_eq!(log.get(), orphan_cnt);
  assert_eq!(slab.live_slot_cnt(), 0);
  assert_eq!(Rc::strong_count(&log), 1);

  let mut now_ns = 2_000_000_000_u64;
  for _ in 0..64 {
    slab.reclaim_idle(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(slab.live_page_cnt(), 1);
  assert!(slab.live_page_cnt() * 4096 < page_cnt * 4096);
}

#[test]
fn address_stable_sibling_touch() {
  let mut slab = PagedSlab::new();
  let k0 = slab.alloc(2, 1);
  let slot_nn = slab.get_ptr_checked(k0).expect("slot is live");
  let addr = slot_nn.as_ptr();
  let ctx_ptr = InFlightSlot::raw_ctx_ptr(slot_nn);

  // Grow past the first page; the slot address must not move.
  let mut key_li = Vec::new();
  for _ in 0..300 {
    key_li.push(slab.alloc(3, 0));
  }
  assert!(slab.live_page_cnt() >= 5);
  assert_eq!(
    slab.get_ptr_checked(k0).expect("slot is live").as_ptr(),
    addr
  );

  // Complete the siblings of `k0` through one short exclusive borrow each.
  for key in key_li.iter().take(SLOT_PER_PAGE - 1) {
    let slot = slab.get_checked_mut(*key).expect("slot is live");
    assert!(matches!(slot.complete(9, 9, false), CompleteAction::None));
    assert_eq!(slot.take_result(), Some((9, 9)));
  }

  // Keep the first page busy and free every later slot. The smoothed water
  // mark then holds two pages, so the pages past the second one are reclaimed.
  for &key in key_li.iter().skip(SLOT_PER_PAGE) {
    assert!(slab.free(key));
  }
  let mut now_ns = 1_000_000_000_u64;
  for _ in 0..64 {
    slab.reclaim_idle(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(slab.live_page_cnt(), 2);

  // SAFETY: `ctx_ptr` addresses the 32 B context of the still occupied `k0`
  // slot, which keeps its address for the whole test.
  unsafe { copy_nonoverlapping(OVERLAY.as_ptr(), ctx_ptr.cast::<u8>(), OVERLAY.len()) };

  let slot = slab.get_checked_mut(k0).expect("slot is live");
  assert!(matches!(
    slot.complete(0x11, 0x22, false),
    CompleteAction::None
  ));
  assert_eq!(slot.take_result(), Some((0x11, 0x22)));

  // The overlay survived every sibling borrow and the completion.
  let mut got = [0_u8; 32];
  // SAFETY: the same live context is read back for comparison.
  unsafe { copy_nonoverlapping(ctx_ptr.cast::<u8>(), got.as_mut_ptr(), got.len()) };
  assert_eq!(got, OVERLAY);
  assert_eq!(
    slab.get_ptr_checked(k0).expect("slot is live").as_ptr(),
    addr
  );
  assert!(slab.free(k0));
}

#[test]
fn cross_gen_aba_reject() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  assert_eq!(slab.gen_floor(), 1);
  let k1 = slab.alloc(1, 0);
  assert!(slab.free(k1));

  // The freed page is the only page, so reclamation releases it.
  assert_eq!(slab.reclaim_idle(1_000_000_000), 1);
  assert_eq!(slab.live_page_cnt(), 0);
  assert!(slab.gen_floor() > k1.r#gen);

  // The reopened page reuses the index with a fresh generation.
  let k2 = slab.alloc(1, 0);
  assert_eq!(k2.idx, k1.idx);
  assert!(k2.r#gen > k1.r#gen);
  assert_eq!(k2.r#gen, slab.gen_floor());

  // Every stale entry point rejects the old key.
  assert!(slab.get_checked(k1).is_none());
  assert!(slab.get_checked_mut(k1).is_none());
  assert!(slab.get_ptr_checked(k1).is_none());
  assert!(!slab.free(k1));
  assert_eq!(slab.live_slot_cnt(), 1);
  assert!(slab.get_checked(k2).is_some());
  assert!(slab.free(k2));
}

#[test]
fn generation_wraps_and_slot_stays_reusable() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let key = slab.alloc(6, 0);
  let mut slot_nn = slab.get_ptr_checked(key).expect("slot is live");
  let slot_ptr = slot_nn.as_ptr();

  // Put the occupied slot at the last generation, then arm it.
  // SAFETY: `slot_ptr` addresses the occupied slot of `key`; the table is not
  // borrowed while the raw write replaces the slot with a fresh armed one.
  unsafe { slot_ptr.write(InFlightSlot::new(IN_FLIGHT_GEN_MAX)) };
  // SAFETY: the slot is live and reached only through this pointer.
  unsafe { slot_nn.as_mut().arm(6, 0) };
  let key = SlotKey::new(key.idx, IN_FLIGHT_GEN_MAX);

  // A release at the cap wraps the generation to one instead of retiring.
  assert!(slab.free(key));
  assert_eq!(slab.live_slot_cnt(), 0);
  // SAFETY: the page is still live, so `slot_nn` stays valid.
  assert_eq!(unsafe { InFlightSlot::gen_raw(slot_nn) }, 1);
  // SAFETY: the same live slot is read back.
  assert_eq!(unsafe { slot_nn.as_ref().state() }, SlotState::Free);

  // The wrapped slot is reusable under a fresh generation.
  let fresh = slab.alloc(6, 0);
  assert_eq!(fresh.idx, key.idx);
  assert_eq!(fresh.r#gen, 1);
  assert!(slab.get_checked(fresh).is_some());
  // The old key misses every entry point with no count underflow.
  assert!(slab.get_checked(key).is_none());
  assert!(slab.get_ptr_checked(key).is_none());
  assert!(slab.get_checked_mut(key).is_none());
  assert!(!slab.free(key));
  assert_eq!(slab.live_slot_cnt(), 1);
}

#[test]
fn min_keep_page_keeps_an_idle_page_clean() {
  let mut slab = PagedSlab::new();
  let key = slab.alloc(1, 0);
  // A live slot is active work, not idle garbage.
  assert!(!slab.has_reclaimable());

  assert!(slab.free(key));
  // The single page is exactly what the floor keeps, so the idle pass has
  // nothing to release and the loop must not arm a reclaim deadline for it.
  assert!(!slab.has_reclaimable());
  assert_eq!(slab.reclaim_idle(1_000_000_000), 0);
  assert_eq!(slab.live_page_cnt(), 1);
  assert!(!slab.has_reclaimable());
}

#[test]
fn has_reclaimable_tracks_idle_pages_above_floor() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let key = slab.alloc(1, 0);
  assert!(slab.free(key));

  // One fully free page sits above a zero floor, so one pass releases it and
  // the table then reports clean.
  assert!(slab.has_reclaimable());
  assert_eq!(slab.reclaim_idle(1_000_000_000), 1);
  assert_eq!(slab.live_page_cnt(), 0);
  assert!(!slab.has_reclaimable());
}

#[test]
fn steady_watermark_hides_headroom_pages() {
  // A full first page plus one slot on the second page: freeing that one slot
  // leaves the second page fully empty, and the EWMA peak keeps it as burst
  // headroom instead of reclaimable garbage.
  let slot_cnt = SLOT_PER_PAGE + 1;
  for min_keep_page in [0, 1] {
    let mut slab = PagedSlab::with_min_keep_page(min_keep_page);
    let mut keys = Vec::with_capacity(slot_cnt);
    for _ in 0..slot_cnt {
      keys.push(slab.alloc(1, 0));
    }
    assert!(slab.free(keys.pop().expect("every key was allocated")));
    assert_eq!(slab.live_page_cnt(), 2);
    // The headroom page sits inside the steady-state budget: the idle pass has
    // nothing to release and the readiness check must not arm a timer.
    assert_eq!(slab.reclaim_idle(1_000_000_000), 0);
    assert_eq!(slab.live_page_cnt(), 2);
    assert!(!slab.has_reclaimable());

    for key in keys {
      assert!(slab.free(key));
    }
    // Draining the live slots drops the budget, so the now-empty pages become
    // reclaimable again.
    assert!(slab.has_reclaimable());
    let mut now_ns = 1_000_000_000;
    for _ in 0..16 {
      if slab.live_page_cnt() == min_keep_page {
        break;
      }
      now_ns += 1_000_000_000;
      slab.reclaim_idle(now_ns);
    }
    assert_eq!(slab.live_page_cnt(), min_keep_page);
    assert!(!slab.has_reclaimable());
  }
}

#[test]
fn generation_cycles_across_the_cap_without_page_growth() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let key = slab.alloc(6, 0);
  let mut slot_nn = slab.get_ptr_checked(key).expect("slot is live");
  // SAFETY: `slot_nn` addresses the occupied slot of `key`; the table is not
  // borrowed while the raw write replaces the slot with a fresh armed one.
  unsafe {
    slot_nn
      .as_ptr()
      .write(InFlightSlot::new(IN_FLIGHT_GEN_MAX - 2))
  };
  // SAFETY: the slot is live and reached only through this pointer.
  unsafe { slot_nn.as_mut().arm(6, 0) };
  let mut key = SlotKey::new(key.idx, IN_FLIGHT_GEN_MAX - 2);

  // Each round crosses the cap; the slot stays on the same page.
  let expect_gen_li = [IN_FLIGHT_GEN_MAX - 1, IN_FLIGHT_GEN_MAX, 1, 2];
  for expect_gen in expect_gen_li {
    assert!(slab.free(key));
    key = slab.alloc(6, 0);
    assert_eq!(key.idx, 0);
    assert_eq!(key.r#gen, expect_gen);
    assert_eq!(slab.live_page_cnt(), 1);
  }

  // A page whose newest generation reaches the cap still reclaims, and the
  // floor wraps instead of saturating.
  let slot_nn = slab.get_ptr_checked(key).expect("slot is live");
  assert!(slab.free(key));
  // SAFETY: the slot is free but its page is live, and the table is not
  // borrowed while the raw write replaces the generation.
  unsafe { slot_nn.as_ptr().write(InFlightSlot::new(IN_FLIGHT_GEN_MAX)) };
  assert_eq!(slab.live_slot_cnt(), 0);
  assert!(slab.has_reclaimable());
  assert_eq!(slab.reclaim_idle(1_000_000_000), 1);
  assert_eq!(slab.live_page_cnt(), 0);
  assert_eq!(slab.gen_floor(), 1, "the floor wraps instead of saturating");
  assert!(slab.get_checked(key).is_none());
}

/// Overwrites the generation of every slot of a fully free page.
fn overwrite_page_gen(slab: &PagedSlab, page_idx: usize, gen_at: impl Fn(usize) -> u32) {
  let base = slab.page_ptr(page_idx).expect("page is live").as_ptr();
  for local_idx in 0..SLOT_PER_PAGE {
    // SAFETY: the page is live and `local_idx` stays in range, so this replaces
    // one free slot with a fresh one; no other borrow of the page exists.
    unsafe {
      base
        .add(local_idx)
        .write(InFlightSlot::new(gen_at(local_idx)))
    };
  }
}

/// Runs idle passes until the single free page of the slab is released.
fn reclaim_one_page(slab: &mut PagedSlab, mut now_ns: u64) {
  let mut freed = 0;
  for _ in 0..64 {
    freed += slab.reclaim_idle(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(freed, 1, "the fully free page must be released");
}

#[test]
fn reclaim_floor_advances_across_the_cap() {
  // Forward half-ring distance, used to move the floor in two steps.
  const HALF: u32 = IN_FLIGHT_GEN_MAX / 2;
  let mut slab = PagedSlab::with_min_keep_page(0);
  let mut now_ns = 1_000_000_000_u64;

  // Step one: release a page whose slots sit half a ring ahead, moving the
  // floor to `1 + HALF` without crossing the cap.
  for _ in 0..SLOT_PER_PAGE {
    let key = slab.alloc(1, 0);
    assert!(slab.free(key));
  }
  overwrite_page_gen(&slab, 0, |_| 1 + HALF);
  reclaim_one_page(&mut slab, now_ns);
  now_ns += 64_000_000_000;
  assert_eq!(slab.gen_floor(), 1 + HALF);
  assert_eq!(slab.live_page_cnt(), 0);

  // Step two: release the reopened page with every slot near the cap, moving
  // the floor to `cap - 2`.
  for _ in 0..SLOT_PER_PAGE {
    let key = slab.alloc(1, 0);
    assert!(slab.free(key));
  }
  overwrite_page_gen(&slab, 0, |_| IN_FLIGHT_GEN_MAX - 2);
  reclaim_one_page(&mut slab, now_ns);
  now_ns += 64_000_000_000;
  assert_eq!(slab.gen_floor(), IN_FLIGHT_GEN_MAX - 2);

  // Step three: one slot wrapped to two while the rest stayed at `cap - 2`. A
  // linear `max` would stay at `cap - 2`; the ring fold must advance to two.
  let old = slab.alloc(1, 0);
  assert_eq!(old.r#gen, IN_FLIGHT_GEN_MAX - 2);
  for _ in 1..SLOT_PER_PAGE {
    let key = slab.alloc(1, 0);
    assert!(slab.free(key));
  }
  assert!(slab.free(old));
  overwrite_page_gen(&slab, 0, |local_idx| {
    if local_idx == 0 {
      2
    } else {
      IN_FLIGHT_GEN_MAX - 2
    }
  });
  assert!(slab.has_reclaimable());
  reclaim_one_page(&mut slab, now_ns);
  assert_eq!(slab.gen_floor(), 2, "the floor follows the wrapped slot");

  // The reopened page hands out generation two, so the old key stays dead.
  let fresh = slab.alloc(1, 0);
  assert_eq!(fresh.idx, old.idx);
  assert_eq!(fresh.r#gen, 2);
  assert!(slab.get_checked(old).is_none());
  assert!(!slab.free(old));
}

#[test]
fn reclaim_floor_does_not_wrap_back_to_one() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let now_ns = 1_000_000_000_u64;

  // Slot zero was used once, so it will hand out two next; every other slot
  // sits at the cap. A linear `max` would wrap the floor back to one and
  // reissue the generation slot zero just used.
  let old = slab.alloc(1, 0);
  assert_eq!(old.r#gen, 1);
  for _ in 1..SLOT_PER_PAGE {
    let key = slab.alloc(1, 0);
    assert!(slab.free(key));
  }
  assert!(slab.free(old));
  overwrite_page_gen(
    &slab,
    0,
    |local_idx| {
      if local_idx == 0 { 2 } else { IN_FLIGHT_GEN_MAX }
    },
  );
  reclaim_one_page(&mut slab, now_ns);
  assert_eq!(slab.gen_floor(), 2, "the floor must not fall back to one");

  let fresh = slab.alloc(1, 0);
  assert_eq!(fresh.idx, old.idx);
  assert_eq!(fresh.r#gen, 2);
  assert!(slab.get_checked(old).is_none());
}
