//! Reclaim, waker and lookup checks split from `paged.rs`.

use core::{
  cell::Cell,
  mem::forget,
  task::{RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use hio_slab::{CompleteAction, PagedSlab, SLOT_PER_PAGE, SlotKey};

/// A 40 B frame handle, above the inline orphan cap and not cross-core safe.
#[repr(C)]
struct Frame {
  data: [u8; 32],
  log: Rc<Cell<usize>>,
}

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
    assert_eq!(self.data[0], 9);
  }
}

#[test]
fn lookup_idx_addr_match_and_reject() {
  let mut slab = PagedSlab::new();
  let key = slab.alloc(7, 3);
  let addr = slab
    .get_ptr_checked(key)
    .expect("slot is live")
    .as_ptr()
    .addr();

  // A matching address resolves to the same key and the live slot keeps its
  // generation.
  let (found, slot_nn) = slab
    .lookup_idx_addr(key.idx, addr)
    .expect("live slot address");
  assert_eq!(found, key);
  assert_eq!(slot_nn.as_ptr().addr(), addr);
  // SAFETY: `slot_nn` addresses the live slot the table just returned.
  assert_eq!(unsafe { slot_nn.as_ref().r#gen() }, found.r#gen);

  // An address inside the slot but not at its start is rejected.
  assert!(slab.lookup_idx_addr(key.idx, addr + 1).is_none());

  // A sibling slot address belongs to another index of the same page.
  let sib = slab.alloc(7, 3);
  let sib_addr = slab
    .get_ptr_checked(sib)
    .expect("slot is live")
    .as_ptr()
    .addr();
  assert_ne!(sib_addr, addr);
  assert!(slab.lookup_idx_addr(key.idx, sib_addr).is_none());
  assert!(slab.lookup_idx_addr(sib.idx, addr).is_none());

  // Indexes outside the directory never resolve.
  assert!(slab.lookup_idx_addr(u32::MAX, addr).is_none());
  assert!(slab.lookup_idx_addr(SLOT_PER_PAGE as u32, addr).is_none());

  // A freed slot keeps its address but stops resolving.
  assert!(slab.free(sib));
  assert!(slab.lookup_idx_addr(sib.idx, sib_addr).is_none());
}

#[test]
fn page_ptr_live_reclaimed_and_pop() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let mut key_li = Vec::new();
  for _ in 0..2 * SLOT_PER_PAGE {
    key_li.push(slab.alloc(5, 0));
  }
  let anchor = slab.alloc(5, 0);
  assert_eq!(anchor.idx as usize, 2 * SLOT_PER_PAGE);
  assert_eq!(slab.live_page_cnt(), 3);

  // Slot zero sits at the page start, so its address is the page address.
  let page0_addr = slab.page_ptr(0).expect("page zero is live").as_ptr().addr();
  assert_eq!(
    page0_addr,
    slab
      .get_ptr_checked(key_li[0])
      .expect("slot is live")
      .as_ptr()
      .addr()
  );
  let page2_addr = slab.page_ptr(2).expect("page two is live").as_ptr().addr();
  assert_eq!(
    page2_addr,
    slab
      .get_ptr_checked(anchor)
      .expect("slot is live")
      .as_ptr()
      .addr()
  );
  let gone_key = key_li[SLOT_PER_PAGE];
  let gone_addr = slab
    .get_ptr_checked(gone_key)
    .expect("slot is live")
    .as_ptr()
    .addr();

  // Keep one slot of page zero and the anchor of page two, so only the middle
  // page is fully free and reclaimable.
  for &key in &key_li[1..] {
    assert!(slab.free(key));
  }
  for round in 0..8_u64 {
    slab.reclaim_idle((round + 1) * 1_000_000_000);
  }
  assert_eq!(slab.live_page_cnt(), 2);
  assert_eq!(
    slab.page_ptr(0).map(|p| p.as_ptr().addr()),
    Some(page0_addr)
  );
  assert_eq!(
    slab.page_ptr(2).map(|p| p.as_ptr().addr()),
    Some(page2_addr)
  );
  // The reclaimed middle entry is a hole, and its old address names nobody.
  assert!(slab.page_ptr(1).is_none());
  assert!(slab.lookup_idx_addr(gone_key.idx, gone_addr).is_none());
  assert!(!slab.free(gone_key));
  assert!(slab.page_ptr(3).is_none());

  // Freeing the rest lets the directory shrink to nothing.
  assert!(slab.free(key_li[0]));
  assert!(slab.free(anchor));
  for round in 0..32_u64 {
    slab.reclaim_idle((round + 1) * 1_000_000_000);
  }
  assert_eq!(slab.live_page_cnt(), 0);
  assert!(slab.page_ptr(0).is_none());
  assert!(slab.lookup_idx_addr(anchor.idx, page2_addr).is_none());
}

#[test]
fn drop_slab_release_orphan() {
  let log = Rc::new(Cell::new(0_usize));
  let mut key_li = Vec::new();
  {
    let mut slab = PagedSlab::new();
    for _ in 0..200 {
      key_li.push(slab.alloc(4, 0));
    }
    for &key in &key_li {
      let slot = slab.get_checked_mut(key).expect("slot is live");
      assert!(!slot.abandon(Frame::new(&log)).0);
    }
    assert_eq!(slab.live_slot_cnt(), key_li.len());
    assert_eq!(log.get(), 0);
  }
  // Dropping the table drops every page, and every page drops its payloads.
  assert_eq!(log.get(), key_li.len());
  assert_eq!(Rc::strong_count(&log), 1);
}

#[test]
fn partial_free_page_reopens_without_growth() {
  let mut slab = PagedSlab::new();
  let mut key_li = Vec::new();
  for _ in 0..SLOT_PER_PAGE {
    key_li.push(slab.alloc(9, 0));
  }
  assert_eq!(slab.live_page_cnt(), 1);

  // The first free leaves a full page, so `avail` must be restored; the second
  // free happens while another hole already exists.
  assert!(slab.free(key_li[0]));
  assert!(slab.free(key_li[1]));

  // Both holes reopen on the same page instead of opening a new one.
  let first_reuse = slab.alloc(9, 0);
  let second_reuse = slab.alloc(9, 0);
  assert_eq!(
    (first_reuse.idx, second_reuse.idx),
    (key_li[0].idx, key_li[1].idx)
  );
  assert_eq!(slab.live_page_cnt(), 1);
  assert_eq!(slab.live_page_cnt() * 4096, 4096);
}

#[test]
fn vacant_page_reuse_and_limit() {
  let mut slab = PagedSlab::with_min_keep_page(0);
  let mut key_li = Vec::new();
  for _ in 0..SLOT_PER_PAGE {
    key_li.push(slab.alloc(5, 0));
  }
  let anchor = slab.alloc(5, 0);
  assert_eq!(anchor.idx as usize, SLOT_PER_PAGE);
  assert_eq!(slab.live_page_cnt(), 2);

  // Free the whole first page and leave the second one live.
  for &key in &key_li {
    assert!(slab.free(key));
  }
  assert_eq!(slab.live_slot_cnt(), 1);
  assert_eq!(slab.reclaim_idle(1_000_000_000), 1);
  assert_eq!(slab.live_page_cnt(), 1);
  assert!(slab.get_checked(anchor).is_some());

  // The batch fills page one and then reopens the reclaimed entry.
  let mut new_li = Vec::new();
  for _ in 0..SLOT_PER_PAGE {
    new_li.push(slab.alloc(5, 0));
  }
  assert!(
    new_li
      .iter()
      .all(|key| (key.idx as usize) < 2 * SLOT_PER_PAGE),
    "directory must not grow past the two live entries"
  );
  assert_eq!(new_li[0].idx as usize, SLOT_PER_PAGE + 1);
  assert_eq!(new_li[SLOT_PER_PAGE - 1].idx as usize, 0);
  assert_eq!(slab.live_page_cnt(), 2);
  assert_eq!(slab.live_page_cnt() * 4096, 2 * 4096);

  // Keys outside the directory and keys of a stale generation are rejected.
  let beyond = SlotKey::new((3 * SLOT_PER_PAGE) as u32, 0);
  assert!(slab.get_ptr_checked(beyond).is_none());
  assert!(!slab.free(beyond));
  let huge = SlotKey::new(u32::MAX, 0);
  assert!(slab.get_ptr_checked(huge).is_none());
  assert!(!slab.free(huge));
  let last = new_li[SLOT_PER_PAGE - 1];
  let stale = SlotKey::new(last.idx, last.r#gen - 1);
  assert!(slab.get_ptr_checked(stale).is_none());
  assert!(!slab.free(stale));
  assert_eq!(slab.live_slot_cnt(), SLOT_PER_PAGE + 1);

  // A freed slot is rejected everywhere while its page stays live.
  assert!(slab.free(last));
  assert!(slab.get_ptr_checked(last).is_none());
  assert!(slab.get_checked(last).is_none());
  assert!(slab.get_checked_mut(last).is_none());
  assert!(!slab.free(last));
  assert_eq!(slab.live_slot_cnt(), SLOT_PER_PAGE);
}

#[test]
fn hot_page_cache_survives_reclaim_and_reuse() {
  let mut slab = PagedSlab::new();
  // Fill page zero so the next claim opens and caches page one.
  let mut key_li = Vec::new();
  for _ in 0..SLOT_PER_PAGE {
    key_li.push(slab.alloc(7, 0));
  }
  let hot_key = slab.alloc(7, 0);
  assert_eq!(hot_key.idx as usize, SLOT_PER_PAGE);
  assert_eq!(slab.live_page_cnt(), 2);

  // Release the cached page's only slot, then every slot of page zero.
  assert!(slab.free(hot_key));
  for &key in &key_li {
    assert!(slab.free(key));
  }
  assert_eq!(slab.live_slot_cnt(), 0);
  // Reclaiming from the top releases the cached page, so the next claim has to
  // reopen a page instead of trusting a stale cached address.
  assert_eq!(slab.reclaim_idle(1_000_000_000), 1);
  assert_eq!(slab.live_page_cnt(), 1);

  let fresh = slab.alloc(7, 0);
  assert_eq!(fresh.idx as usize, 0);
  assert!(slab.get_checked(fresh).is_some());
  assert!(slab.free(fresh));
  assert_eq!(slab.live_slot_cnt(), 0);
}

#[test]
fn lowest_page_wins_after_lower_free() {
  let mut slab = PagedSlab::new();
  let mut page0 = Vec::new();
  for _ in 0..SLOT_PER_PAGE {
    page0.push(slab.alloc(0, 0));
  }
  let page1 = slab.alloc(0, 0);
  assert_eq!(page1.idx as usize, SLOT_PER_PAGE);
  // Page zero now has a free slot and is lower than the page that served the
  // last claim, so the next claim must return to page zero.
  assert!(slab.free(page0[0]));
  let next = slab.alloc(0, 0);
  assert_eq!(next.idx as usize, 0, "lowest available page must win");
}

#[test]
fn take_result_and_free_harvests_once() {
  let mut slab = PagedSlab::new();
  let key = slab.alloc(4, 7);
  let slot = slab.get_checked_mut(key).expect("slot is live");
  assert!(matches!(slot.complete(0, 3, false), CompleteAction::None));

  // The harvest reads the completed result and releases the slot in one step.
  assert_eq!(slab.take_result_and_free(key), Some((0, 3)));
  assert_eq!(slab.live_slot_cnt(), 0);

  // The released slot no longer matches the key, so a second harvest rejects.
  assert_eq!(slab.take_result_and_free(key), None);
  assert_eq!(slab.live_slot_cnt(), 0);

  // A live slot that has not completed is not harvested and keeps its slot.
  let pending = slab.alloc(4, 7);
  assert_eq!(slab.take_result_and_free(pending), None);
  assert_eq!(slab.live_slot_cnt(), 1);
}

#[test]
fn take_waker_li_drains_parked_wakers() {
  let log = Rc::new(Cell::new(0_usize));
  let mut slab = PagedSlab::new();
  let k0 = slab.alloc(2, 0);
  let k1 = slab.alloc(2, 0);
  let noop = Waker::noop();
  slab
    .get_checked_mut(k0)
    .expect("slot is live")
    .register_waker(noop);
  slab
    .get_checked_mut(k1)
    .expect("slot is live")
    .arm_waker(noop);

  let mut waker_li = Vec::new();
  slab.take_waker_li(&mut waker_li);
  assert_eq!(waker_li.len(), 2);
  // Draining the wakers keeps both slots occupied for their kernel operations.
  assert_eq!(slab.live_slot_cnt(), 2);

  // A `Waiting` slot drops its (now empty) waker through the slow free path.
  assert!(slab.free(k0));
  assert_eq!(slab.live_slot_cnt(), 1);

  // An `Orphan` slot releases its payload through the same slow free path.
  let slot = slab.get_checked_mut(k1).expect("slot is live");
  assert!(!slot.abandon(Frame::new(&log)).0);
  assert_eq!(log.get(), 0);
  assert!(slab.free(k1));
  assert_eq!(log.get(), 1);
  assert_eq!(slab.live_slot_cnt(), 0);
}

/// Waker payload whose live handles are the `Rc` strong count.
struct Probe;

static PROBE_VTABLE: RawWakerVTable =
  RawWakerVTable::new(probe_clone, probe_wake, probe_wake_by_ref, probe_drop);

/// Clones the probe handle.
///
/// # Safety
///
/// `data` must own one strong count of a live `Probe`.
unsafe fn probe_clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` owns a strong count, and this call adds another one.
  unsafe { Rc::increment_strong_count(data.cast::<Probe>()) };
  RawWaker::new(data, &PROBE_VTABLE)
}

/// Releases the probe handle after a consuming wake.
///
/// # Safety
///
/// `data` must own one strong count of a live `Probe`.
unsafe fn probe_wake(data: *const ()) {
  // SAFETY: the caller transfers the data pointer's strong count.
  drop(unsafe { Rc::from_raw(data.cast::<Probe>()) });
}

/// Releases nothing: a shared wake keeps the handle.
///
/// # Safety
///
/// `data` must own one strong count of a live `Probe`.
unsafe fn probe_wake_by_ref(_data: *const ()) {}

/// Releases the probe handle.
///
/// # Safety
///
/// `data` must own one strong count of a live `Probe`.
unsafe fn probe_drop(data: *const ()) {
  // SAFETY: the caller transfers the data pointer's strong count.
  drop(unsafe { Rc::from_raw(data.cast::<Probe>()) });
}

/// Builds a waker that owns one extra strong count of `probe`.
fn probe_waker(probe: &Rc<Probe>) -> Waker {
  // The waker takes over this clone instead of the caller's handle.
  let owned = Rc::clone(probe);
  let raw = RawWaker::new(Rc::as_ptr(&owned).cast(), &PROBE_VTABLE);
  forget(owned);
  // SAFETY: `raw` owns one strong count of a live `Probe` and its vtable
  // matches that data, so every callback is sound.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn free_take_waker_returns_the_parked_waker() {
  let probe = Rc::new(Probe);
  let waker = probe_waker(&probe);
  let mut slab = PagedSlab::new();
  let key = slab.alloc(3, 0);
  slab
    .get_checked_mut(key)
    .expect("slot is live")
    .register_waker(&waker);
  assert_eq!(
    Rc::strong_count(&probe),
    3,
    "caller, probe and slot handles"
  );

  let (released, displaced) = slab.free_take_waker(key);
  assert!(released);
  let displaced = displaced.expect("a waiting slot parks a waker");
  assert!(displaced.will_wake(&waker), "the original waker comes back");
  assert_eq!(
    Rc::strong_count(&probe),
    3,
    "the release must hand the waker over instead of dropping it"
  );
  assert_eq!(slab.live_slot_cnt(), 0);

  // A completed slot parks no waker, so the variant reports none.
  let key = slab.alloc(3, 0);
  {
    let slot = slab.get_checked_mut(key).expect("slot is live");
    slot.arm_waker(&waker);
    let _ = slot.complete(0, 0, false);
  }
  let (released, displaced) = slab.free_take_waker(key);
  assert!(released);
  assert!(displaced.is_none(), "a completed slot parks no waker");

  drop(waker);
  drop(displaced);
}
