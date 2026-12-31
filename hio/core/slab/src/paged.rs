//! Reclaimable 4KB micro page holding 64 in-flight slots.
//!
//! A page is allocated with its own 4KB alignment, so every slot address stays
//! fixed for the whole life of the page: a kernel overlay such as an
//! `OVERLAPPED` or an `iovec` keeps pointing at valid memory across growth,
//! reclamation and reuse of the surrounding directory.
//!
//! A two-level `u64` bitmap finds the lowest page with a free slot and the
//! lowest free slot inside it with two `trailing_zeros` instructions. A fully
//! free page (`free_mask == u64::MAX`) provably holds no in-flight kernel
//! reference, because an `Orphan` slot keeps its bit clear until the
//! completion arrives. Such a page is released by [`PagedSlab::reclaim_idle`],
//! and the next page opened at that directory entry starts every slot at
//! `gen_floor`, which advances past the newest generation the released page
//! ever handed out. The generation wraps at
//! [`IN_FLIGHT_GEN_MAX`](crate::slot::IN_FLIGHT_GEN_MAX) instead of retiring, so
//! the floor never saturates and a page always returns to the allocator. A late
//! completion cannot hit a recycled slot until that slot's generation wraps,
//! which takes on the order of `IN_FLIGHT_GEN_MAX` reuses of the same slot.
//!
//! Directory entries and bitmaps are only touched through raw pointers, so no
//! intermediate `&Page` is formed and Tree Borrows keeps sibling slot borrows
//! independent.

use alloc::vec::Vec;
use core::{
  marker::PhantomData,
  ptr::{self, NonNull},
  task::Waker,
};

use hio_trait::{BitDir, EwmaWatermark};

use crate::{
  bit_iter::BitIter,
  key,
  slot::{IN_FLIGHT_GEN_MAX, InFlightSlot, SlotKey},
};

mod page;

pub use page::Page;
use page::{alloc_page, dealloc_page, slot_ptr};

/// Number of in-flight slots in one 4KB page.
pub const SLOT_PER_PAGE: usize = 64;

/// Largest page count whose highest slot index still fits the `u32` key.
///
/// `MAX_PAGE_CNT * SLOT_PER_PAGE` is exactly `u32::MAX + 1`, so page
/// `MAX_PAGE_CNT` would start past the last representable index.
const MAX_PAGE_CNT: usize = ((u32::MAX as u64 + 1) / SLOT_PER_PAGE as u64) as usize;

/// One directory entry: the page address and the free-slot bitmap.
///
/// Bit `i` of `free_mask` is `1` when slot `i` is free. An occupied, orphaned
/// or not yet opened slot keeps its bit clear, so a full mask is the reclaim
/// proof.
struct PageDir {
  page_ptr: *mut Page,
  free_mask: u64,
}

/// `hot_page_idx` value while no page is cached.
const NO_HOT_PAGE: usize = usize::MAX;

/// Page-granular slot table that returns idle 4KB pages to the allocator.
///
/// The table is `!Send + !Sync`: pages hold `!Send` orphan payloads, so the
/// owner must stay on the core that created it.
pub struct PagedSlab {
  page_dir_li: Vec<PageDir>,
  /// Directory index of the page that most recently served an allocation.
  ///
  /// The claim and release paths read the cached page address and free mask
  /// instead of walking `avail` and the directory first, which shortens the
  /// dependent load chain between a slot and its page. The cache is only a
  /// mirror: every update is written through to `page_dir_li`, so scans such as
  /// `reclaim_idle` and `live_max_idx` still read the authoritative mask.
  hot_page_idx: usize,
  /// Page address cached for `hot_page_idx`; null when the cache is cold.
  hot_page_ptr: *mut Page,
  /// Free mask cached for `hot_page_idx`; always equal to `dir.free_mask`.
  hot_free_mask: u64,
  /// Lowest directory index that still has a free slot.
  ///
  /// Claims must stay dense: a page that became available below the cached one
  /// wins over the cache. Tracking the lowest index as a plain field keeps that
  /// check to one compare instead of a fresh `avail` scan.
  low_avail_page: usize,
  /// Bit `1` when the page has at least one free slot.
  avail: BitDir,
  live_slot_cnt: usize,
  /// Smoothed high-water mark of the live slot count.
  watermark: EwmaWatermark,
  /// Bit `1` when the directory entry holds no page.
  vacant: BitDir,
  /// Generation every newly opened page starts from.
  gen_floor: u32,
  live_page_cnt: usize,
  min_keep_page: usize,
  _not_send: PhantomData<*mut ()>,
}

impl PagedSlab {
  /// Creates an empty table that always keeps one page open.
  #[inline]
  pub fn new() -> Self {
    Self::with_min_keep_page(1)
  }

  /// Creates an empty table that keeps at least `min_keep_page` pages open.
  pub fn with_min_keep_page(min_keep_page: usize) -> Self {
    Self {
      page_dir_li: Vec::new(),
      hot_page_idx: NO_HOT_PAGE,
      hot_page_ptr: ptr::null_mut(),
      hot_free_mask: 0,
      low_avail_page: NO_HOT_PAGE,
      avail: BitDir::new(),
      live_slot_cnt: 0,
      watermark: EwmaWatermark::new(),
      vacant: BitDir::new(),
      gen_floor: 1,
      live_page_cnt: 0,
      min_keep_page,
      _not_send: PhantomData,
    }
  }

  /// Takes the lowest free slot of a live page, or opens one.
  #[inline]
  fn open_slot_page(&mut self) -> usize {
    match self.avail.lowest() {
      Some(page_idx) => page_idx,
      None => self.open_page(),
    }
  }

  /// Opens a page in a vacant directory entry, or appends a new one.
  ///
  /// The 4KB allocation and its 64 slot initializations are far off the hot
  /// path, so the function is kept out of line instead of bloating `alloc`.
  #[cold]
  #[inline(never)]
  fn open_page(&mut self) -> usize {
    if let Some(page_idx) = self.vacant.lowest() {
      let page_ptr = alloc_page(self.gen_floor);
      let dir = &mut self.page_dir_li[page_idx];
      dir.page_ptr = page_ptr;
      dir.free_mask = u64::MAX;
      self.low_avail_page = self.low_avail_page.min(page_idx);
      self.vacant.clear(page_idx);
      self.avail.set(page_idx);
      self.live_page_cnt += 1;
      return page_idx;
    }
    let page_idx = self.page_dir_li.len();
    // The cap lives here, off the hot allocation path: every index of this page
    // then fits the `u32` slot key without a per-allocation check.
    assert!(page_idx < MAX_PAGE_CNT, "slot index overflow");
    let page_ptr = alloc_page(self.gen_floor);
    self.page_dir_li.push(PageDir {
      page_ptr,
      free_mask: u64::MAX,
    });
    self.low_avail_page = self.low_avail_page.min(page_idx);
    self.avail.set(page_idx);
    self.live_page_cnt += 1;
    page_idx
  }

  /// Allocates one slot and returns its generation-guarded key.
  ///
  /// # Panics
  /// Panics when the slot index would exceed `u32::MAX`, because a key index
  /// must fit the kernel user value.
  #[inline]
  pub fn alloc(&mut self, kind: u8, aux: u16) -> SlotKey {
    self.alloc_with_ptr(kind, aux).0
  }

  /// Allocates one slot and returns its key together with its address.
  ///
  /// The address is the one the allocation already computed, so a submission
  /// that immediately hands it to the kernel never resolves the key a second
  /// time through the directory and generation check of [`Self::get_ptr_checked`].
  ///
  /// # Panics
  /// Panics when the slot index would exceed `u32::MAX`, because a key index
  /// must fit the kernel user value.
  #[inline]
  pub fn alloc_with_ptr(&mut self, kind: u8, aux: u16) -> (SlotKey, NonNull<InFlightSlot>) {
    let (page_idx, old_mask) = match self.hot_claim() {
      Some((page_idx, old_mask)) => (page_idx, old_mask),
      None => self.claim_slow(),
    };
    debug_assert!(old_mask != 0, "available page has no free slot");
    let local_idx = old_mask.trailing_zeros() as usize;
    let new_mask = old_mask & (old_mask - 1);
    if new_mask == 0 {
      self.page_full(page_idx);
    }
    // Write the cache through to the directory so every scan keeps reading the
    // authoritative mask.
    // SAFETY: `page_idx` names a live directory entry and the raw projection
    // keeps the store independent of the slot borrow below.
    unsafe { (*self.page_dir_li.as_mut_ptr().add(page_idx)).free_mask = new_mask };
    self.hot_free_mask = new_mask;
    let page_ptr = self.hot_page_ptr;
    // SAFETY: `page_ptr` is a live page of this table and `local_idx` is the
    // free slot just claimed, so no other borrow of that slot exists. Only the
    // slot pointer is formed, never a `&Page`, so sibling slots keep
    // independent borrow stacks.
    let slot_nn = unsafe { NonNull::new_unchecked(slot_ptr(page_ptr, local_idx)) };
    // SAFETY: `slot_nn` addresses the live slot just claimed and nothing else
    // borrows it.
    let slot = unsafe { &mut *slot_nn.as_ptr() };
    slot.arm(kind, aux);
    let r#gen = slot.r#gen();
    self.live_slot_cnt += 1;
    self.watermark.note(self.live_slot_cnt);
    // `open_page` capped the directory at `MAX_PAGE_CNT`, so the product and
    // the slot offset stay below `u32::MAX + 1` and the cast never truncates.
    let idx = (page_idx * SLOT_PER_PAGE + local_idx) as u32;
    (SlotKey::new(idx, r#gen), slot_nn)
  }

  /// Releases the slot named by `key` and advances its generation.
  ///
  /// Returns `false` when the key does not name a live slot of the current
  /// generation. A released slot always returns to its page, wrapping its
  /// generation at [`IN_FLIGHT_GEN_MAX`], so no slot can pin a page forever.
  ///
  /// The slot may sit in any occupied state: a `Completed` slot returns to its
  /// page, an `Orphan` slot releases its payload first, and an operation the
  /// kernel never accepted may be freed while still `Submitted`. The caller
  /// must ensure the kernel no longer references the slot context before the
  /// free.
  ///
  /// The walk mirrors [`Self::get_ptr_checked`] inline instead of calling it,
  /// so the slot address comes from one bounds check and the returned bit is
  /// merged directly through `Self::return_slot_dir` without a second lookup.
  #[inline]
  pub fn free(&mut self, key: SlotKey) -> bool {
    self.free_inner(key, false).0
  }

  /// Releases the slot named by `key` and hands back its parked waker.
  ///
  /// A cancellation drops a future whose slot may still be `Waiting` or
  /// `PendingNotif`, so this variant returns the waker instead of destroying it
  /// under the caller's driver borrow: a waker destructor is user code and may
  /// re-enter the driver. Returns `false` when the key does not name a live slot
  /// of the current generation.
  #[inline]
  pub fn free_take_waker(&mut self, key: SlotKey) -> (bool, Option<Waker>) {
    self.free_inner(key, true)
  }

  /// Shared release walk of [`Self::free`] and [`Self::free_take_waker`].
  ///
  /// `take_waker` is a constant at both call sites, so the extra branch folds
  /// away and the completed-slot hot path of [`Self::free`] stays free of
  /// waker traffic.
  #[inline]
  fn free_inner(&mut self, key: SlotKey, take_waker: bool) -> (bool, Option<Waker>) {
    let idx = key.idx as usize;
    let page_idx = idx / SLOT_PER_PAGE;
    let local_idx = idx % SLOT_PER_PAGE;
    // A reclaimed entry holds no page and an occupied slot keeps its bit
    // clear, so both rejects prove nothing else touched the entry.
    let Some((page_ptr, free_mask)) = self.page_state(page_idx) else {
      return (false, None);
    };
    // SAFETY: the entry holds a live page and `local_idx` stays below the slot
    // count, so the computed address is a live slot. Only the slot pointer is
    // formed, never a `&Page`, so sibling slots keep independent borrow stacks.
    let mut slot_nn = unsafe { NonNull::new_unchecked(slot_ptr(page_ptr, local_idx)) };
    // SAFETY: `slot_nn` addresses a live slot; reading `gen` (4B) and `meta`
    // (4B) separately matches the store widths and avoids STLF stalls.
    let slot_gen = unsafe { InFlightSlot::gen_raw(slot_nn) };
    // SAFETY: `slot_nn` addresses a live slot.
    let state_raw = unsafe { InFlightSlot::state_raw_ptr(slot_nn) };
    if slot_gen != key.r#gen || !InFlightSlot::raw_is_occupied(state_raw) {
      return (false, None);
    }
    // The caller's driver borrow is still live, so a waker this release takes
    // must leave with the release instead of dropping here.
    let displaced = if take_waker {
      // SAFETY: the checks above proved the slot is occupied by `key` and
      // `&mut self` excludes every other borrow, so this borrow is exclusive.
      unsafe { slot_nn.as_mut() }.take_waker()
    } else {
      None
    };
    // SAFETY: the checks above proved the slot is occupied by `key` and `&mut
    // self` excludes every other borrow, so this borrow is exclusive.
    let leftover = unsafe { slot_nn.as_mut() }.reset_free_known(slot_gen, state_raw);
    debug_assert!(
      !take_waker || leftover.is_none(),
      "free_take_waker removed the waker before the reset",
    );
    self.live_slot_cnt -= 1;
    self.release_bits(page_idx, local_idx, free_mask);
    (true, displaced.or(leftover))
  }

  /// Cached page that can serve the next claim.
  ///
  /// Returns `None` when the page is full or when a lower page became
  /// available, because the claim must keep filling pages lowest-first.
  #[inline]
  fn hot_claim(&self) -> Option<(usize, u64)> {
    if self.hot_page_idx != NO_HOT_PAGE
      && self.hot_page_idx == self.low_avail_page
      && self.hot_free_mask != 0
    {
      debug_assert!(self.hot_page_idx < self.page_dir_li.len());
      debug_assert!(!self.hot_page_ptr.is_null());
      return Some((self.hot_page_idx, self.hot_free_mask));
    }
    None
  }

  /// Cold claim path: reopens a page or refreshes the directory lookup.
  ///
  /// Kept out of line so the hot claim body stays small enough for the
  /// compiler to inline it into a tight alloc/free loop.
  #[cold]
  #[inline(never)]
  fn claim_slow(&mut self) -> (usize, u64) {
    let page_idx = self.open_slot_page();
    // SAFETY: every bit of `avail` and `vacant` names a pushed directory
    // entry, so the page index just picked stays inside `page_dir_li` and
    // the bounds check is dead weight on the hot claim path.
    let dir = unsafe { self.page_dir_li.get_unchecked(page_idx) };
    debug_assert!(!dir.page_ptr.is_null() && dir.free_mask != 0);
    self.hot_page_idx = page_idx;
    self.hot_page_ptr = dir.page_ptr;
    self.hot_free_mask = dir.free_mask;
    // `open_slot_page` always returns the lowest page that can serve a claim,
    // so the dense order is restored even when the cache pointed at a higher
    // page.
    self.low_avail_page = page_idx;
    (page_idx, dir.free_mask)
  }

  /// Cold path when the page named by `page_idx` just lost its last free slot.
  #[cold]
  #[inline(never)]
  fn page_full(&mut self, page_idx: usize) {
    self.avail.clear(page_idx);
    // The lowest available page just filled, so move the floor to the next
    // page the bitmap names instead of falling back on the next claim.
    if page_idx == self.low_avail_page {
      self.low_avail_page = self.avail.lowest().unwrap_or(NO_HOT_PAGE);
    }
  }

  /// Page address and free mask of a live directory entry.
  ///
  /// The cached page is served without touching the directory, so a release on
  /// the page that served the last claim does not reload it.
  #[inline]
  fn page_state(&self, page_idx: usize) -> Option<(*mut Page, u64)> {
    if page_idx == self.hot_page_idx {
      debug_assert!(page_idx < self.page_dir_li.len());
      debug_assert!(!self.hot_page_ptr.is_null());
      return Some((self.hot_page_ptr, self.hot_free_mask));
    }
    let dir = self.page_dir_li.get(page_idx)?;
    if dir.page_ptr.is_null() {
      return None;
    }
    Some((dir.page_ptr, dir.free_mask))
  }

  /// Returns the bit of a released slot to its page and marks `avail` when the
  /// page leaves the full state.
  #[inline]
  fn release_bits(&mut self, page_idx: usize, local_idx: usize, free_mask: u64) {
    let new_mask = free_mask | (1u64 << local_idx);
    // SAFETY: `page_idx` names a live entry whose mask the caller just read,
    // and a raw projection keeps the store independent of the slot borrow.
    unsafe { (*self.page_dir_li.as_mut_ptr().add(page_idx)).free_mask = new_mask };
    if page_idx == self.hot_page_idx {
      self.hot_free_mask = new_mask;
    }
    if free_mask == 0 {
      self.low_avail_page = self.low_avail_page.min(page_idx);
      self.avail.set(page_idx);
    }
  }

  /// Harvests the completion result and frees the slot in one lookup when `Completed`.
  ///
  /// Returns `None` without freeing when the key does not match a completed
  /// live slot.
  #[inline]
  pub fn take_result_and_free(&mut self, key: SlotKey) -> Option<(i32, u32)> {
    let idx = key.idx as usize;
    let page_idx = idx / SLOT_PER_PAGE;
    let local_idx = idx % SLOT_PER_PAGE;
    // A reclaimed entry holds no page.
    let (page_ptr, free_mask) = self.page_state(page_idx)?;
    // SAFETY: `page_ptr` is a live page and `local_idx < SLOT_PER_PAGE`.
    let mut slot_nn = unsafe { NonNull::new_unchecked(slot_ptr(page_ptr, local_idx)) };
    // SAFETY: `slot_nn` addresses a live slot.
    let slot_gen = unsafe { InFlightSlot::gen_raw(slot_nn) };
    // SAFETY: `slot_nn` addresses a live slot.
    let state_raw = unsafe { InFlightSlot::state_raw_ptr(slot_nn) };
    if slot_gen != key.r#gen || !InFlightSlot::raw_is_completed(state_raw) {
      return None;
    }
    // SAFETY: `slot_gen` and `state_raw` proved the slot belongs to `key` and
    // is completed, and `&mut self` grants exclusive access.
    let slot = unsafe { slot_nn.as_mut() };
    let out = slot.take_result();
    slot.reset_free_completed(slot_gen);
    self.live_slot_cnt -= 1;
    self.release_bits(page_idx, local_idx, free_mask);
    out
  }

  /// Resolves `idx` to the slot pointer of a live page entry.
  ///
  /// Returns `None` for an index outside the directory or an entry without a
  /// page; callers validate generation and occupied state from `gen_raw` and `state_raw_ptr`.
  #[inline]
  fn slot_nn_by_idx(&self, idx: usize) -> Option<NonNull<InFlightSlot>> {
    let page_idx = idx / SLOT_PER_PAGE;
    let local_idx = idx % SLOT_PER_PAGE;
    let dir = self.page_dir_li.get(page_idx)?;
    if dir.page_ptr.is_null() {
      return None;
    }
    // SAFETY: the entry holds a live page and `local_idx` stays below the slot
    // count, so the computed address is a live slot.
    Some(unsafe { NonNull::new_unchecked(slot_ptr(dir.page_ptr, local_idx)) })
  }

  /// Resolves `key` to a raw slot pointer without forming a reference.
  ///
  /// This is the address a driver hands to the kernel: it stays valid until the
  /// slot is freed, even while other pages are reclaimed.
  #[inline]
  pub fn get_ptr_checked(&self, key: SlotKey) -> Option<NonNull<InFlightSlot>> {
    let slot_nn = self.slot_nn_by_idx(key.idx as usize)?;
    // SAFETY: `slot_nn` addresses a live slot.
    let slot_gen = unsafe { InFlightSlot::gen_raw(slot_nn) };
    // SAFETY: `slot_nn` addresses a live slot.
    let state_raw = unsafe { InFlightSlot::state_raw_ptr(slot_nn) };
    if slot_gen != key.r#gen || !InFlightSlot::raw_is_occupied(state_raw) {
      return None;
    }
    Some(slot_nn)
  }

  /// Resolves `idx` to its key and slot pointer, proving the slot still sits at
  /// `expected_addr`.
  ///
  /// A completion reports the overlay address the kernel wrote, so the owner
  /// checks that the slot named by `idx` still owns that address before trusting
  /// the pointer. The slot pointer keeps the allocation provenance of the
  /// directory entry, so the comparison never turns an integer back into a
  /// pointer.
  #[inline]
  pub fn lookup_idx_addr(
    &self,
    idx: u32,
    expected_addr: usize,
  ) -> Option<(SlotKey, NonNull<InFlightSlot>)> {
    let slot_nn = self.slot_nn_by_idx(idx as usize)?;
    if slot_nn.as_ptr().addr() != expected_addr {
      return None;
    }
    // SAFETY: `slot_nn_by_idx` proved the slot belongs to a live page.
    let state_raw = unsafe { InFlightSlot::state_raw_ptr(slot_nn) };
    if !InFlightSlot::raw_is_occupied(state_raw) {
      return None;
    }
    // SAFETY: `slot_nn` addresses a live slot.
    let slot_gen = unsafe { InFlightSlot::gen_raw(slot_nn) };
    Some((SlotKey::new(idx, slot_gen), slot_nn))
  }

  /// Shared view of the slot named by `key`.
  #[inline]
  pub fn get_checked(&self, key: SlotKey) -> Option<&InFlightSlot> {
    let slot_nn = self.get_ptr_checked(key)?;
    // SAFETY: the slot is occupied by `key` and stays at that address while the
    // returned borrow of `self` lives; no `&mut` to it can exist meanwhile.
    Some(unsafe { slot_nn.as_ref() })
  }

  /// Exclusive view of the slot named by `key`.
  #[inline]
  pub fn get_checked_mut(&mut self, key: SlotKey) -> Option<&mut InFlightSlot> {
    let slot_nn = self.get_ptr_checked(key)?;
    // SAFETY: `get_ptr_checked` proved the slot is occupied, and `&mut self`
    // excludes every other borrow of the table. Only this one slot is borrowed,
    // never the enclosing page.
    Some(unsafe { &mut *slot_nn.as_ptr() })
  }

  /// Releases fully free pages above the recent live water mark.
  ///
  /// `now_ns` is a monotonic nanosecond clock. The live count is smoothed with
  /// an integer EWMA, and pages beyond the smoothed need plus a quarter of it
  /// are returned to the allocator. A page is only released when every slot is
  /// free, so an in-flight page is never touched.
  pub fn reclaim_idle(&mut self, now_ns: u64) -> usize {
    let target_slot = self.watermark.observe(self.live_slot_cnt, now_ns);
    let keep_page = Self::keep_page_for(target_slot, self.min_keep_page);
    let mut reclaimed_cnt = 0;
    for page_idx in (0..self.page_dir_li.len()).rev() {
      if self.live_page_cnt <= keep_page {
        break;
      }
      let page_ptr = {
        let dir = &self.page_dir_li[page_idx];
        // An orphan slot keeps its bit clear, so a full mask is the only safe
        // reclaim proof.
        if dir.page_ptr.is_null() || dir.free_mask != u64::MAX {
          continue;
        }
        dir.page_ptr
      };
      // A free slot's generation is the next one it would hand out. Folding
      // each slot into the floor by ring distance keeps the floor moving
      // forward past the newest generation the released page handed out, even
      // when the newest slot wrapped across the cap while the floor stayed
      // behind. A plain `max` would saturate at the cap and reissue a
      // generation the released page already used.
      self.gen_floor = key::fold_floor(
        self.gen_floor,
        (0..SLOT_PER_PAGE).map(|local_idx| {
          // SAFETY: `page_ptr` is a live page and `local_idx` stays in range.
          let slot_nn = unsafe { NonNull::new_unchecked(slot_ptr(page_ptr, local_idx)) };
          // SAFETY: `slot_nn` addresses a live slot of this page.
          unsafe { InFlightSlot::gen_raw(slot_nn) }
        }),
        IN_FLIGHT_GEN_MAX,
      );
      // SAFETY: the page is fully free, so no slot is borrowed and no kernel
      // reference remains; the entry is nulled right below.
      unsafe { dealloc_page(page_ptr) };
      {
        let dir = &mut self.page_dir_li[page_idx];
        dir.page_ptr = ptr::null_mut();
        dir.free_mask = 0;
      }
      if self.hot_page_idx == page_idx {
        self.hot_page_idx = NO_HOT_PAGE;
        self.hot_page_ptr = ptr::null_mut();
        self.hot_free_mask = 0;
      }
      self.avail.clear(page_idx);
      self.vacant.set(page_idx);
      self.live_page_cnt -= 1;
      reclaimed_cnt += 1;
    }

    // Drop trailing vacant entries so the directory shrinks with the table.
    while self
      .page_dir_li
      .last()
      .is_some_and(|dir| dir.page_ptr.is_null())
    {
      self.page_dir_li.pop();
    }
    let page_cnt = self.page_dir_li.len();
    self.avail.clear_from(page_cnt);
    self.vacant.clear_from(page_cnt);
    self.low_avail_page = self
      .page_dir_li
      .iter()
      .position(|dir| !dir.page_ptr.is_null() && dir.free_mask != 0)
      .unwrap_or(NO_HOT_PAGE);
    debug_assert!(
      self.hot_page_idx == NO_HOT_PAGE || self.hot_page_idx < page_cnt,
      "a cached page must stay inside the directory",
    );
    reclaimed_cnt
  }

  /// Number of slots currently owned by an operation.
  #[inline]
  pub fn live_slot_cnt(&self) -> usize {
    self.live_slot_cnt
  }

  /// Moves every parked waiter of the live slots into `out_li`.
  ///
  /// The table keeps its pages; only the owner-side wakers leave. A backend that
  /// abandons the pages at teardown uses this to release the tasks they named
  /// while the memory stays valid for the kernel.
  pub fn take_waker_li(&mut self, out_li: &mut Vec<Waker>) {
    for dir in &mut self.page_dir_li {
      if dir.page_ptr.is_null() {
        continue;
      }
      // A set bit marks a free slot, and a free slot holds no waker.
      for local_idx in BitIter::new(!dir.free_mask) {
        // SAFETY: the page is live and `local_idx` stays in range, so this
        // addresses one slot of it. A cleared mask bit means an operation owns
        // the slot, so the owner side is the only writer of its waker field.
        let slot = unsafe { &mut *slot_ptr(dir.page_ptr, local_idx) };
        out_li.extend(slot.take_waker());
      }
    }
  }

  /// Highest index a live slot currently occupies, or `None` when none is live.
  ///
  /// Pages fill lowest-first, so the answer lives in the highest page that still
  /// holds an occupied slot; the walk stops at the first such page instead of
  /// scanning the whole directory. A caller that keeps a per-index side table
  /// uses this to trim above the live range: while a lower index is free the
  /// allocator never returns one above the live maximum plus one.
  pub fn live_max_idx(&self) -> Option<u32> {
    for (page_idx, dir) in self.page_dir_li.iter().enumerate().rev() {
      if dir.page_ptr.is_null() {
        continue;
      }
      // A clear bit means the slot is occupied or orphaned, so any set bit in
      // this word marks the highest index this page still owns.
      let occupied = !dir.free_mask;
      if occupied != 0 {
        let local_idx = (u64::BITS - 1 - occupied.leading_zeros()) as usize;
        return Some((page_idx * SLOT_PER_PAGE + local_idx) as u32);
      }
    }
    None
  }

  /// Number of pages currently allocated.
  #[inline]
  pub fn live_page_cnt(&self) -> usize {
    self.live_page_cnt
  }

  /// Pages an idle pass keeps for a reclaim target measured in slots.
  ///
  /// One conversion shared by [`Self::reclaim_idle`] and
  /// [`Self::has_reclaimable`], so the reclaim goal and the readiness check
  /// can never drift apart.
  #[inline]
  fn keep_page_for(target_slot: usize, min_keep_page: usize) -> usize {
    target_slot.div_ceil(SLOT_PER_PAGE).max(min_keep_page)
  }

  /// Whether an idle pass could release at least one page.
  ///
  /// Checked off the hot path by scanning `page_dir_li` only when
  /// `live_page_cnt` exceeds the steady-state floor and `min_keep_page`, saving
  /// per-alloc and per-free idle-counter updates. The floor uses
  /// [`EwmaWatermark::steady_target`], the same budget `reclaim_idle` converges
  /// to, so intentional headroom pages never keep the 1 Hz reclaim timer alive.
  #[inline]
  pub fn has_reclaimable(&self) -> bool {
    let floor = Self::keep_page_for(
      self.watermark.steady_target(self.live_slot_cnt),
      self.min_keep_page,
    );
    if self.live_page_cnt <= floor {
      return false;
    }
    self
      .page_dir_li
      .iter()
      .any(|dir| !dir.page_ptr.is_null() && dir.free_mask == u64::MAX)
  }

  /// Pointer to the live page at `page_idx`.
  ///
  /// Returns `None` for an index outside the directory and for a reclaimed
  /// entry, whose page pointer is gone.
  #[inline]
  pub fn page_ptr(&self, page_idx: usize) -> Option<NonNull<InFlightSlot>> {
    self
      .page_dir_li
      .get(page_idx)
      .filter(|dir| !dir.page_ptr.is_null())
      .map(|dir| {
        // SAFETY: `Page::slot_li` sits at offset zero and holds `SLOT_PER_PAGE`
        // slots, so the page pointer already addresses the slot array.
        unsafe { NonNull::new_unchecked(dir.page_ptr.cast::<InFlightSlot>()) }
      })
  }

  /// Generation every newly opened page starts from.
  #[inline]
  pub fn gen_floor(&self) -> u32 {
    self.gen_floor
  }
}

impl Default for PagedSlab {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for PagedSlab {
  fn drop(&mut self) {
    for dir in &mut self.page_dir_li {
      if dir.page_ptr.is_null() {
        continue;
      }
      // SAFETY: the entry owns a live page that no other owner can reach, and it
      // is nulled so the page is released once even if the loop is re-entered.
      unsafe { dealloc_page(dir.page_ptr) };
      dir.page_ptr = ptr::null_mut();
    }
  }
}
