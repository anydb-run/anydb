//! Generation-guarded paged slot table for parked connections.
//!
//! An idle-connection registry keeps one value per parked socket and recycles
//! slots as connections come and go. This table splits that storage into
//! 64-slot pages so a page whose every slot was released can return to the
//! allocator, while a stable page index keeps an outstanding [`SlabKey`]
//! cheap to resolve. Every release advances the generation of its slot, so a
//! key handed out before the release can never reach the value of the next
//! occupant.
//!
//! Each page packs slots as `[MaybeUninit<T>; PAGE_SLOT_CNT]` guarded by a
//! 64-bit occupancy mask (`occ`) and a `Page::drop` guard that cleans up
//! remaining live slots on teardown, verified under Miri.

use alloc::{boxed::Box, vec::Vec};
#[cfg(feature = "test-support")]
use core::ops::Range;
use core::{
  convert::Infallible,
  mem::{MaybeUninit, needs_drop, replace},
};

use hio_trait::{BitDir, EwmaWatermark};

pub use crate::key::GenKey as SlabKey;
use crate::{bit_iter::BitIter, key};

/// Number of slots in one page.
pub const PAGE_SLOT_CNT: usize = 64;

/// One page of generation-guarded slots.
struct Page<T> {
  /// Bit `i` is set while slot `i` holds an initialized value.
  occ: u64,
  /// Generation of every slot, live or awaiting its next handout.
  gen_li: [u32; PAGE_SLOT_CNT],
  /// Slot storage; slot `i` is initialized iff bit `i` of [`Self::occ`] is set.
  val_li: [MaybeUninit<T>; PAGE_SLOT_CNT],
}

impl<T> Page<T> {
  /// Builds a page whose slots all carry `gen`.
  fn new(r#gen: u32) -> Self {
    Self {
      occ: 0,
      gen_li: [r#gen; PAGE_SLOT_CNT],
      val_li: [const { MaybeUninit::uninit() }; PAGE_SLOT_CNT],
    }
  }

  /// Slots that may still receive a value.
  #[inline]
  fn free_mask(&self) -> u64 {
    !self.occ
  }
}

impl<T> Drop for Page<T> {
  fn drop(&mut self) {
    if needs_drop::<T>() {
      // Clearing the mask upfront prevents double-drops if a destructor unwinds.
      let occ = replace(&mut self.occ, 0);
      for local_idx in BitIter::new(occ) {
        // SAFETY: `local_idx` was set in `occ`, so `val_li[local_idx]` holds an
        // initialized value not yet removed or dropped.
        unsafe { self.val_li[local_idx].assume_init_drop() };
      }
    }
  }
}

/// Location of the next candidate slot before insertion mutates the table.
enum SlotSource {
  /// Existing live page whose free bit is set in `avail`.
  Avail,
  /// Previously released hole named by `hole`.
  Hole,
  /// Append a new page at the end of `page_li`.
  NewPage,
}

/// Reclaimable page table that hands out generation-guarded [`SlabKey`]s.
///
/// Pages are allocated on demand and released by [`PagedGenSlab::reclaim_idle`]
/// once every slot of a page is free, so a table that once held a burst of
/// connections shrinks back to the steady-state page count.
pub struct PagedGenSlab<T> {
  /// Pages in index order; a released page leaves `None` behind.
  page_li: Vec<Option<Box<Page<T>>>>,
  /// Bit `i` is set while `page_li[i]` holds a page with at least one free slot.
  avail: BitDir,
  /// Bit `i` is set while `page_li[i]` is a released interior hole.
  hole: BitDir,
  /// Values currently bound to a slot.
  live_cnt: usize,
  /// Live pages currently allocated in `page_li`.
  page_cnt: usize,
  /// Generation every newly opened page starts from.
  gen_floor: u32,
  /// Smoothed high-water mark of the live slot count.
  watermark: EwmaWatermark,
}

impl<T> PagedGenSlab<T> {
  /// Creates an empty table.
  #[inline]
  pub const fn new() -> Self {
    Self {
      page_li: Vec::new(),
      avail: BitDir::new(),
      hole: BitDir::new(),
      live_cnt: 0,
      page_cnt: 0,
      gen_floor: 1,
      watermark: EwmaWatermark::new(),
    }
  }

  /// Current generation floor assigned to freshly opened pages.
  #[inline]
  pub fn gen_floor(&self) -> u32 {
    self.gen_floor
  }

  /// Creates an empty slab starting at the requested generation floor.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  #[inline]
  pub fn with_gen_floor(floor: u32) -> Self {
    let mut slab = Self::new();
    slab.gen_floor = floor;
    slab
  }

  /// Sets slot generations on a live page for white-box wrap verification.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn set_page_gen(&mut self, page_idx: usize, range: Range<usize>, r#gen: u32) {
    if let Some(page) = self
      .page_li
      .get_mut(page_idx)
      .and_then(Option::as_deref_mut)
    {
      page.gen_li[range].fill(r#gen);
    }
  }

  /// Resolves the next free `(source, page_idx, local_idx, r#gen)` without allocating
  /// a new page or modifying `occ`, so a fallible constructor can roll back at zero cost.
  #[inline]
  fn peek_slot(&mut self) -> (SlotSource, usize, usize, u32) {
    while let Some(page_idx) = self.avail.lowest() {
      if let Some(page) = self.page_li.get(page_idx).and_then(Option::as_deref) {
        let free = page.free_mask();
        if free != 0 {
          let local_idx = free.trailing_zeros() as usize;
          return (
            SlotSource::Avail,
            page_idx,
            local_idx,
            page.gen_li[local_idx],
          );
        }
      }
      self.avail.clear(page_idx);
    }
    if let Some(page_idx) = self.hole.lowest() {
      return (SlotSource::Hole, page_idx, 0, self.gen_floor);
    }
    let page_idx = self.page_li.len();
    // A key packs the whole index into `u32`, so the last page may not start
    // past the representable slot range. The bound is far beyond any real
    // connection count; rejecting it keeps every key exact.
    assert!(
      page_idx <= u32::MAX as usize / PAGE_SLOT_CNT,
      "page index overflows the slot key"
    );
    (SlotSource::NewPage, page_idx, 0, self.gen_floor)
  }

  /// Inserts a value constructed from its pre-assigned [`SlabKey`].
  ///
  /// If `f` returns `Err`, no page is opened, no occupancy bit changes, and the
  /// slot generation is left intact.
  pub fn try_insert_with<E>(
    &mut self,
    f: impl FnOnce(SlabKey) -> Result<T, E>,
  ) -> Result<SlabKey, E> {
    let (source, page_idx, local_idx, r#gen) = self.peek_slot();
    // `peek_slot` bounds `page_idx`, so the flat index fits in `u32`.
    let key = SlabKey::new((page_idx * PAGE_SLOT_CNT + local_idx) as u32, r#gen);
    let val = f(key)?;
    let page = match source {
      SlotSource::Avail => match self.page_li[page_idx].as_deref_mut() {
        Some(page) => page,
        None => {
          self.page_cnt += 1;
          self.page_li[page_idx].insert(Box::new(Page::new(self.gen_floor)))
        }
      },
      SlotSource::Hole => {
        self.hole.clear(page_idx);
        self.page_cnt += 1;
        self.page_li[page_idx].insert(Box::new(Page::new(self.gen_floor)))
      }
      SlotSource::NewPage => {
        self.page_li.push(None);
        self.page_cnt += 1;
        self.page_li[page_idx].insert(Box::new(Page::new(self.gen_floor)))
      }
    };
    page.val_li[local_idx].write(val);
    page.occ |= 1u64 << local_idx;
    let has_free = page.free_mask() != 0;
    self.live_cnt += 1;
    self.watermark.note(self.live_cnt);
    if has_free {
      self.avail.set(page_idx);
    } else {
      self.avail.clear(page_idx);
    }
    Ok(key)
  }

  /// Binds `val` to a free slot and returns its generation-guarded key.
  #[inline]
  pub fn insert(&mut self, val: T) -> SlabKey {
    self
      .try_insert_with::<Infallible>(|_| Ok(val))
      .unwrap_or_else(|e| match e {})
  }

  /// Resolves a key to the value its slot holds, if the generation matches.
  #[inline]
  pub fn get(&self, key: SlabKey) -> Option<&T> {
    let (page_idx, local_idx) = split_index(key.idx as usize);
    let page = self.page_li.get(page_idx)?.as_ref()?;
    if page.occ & (1u64 << local_idx) == 0 || page.gen_li[local_idx] != key.r#gen {
      return None;
    }
    // SAFETY: `page.occ` has bit `local_idx` set, so `val_li[local_idx]` is initialized.
    Some(unsafe { page.val_li[local_idx].assume_init_ref() })
  }

  /// Resolves a key to the mutable value its slot holds.
  #[inline]
  pub fn get_mut(&mut self, key: SlabKey) -> Option<&mut T> {
    let (page_idx, local_idx) = split_index(key.idx as usize);
    let page = self.page_li.get_mut(page_idx)?.as_mut()?;
    if page.occ & (1u64 << local_idx) == 0 || page.gen_li[local_idx] != key.r#gen {
      return None;
    }
    // SAFETY: `page.occ` has bit `local_idx` set and `&mut self` grants unique access.
    Some(unsafe { page.val_li[local_idx].assume_init_mut() })
  }

  /// Releases the slot named by `key` and returns its value.
  ///
  /// A stale or foreign key yields `None` and changes nothing. A successful
  /// release advances the slot generation, wrapping to one at `u32::MAX`, so the
  /// slot stays reusable and an older key can only alias it after the
  /// generation completes a full cycle of `u32::MAX` reuses.
  pub fn remove(&mut self, key: SlabKey) -> Option<T> {
    let (page_idx, local_idx) = split_index(key.idx as usize);
    let page = self.page_li.get_mut(page_idx)?.as_mut()?;
    if page.occ & (1u64 << local_idx) == 0 || page.gen_li[local_idx] != key.r#gen {
      return None;
    }
    let was_full = page.free_mask() == 0;
    // Clear occupancy first so a caller panic never causes `Page::drop` to double-drop.
    page.occ &= !(1u64 << local_idx);
    // SAFETY: bit `local_idx` was set and just cleared, leaving exclusive ownership here.
    let val = unsafe { page.val_li[local_idx].assume_init_read() };
    page.gen_li[local_idx] = key::next_gen(page.gen_li[local_idx], key::PAGED_GEN_MAX);
    self.live_cnt -= 1;
    if was_full {
      // The page was absent from the free set while full; it rejoins it now.
      self.avail.set(page_idx);
    }
    Some(val)
  }

  /// Releases empty pages above the recent live water mark, invoking
  /// `on_free_page(page_idx)` for each freed page.
  ///
  /// `now_ns` is a monotonic nanosecond clock. The live count is smoothed with
  /// an integer EWMA, and pages beyond the smoothed need plus a quarter of it
  /// are returned to the allocator, so a burst keeps its pages open instead of
  /// reopening them on the next park.
  pub fn reclaim_idle_with(&mut self, now_ns: u64, mut on_free_page: impl FnMut(usize)) -> usize {
    let target_slot = self.watermark.observe(self.live_cnt, now_ns);
    let keep_page = target_slot.div_ceil(PAGE_SLOT_CNT);
    let mut freed = 0usize;
    for page_idx in (0..self.page_li.len()).rev() {
      if self.page_cnt <= keep_page {
        break;
      }
      let Some(page) = self.page_li[page_idx].as_ref() else {
        continue;
      };
      if page.occ != 0 {
        continue;
      }
      // A free slot's generation is the next one it would hand out. Folding
      // each slot into the floor by ring distance keeps the floor moving
      // forward past the newest generation the released page handed out, even
      // when the newest slot wrapped across the cap while the floor stayed
      // behind.
      self.gen_floor = key::fold_floor(
        self.gen_floor,
        page.gen_li.iter().copied(),
        key::PAGED_GEN_MAX,
      );
      self.page_li[page_idx] = None;
      self.avail.clear(page_idx);
      self.hole.set(page_idx);
      on_free_page(page_idx);
      freed += 1;
      self.page_cnt -= 1;
    }
    if freed == 0 {
      return 0;
    }
    while let Some(None) = self.page_li.last() {
      let page_idx = self.page_li.len() - 1;
      self.hole.clear(page_idx);
      self.avail.clear(page_idx);
      self.page_li.pop();
    }
    trim_vec(&mut self.page_li);
    freed
  }

  /// Releases empty pages above the recent live water mark and trims trailing
  /// empty entries.
  #[inline]
  pub fn reclaim_idle(&mut self, now_ns: u64) -> usize {
    self.reclaim_idle_with(now_ns, |_| {})
  }

  /// Whether at least one empty page exceeds the steady-state headroom budget.
  #[inline]
  pub fn has_reclaimable(&self) -> bool {
    let keep_page = self
      .watermark
      .steady_target(self.live_cnt)
      .div_ceil(PAGE_SLOT_CNT);
    self.page_cnt > keep_page
      && self
        .page_li
        .iter()
        .any(|slot| slot.as_deref().is_some_and(|page| page.occ == 0))
  }

  /// Number of values currently bound to a slot.
  #[inline]
  pub fn len(&self) -> usize {
    self.live_cnt
  }

  /// Whether every slot is free.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.live_cnt == 0
  }

  /// Number of slots the current page directory addresses.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.page_li.len() * PAGE_SLOT_CNT
  }

  /// Number of pages currently held by the table.
  #[inline]
  pub fn page_cnt(&self) -> usize {
    self.page_cnt
  }

  /// Iterates the live values together with the keys that name them.
  pub fn iter(&self) -> impl Iterator<Item = (SlabKey, &T)> {
    self
      .page_li
      .iter()
      .enumerate()
      .filter_map(move |(page_idx, slot)| {
        let page = slot.as_deref()?;
        (page.occ != 0).then_some((page_idx, page))
      })
      .flat_map(|(page_idx, page)| {
        let base = page_idx * PAGE_SLOT_CNT;
        BitIter::new(page.occ).map(move |local_idx| {
          // SAFETY: `local_idx` was yielded by `BitIter(page.occ)`, so `val_li[local_idx]` is initialized.
          let val = unsafe { page.val_li[local_idx].assume_init_ref() };
          (
            SlabKey::new((base + local_idx) as u32, page.gen_li[local_idx]),
            val,
          )
        })
      })
  }

  /// Mutable sibling of [`PagedGenSlab::iter`].
  pub fn iter_mut(&mut self) -> impl Iterator<Item = (SlabKey, &mut T)> {
    self
      .page_li
      .iter_mut()
      .enumerate()
      .filter_map(|(page_idx, slot)| {
        let page = slot.as_deref_mut()?;
        (page.occ != 0).then_some((page_idx, page))
      })
      .flat_map(|(page_idx, page)| {
        let occ = page.occ;
        let base = page_idx * PAGE_SLOT_CNT;
        page
          .val_li
          .iter_mut()
          .zip(page.gen_li.iter())
          .enumerate()
          .filter_map(move |(local_idx, (slot, &r#gen))| {
            if occ & (1u64 << local_idx) == 0 {
              return None;
            }
            // SAFETY: bit `local_idx` is set in `occ`, and each slot is yielded at most once.
            let val = unsafe { slot.assume_init_mut() };
            Some((SlabKey::new((base + local_idx) as u32, r#gen), val))
          })
      })
  }
}

impl<T> Default for PagedGenSlab<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Shrinks an oversized directory or free list after idle pages are released.
#[inline]
fn trim_vec<U>(vec: &mut Vec<U>) {
  if (vec.is_empty() && vec.capacity() > 0)
    || (vec.capacity() > PAGE_SLOT_CNT && vec.len().saturating_mul(4) <= vec.capacity())
  {
    vec.shrink_to_fit();
  }
}

/// Splits a flat slot index into its page and page-local indices.
///
/// A key always carries an index produced by `insert`, so the local part stays
/// below [`PAGE_SLOT_CNT`].
#[inline]
const fn split_index(index: usize) -> (usize, usize) {
  (index / PAGE_SLOT_CNT, index % PAGE_SLOT_CNT)
}
