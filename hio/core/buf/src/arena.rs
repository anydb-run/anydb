//! Whole-page anonymous arena for a storage-engine frame pool.
//!
//! [`PageArena`] maps one whole number of base pages straight from the kernel
//! and exposes every mapped byte as a slice. The mapping starts zero-filled with
//! no resident physical page, so a large frame pool costs address space rather
//! than memory until it is touched. The value owns its mapping exclusively,
//! [`PageArena::discard_range`] hands whole pages back to the kernel while
//! keeping the address range reusable, and [`Drop`] unmaps the whole chunk.

use core::{
  alloc::Layout,
  ptr::NonNull,
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::assert_size;

use crate::{ALIGN_4K, BufError, io_align, page_byte, sys};

/// An anonymous base-page-aligned mapping owned by one value.
///
/// Every byte reads as zero until it is written, and the kernel faults in a
/// physical page only when the frame pool touches it. There is no clone, no
/// view and no interior mutability, so a shared borrow never aliases a writer.
#[derive(Debug)]
pub struct PageArena {
  /// Base of the mapping, always non-null and [`ALIGN_4K`] aligned.
  base: NonNull<u8>,
  /// Mapped bytes, always a non-zero multiple of the base page.
  len: usize,
}

assert_size!(PageArena <= 16);

// SAFETY: the mapping is owned exclusively and moves with the value, so a
// transfer to another thread carries no shared alias.
unsafe impl Send for PageArena {}

// SAFETY: a shared borrow exposes only the immutable byte view of a mapping
// this value owns exclusively, and every writer needs a mutable borrow.
unsafe impl Sync for PageArena {}

impl PageArena {
  /// Maps `byte_len` bytes rounded up to a whole [`page_byte`] page.
  ///
  /// The returned arena costs no resident page until it is touched. The only
  /// fallible case is a capacity that cannot be represented; an out-of-memory
  /// condition aborts inside the allocator.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when `byte_len` is zero, because a
  /// mapping needs at least one byte, or when its page-rounded size is not a
  /// representable allocation.
  pub fn try_new(byte_len: usize) -> Result<Self, BufError> {
    let granule = io_align();
    let Some(len) = byte_len.checked_next_multiple_of(granule) else {
      return Err(BufError::CapOverflow { cap: byte_len });
    };
    if len == 0 {
      return Err(BufError::CapOverflow { cap: 0 });
    }
    // The base alignment is the documented direct-I/O floor; `len` is already a
    // whole number of base pages and `io_align` is at least `ALIGN_4K`.
    let Ok(layout) = Layout::from_size_align(len, ALIGN_4K) else {
      return Err(BufError::CapOverflow { cap: byte_len });
    };
    // SAFETY: `len` is non-zero (checked above) and `layout` is valid, so
    // `alloc_chunk` returns a live page-aligned pointer or aborts on OOM.
    let base = unsafe { NonNull::new_unchecked(sys::alloc_chunk(layout)) };
    Ok(Self { base, len })
  }

  /// Maps like [`PageArena::try_new`], panicking instead of returning an error.
  ///
  /// # Panics
  /// Panics when `byte_len` is zero or its page-rounded size is unrepresentable.
  #[inline]
  pub fn new(byte_len: usize) -> Self {
    Self::try_new(byte_len).expect("arena capacity overflows the address space")
  }

  /// Mapped bytes, always a whole number of [`page_byte`] pages.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Whether the mapping covers no byte.
  ///
  /// A live arena always maps at least one page, so this only reports the empty
  /// case that [`PageArena::try_new`] already rejects.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Address of the first mapped byte.
  #[inline]
  pub fn as_ptr(&self) -> *const u8 {
    self.base.as_ptr()
  }

  /// Writable address of the first mapped byte.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut u8 {
    self.base.as_ptr()
  }

  /// All mapped bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    // SAFETY: the mapping owns `len` readable bytes: fresh pages read as zero,
    // and a discarded page stays readable even where its content is unspecified.
    // The borrow keeps the mapping alive and unaliased.
    unsafe { from_raw_parts(self.base.as_ptr(), self.len) }
  }

  /// All mapped bytes, writable.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    // SAFETY: every mapped byte is initialized and owned here, and the mutable
    // borrow is exclusive, so the returned slice aliases nothing else.
    unsafe { from_raw_parts_mut(self.base.as_ptr(), self.len) }
  }

  /// Drops the resident pages of every whole [`page_byte`] page inside
  /// `off..off + len`.
  ///
  /// The kernel reclaims whole base pages, and its base page can be larger than
  /// [`ALIGN_4K`] (16 KiB on Apple silicon, 64 KiB on some arm64 Linux), so the
  /// span is rounded inward to whole base pages: a sub-page edge is left in
  /// place, and a range that covers no whole base page changes nothing. The
  /// dropped bytes read back as zero on Linux, so a frame pool must not call this
  /// while any frame below the range still carries live data.
  ///
  /// Returns `true` when the kernel accepted the hint and `false` when it
  /// rejected it or the range covered no whole base page. Either way the mapping
  /// stays usable; call [`PageArena::reuse_range`] before rewriting discarded
  /// pages on macOS so `ri_phys_footprint` accounting stays balanced.
  ///
  /// # Errors
  /// Returns [`BufError::SliceOutOfBound`] when `off..off + len` leaves the
  /// mapping. Overflow past `usize::MAX` is reported with a saturated end.
  pub fn discard_range(&mut self, off: usize, len: usize) -> Result<bool, BufError> {
    let end = off.saturating_add(len);
    if off > self.len || len > self.len - off {
      return Err(BufError::SliceOutOfBound {
        start: off,
        end,
        limit: self.len,
      });
    }
    let Some((head, tail)) = discard_span(off, len, page_byte()) else {
      return Ok(false);
    };
    // SAFETY: `head` starts a whole kernel page, `head..tail` lies inside the
    // live mapping and the mutable borrow proves no view depends on its content.
    Ok(unsafe { sys::discard_chunk(self.base.as_ptr().add(head), tail - head) })
  }

  /// Marks every [`page_byte`] page touched by `off..off + len` as in-use again
  /// after an earlier [`PageArena::discard_range`].
  ///
  /// The span is rounded outward to whole base pages so every page touched by a
  /// write is restored. Returns `true` when the kernel accepted the hint
  /// (macOS `MADV_FREE_REUSE`) and `false` when the platform needs no explicit
  /// reuse hint or `len` is zero.
  ///
  /// # Errors
  /// Returns [`BufError::SliceOutOfBound`] when `off..off + len` leaves the
  /// mapping. Overflow past `usize::MAX` is reported with a saturated end.
  pub fn reuse_range(&mut self, off: usize, len: usize) -> Result<bool, BufError> {
    let end = off.saturating_add(len);
    if off > self.len || len > self.len - off {
      return Err(BufError::SliceOutOfBound {
        start: off,
        end,
        limit: self.len,
      });
    }
    let Some((head, tail)) = reuse_span(off, len, page_byte(), self.len) else {
      return Ok(false);
    };
    // SAFETY: `head` starts a whole kernel page and `head..tail` lies inside
    // the live mapping owned exclusively by `self`.
    Ok(unsafe { sys::reuse_chunk(self.base.as_ptr().add(head), tail - head) })
  }

  /// Asks the kernel to back the mapping with huge pages where supported.
  ///
  /// This is advisory: Linux honours it only when transparent huge pages are
  /// enabled, and every other platform reports `false`. The mapping and its
  /// contents are unchanged either way.
  pub fn hint_hugepage(&self) -> bool {
    // SAFETY: the mapping is live for this borrow and `len` is its exact mapped
    // size, so the kernel hint can only affect bytes this arena owns.
    unsafe { sys::hint_hugepage(self.base.as_ptr(), self.len) }
  }
}

/// Absolute bounds of the first whole base page inside `off..off + len`.
///
/// Returns `None` when the range covers no whole page.
#[inline]
fn discard_span(off: usize, len: usize, page: usize) -> Option<(usize, usize)> {
  let head = sys::round_up_with(off, page);
  let tail = sys::round_down_with(off.saturating_add(len), page);
  (head < tail).then_some((head, tail))
}

/// Absolute bounds of every whole base page overlapping `off..off + len`.
#[inline]
fn reuse_span(off: usize, len: usize, page: usize, limit: usize) -> Option<(usize, usize)> {
  if len == 0 {
    return None;
  }
  let head = sys::round_down_with(off, page);
  let tail = sys::round_up_with(off.saturating_add(len), page).min(limit);
  (head < tail).then_some((head, tail))
}

impl Drop for PageArena {
  fn drop(&mut self) {
    // SAFETY: the mapping came from exactly one `alloc_chunk(len)` call and this
    // value is its only owner, so no view outlives the unmapping.
    unsafe { sys::free_chunk(self.base.as_ptr(), self.len) };
  }
}
