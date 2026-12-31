//! Driver fixed-buffer registration and its zero-copy send lookup.
//!
//! The registered table pins the buffers once so a repeated fixed transfer or a
//! zero-copy send pays no per-page pinning; the range table answers whether a
//! payload lies wholly inside one registered slot.

use super::*;

/// Largest fixed-buffer table the kernel accepts, `IORING_MAX_FIXEDBUFS`.
const FIXED_BUF_MAX: usize = 1 << 15;

/// Message returned when no buffer was offered for registration.
const TXT_FIXED_BUF_EMPTY: &str = "the fixed buffer list is empty";

/// Message returned when a buffer entry could not be registered.
const TXT_FIXED_BUF_ENTRY: &str = "a fixed buffer needs a non-null address and a non-zero length";

/// Message returned when the list exceeds the kernel fixed-buffer table size.
const TXT_FIXED_BUF_CNT: &str = "the fixed buffer list exceeds the kernel table size";

/// Message returned when fixed buffers are already registered.
const TXT_FIXED_BUF_DUP: &str = "fixed buffers are already registered";
impl UringDriver {
  /// Registers `buf_li` as the fixed-buffer table of this loop.
  ///
  /// Slot `idx` of the registered table backs `buf_index = idx` of the file
  /// fixed-buffer calls and of a zero-copy send whose payload lies inside the
  /// slot, so a repeated transfer pays no per-page pinning.
  ///
  /// # Safety
  ///
  /// Every buffer in `buf_li` must stay valid, and neither be freed nor
  /// reallocated, until [`Self::unregister_buf_li`] returns or the driver is
  /// dropped. The kernel also writes through the readable buffers while a
  /// fixed read is in flight.
  pub unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    if buf_li.is_empty() {
      return Err(fixed_buf_invalid(TXT_FIXED_BUF_EMPTY));
    }
    if buf_li.len() > FIXED_BUF_MAX {
      return Err(fixed_buf_invalid(TXT_FIXED_BUF_CNT));
    }
    if buf_li
      .iter()
      .any(|entry| entry.ptr.is_null() || entry.len == 0)
    {
      return Err(fixed_buf_invalid(TXT_FIXED_BUF_ENTRY));
    }
    let mut inner = self.inner.borrow_mut();
    if inner.fixed_buf_registered {
      return Err(fixed_buf_invalid(TXT_FIXED_BUF_DUP));
    }
    // SAFETY: the caller keeps every address in `buf_li` valid for the whole
    // registration, and `IoSliceRaw` has the kernel `iovec` layout pinned by
    // the size and alignment assertions.
    inner
      .ring
      .register_buf_li(buf_li.as_ptr().cast::<libc::iovec>(), buf_li.len() as u32)?;
    inner.fixed_buf_registered = true;
    inner.fixed_buf_range_li = buf_li
      .iter()
      .enumerate()
      .map(|(idx, entry)| {
        let start = entry.ptr.addr() as u64;
        // The list length is bounded by `FIXED_BUF_MAX`, so the index fits `u16`.
        (start, start.saturating_add(entry.len as u64), 0, idx as u16)
      })
      .collect();
    // Sorted by low address so a lookup is a binary search on the cold
    // registration path.
    inner
      .fixed_buf_range_li
      .sort_unstable_by_key(|&(lo, ..)| lo);
    // One pass fills the running high-address bound and records whether two
    // slots overlap, which decides whether a lookup has to scan back.
    let mut max_hi = 0u64;
    let mut overlap = false;
    for (lo, hi, prefix, _) in &mut inner.fixed_buf_range_li {
      overlap |= *lo < max_hi;
      max_hi = max_hi.max(*hi);
      *prefix = max_hi;
    }
    inner.fixed_buf_overlap = overlap;
    drop(inner);
    self.fixed_buf_active.set(true);
    Ok(())
  }

  /// Drops the fixed-buffer registration of this loop.
  ///
  /// The buffers are only unpinned, so no transfer may still reference them.
  /// Calling this on a loop without a registration is a no-op.
  pub fn unregister_buf_li(&self) -> IoResult<()> {
    let mut inner = self.inner.borrow_mut();
    if !inner.fixed_buf_registered {
      return Ok(());
    }
    inner.ring.unregister_buf_li()?;
    inner.fixed_buf_registered = false;
    inner.fixed_buf_range_li.clear();
    inner.fixed_buf_overlap = false;
    drop(inner);
    self.fixed_buf_active.set(false);
    Ok(())
  }

  /// Registered slot whose range contains `[ptr, ptr + len)`.
  ///
  /// A fixed transfer uses the fixed form only when the whole payload lies in
  /// one registered slot; a payload spanning slots keeps the plain form.
  #[cfg(any(feature = "fs", feature = "tcp"))]
  #[inline]
  pub(crate) fn fixed_buf_index(&self, ptr: *const u8, len: usize) -> Option<u16> {
    if len == 0 || !self.fixed_buf_active.get() {
      return None;
    }
    let inner = self.inner.borrow();
    let start = ptr.addr() as u64;
    let end = start.saturating_add(len as u64);
    range_slot(
      &inner.fixed_buf_range_li,
      start,
      end,
      inner.fixed_buf_overlap,
    )
  }

  /// Registered slot whose range contains `[ptr, ptr + len)`.
  ///
  /// A zero-copy send uses the fixed form only when the whole payload lies in
  /// one registered slot; a payload spanning slots keeps the plain form.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn send_buf_index(&self, ptr: *const u8, len: usize) -> Option<u16> {
    self.fixed_buf_index(ptr, len)
  }
}

/// Slot whose sorted range table covers `[start, end)`.
///
/// Entries are sorted by low address, so the slot holding `start` is the last
/// one with `lo <= start`. A non-overlapping table matches on the first probe;
/// an overlapping one scans back until the running high-address bound proves no
/// earlier slot can cover `[start, end)`.
#[cfg(any(feature = "fs", feature = "tcp"))]
#[inline]
fn range_slot(table: &[FixedBufRange], start: u64, end: u64, overlap: bool) -> Option<u16> {
  let &(_, _, max_hi, _) = table.last()?;
  // A payload ending above every registered slot cannot be fixed-form, which
  // is the common case once a process registers its own pool.
  if end > max_hi {
    return None;
  }
  let cut = table.partition_point(|&(lo, ..)| lo <= start);
  if cut == 0 {
    return None;
  }
  if !overlap {
    let &(_, hi, _, idx) = &table[cut - 1];
    return (end <= hi).then_some(idx);
  }
  for &(_, hi, prefix, idx) in table[..cut].iter().rev() {
    if end <= hi {
      return Some(idx);
    }
    // Every earlier slot ends at or below `prefix`, so none can cover `end`.
    if prefix < end {
      return None;
    }
  }
  None
}

/// Builds an invalid-input error of the fixed-buffer API.
#[cold]
fn fixed_buf_invalid(text: &'static str) -> IoError {
  IoError::invalid_input(text)
}
