//! Growable heap buffer whose data address is aligned for direct I/O.

use alloc::alloc::{Layout, alloc, dealloc, handle_alloc_error, realloc};
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::{ManuallyDrop, MaybeUninit},
  ops::{Deref, DerefMut},
  ptr::{self, NonNull, copy_nonoverlapping},
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::{IoBuf, IoBufMut, SetLen, assert_size};

use crate::{
  BufError,
  aligned::{empty_ptr, layout, validate_align},
  io_align,
};

/// Smallest capacity a growth allocates, so a short append does not allocate twice.
const GROW_MIN: usize = 64;

/// Growable buffer whose first byte stays aligned to at least [`io_align`].
///
/// [`crate::AlignedBuf`] has a fixed capacity; this type reserves on demand.
/// [`Self::reserve`] slides the visible prefix back to the aligned base first,
/// so bytes consumed by [`Self::advance`] become free space again, and only
/// then extends the block through `realloc`, which keeps the alignment. Appends
/// therefore grow in place instead of moving to a fresh allocation.
pub struct AlignedBufMut {
  /// Base of the allocation, or a dangling aligned address when `cap == 0`.
  base: NonNull<u8>,
  /// First visible byte; starts at `base` and moves forward on [`Self::advance`].
  ptr: NonNull<u8>,
  /// Writable bytes at `ptr`.
  cap: usize,
  /// Visible initialized prefix length.
  len: usize,
  /// Byte alignment of the allocation (power of two >= `io_align()`).
  align: usize,
}

// A pointer plus four word-sized fields: 40 bytes on a 64-bit target.
#[cfg(target_pointer_width = "64")]
assert_size!(AlignedBufMut, 40);
#[cfg(not(target_pointer_width = "64"))]
assert_size!(AlignedBufMut <= 24);

// SAFETY: the allocation is exclusively owned, so moving it to another thread
// transfers no shared alias.
unsafe impl Send for AlignedBufMut {}

// SAFETY: a shared borrow only exposes an immutable view of bytes this value
// owns exclusively.
unsafe impl Sync for AlignedBufMut {}

/// Reports a capacity that no aligned block can represent by aborting.
///
/// Kept out of line so the constructors and the grow path carry only their
/// range checks.
#[cold]
#[inline(never)]
fn capacity_overflow() -> ! {
  handle_alloc_error(Layout::new::<u8>())
}

impl AlignedBufMut {
  /// Creates an empty buffer that allocates nothing.
  #[inline]
  pub fn new() -> Self {
    let align = io_align();
    let base = empty_ptr(align);
    Self {
      base,
      ptr: base,
      cap: 0,
      len: 0,
      align,
    }
  }

  /// Allocates `cap` bytes aligned to [`io_align`] and leaves the visible length at zero.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when the layout cannot be represented.
  #[inline]
  pub fn try_with_cap(cap: usize) -> Result<Self, BufError> {
    Self::try_with_cap_align(cap, io_align())
  }

  /// Allocates `cap` bytes aligned to `align` and leaves the visible length at zero.
  ///
  /// # Errors
  /// Returns [`BufError::InvalidAlign`] when `align` is not a power of two `>= io_align()`,
  /// or [`BufError::CapOverflow`] when the layout cannot be represented.
  #[inline]
  pub fn try_with_cap_align(cap: usize, align: usize) -> Result<Self, BufError> {
    validate_align(align)?;
    if cap == 0 {
      let base = empty_ptr(align);
      return Ok(Self {
        base,
        ptr: base,
        cap: 0,
        len: 0,
        align,
      });
    }
    let alloc_layout =
      Layout::from_size_align(cap, align).map_err(|_| BufError::CapOverflow { cap })?;
    // SAFETY: `alloc_layout` has a non-zero size because `cap > 0`.
    let head = unsafe { alloc(alloc_layout) };
    let Some(base) = NonNull::new(head) else {
      handle_alloc_error(alloc_layout);
    };
    Ok(Self {
      base,
      ptr: base,
      cap,
      len: 0,
      align,
    })
  }

  /// Allocates `cap` bytes aligned to [`io_align`] and leaves the visible length at zero.
  ///
  /// # Aborts
  /// Aborts the process when the layout cannot be represented in the address space.
  #[inline]
  pub fn with_cap(cap: usize) -> Self {
    match Self::try_with_cap(cap) {
      Ok(buf) => buf,
      Err(_) => capacity_overflow(),
    }
  }

  /// Allocates `cap` bytes aligned to `align` and leaves the visible length at zero.
  ///
  /// # Aborts
  /// Aborts the process when `align` is invalid or the layout overflows the
  /// address space.
  #[inline]
  pub fn with_cap_align(cap: usize, align: usize) -> Self {
    match Self::try_with_cap_align(cap, align) {
      Ok(buf) => buf,
      Err(_) => capacity_overflow(),
    }
  }

  /// Byte alignment guaranteed for this buffer's base address.
  #[inline]
  pub fn align(&self) -> usize {
    self.align
  }

  /// Writable byte count from the first visible byte.
  #[inline]
  pub fn cap(&self) -> usize {
    self.cap
  }

  /// Visible initialized prefix length.
  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  /// Whether the visible prefix is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Writable bytes past the visible prefix.
  #[inline]
  pub fn remaining_mut(&self) -> usize {
    self.cap - self.len
  }

  /// Address of the first visible byte.
  #[inline]
  pub fn as_ptr(&self) -> *const u8 {
    self.ptr.as_ptr()
  }

  /// Writable address of the first visible byte.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut u8 {
    self.ptr.as_ptr()
  }

  /// Visible initialized prefix.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    // SAFETY: the first `len` bytes at `ptr` are initialized and owned here; the
    // empty case keeps a non-null aligned address with a zero length.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  /// Mutable view of the visible initialized prefix.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    // SAFETY: the first `len` bytes at `ptr` are initialized and owned here.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
  }

  /// Hides every byte and reclaims the consumed front of the block.
  #[inline]
  pub fn clear(&mut self) {
    self.len = 0;
    self.slide_front();
  }

  /// Hides bytes past `len`.
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.len = self.len.min(len);
  }

  /// Bytes consumed from the aligned base by [`Self::advance`].
  #[inline]
  fn front_off(&self) -> usize {
    if self.ptr == self.base {
      return 0;
    }
    // SAFETY: `ptr` was advanced inside this allocation from `base`, so the
    // distance is defined and non-negative.
    unsafe { self.ptr.as_ptr().offset_from(self.base.as_ptr()) as usize }
  }

  /// Allocated bytes, including the consumed front.
  #[inline]
  fn alloc_size(&self) -> usize {
    self.front_off() + self.cap
  }

  /// Moves the visible prefix back to the aligned base and returns the bytes
  /// reclaimed in front of it.
  #[inline]
  fn slide_front(&mut self) -> usize {
    let front = self.front_off();
    if front == 0 {
      return 0;
    }
    if self.len > 0 {
      // SAFETY: both ranges lie in this allocation, and `copy` accepts the
      // overlap between the prefix and the front it moves into.
      unsafe { ptr::copy(self.ptr.as_ptr(), self.base.as_ptr(), self.len) };
    }
    self.ptr = self.base;
    self.cap += front;
    front
  }

  /// Ensures room for `additional` more bytes past the visible prefix.
  ///
  /// The consumed front slides back to the aligned base first, so bytes
  /// released by [`Self::advance`] count as free space again, and the block then
  /// grows in place through `realloc`, which preserves its alignment.
  ///
  /// # Aborts
  /// Aborts the process when the resulting capacity cannot be represented.
  #[inline]
  pub fn reserve(&mut self, additional: usize) {
    if self.cap - self.len >= additional {
      return;
    }
    self.reserve_slow(additional);
  }

  /// Reclaims the front and grows the block for [`Self::reserve`].
  #[cold]
  #[inline(never)]
  fn reserve_slow(&mut self, additional: usize) {
    self.slide_front();
    if self.cap - self.len >= additional {
      return;
    }
    let Some(want) = self.len.checked_add(additional) else {
      capacity_overflow();
    };
    let new_cap = want.max(GROW_MIN).max(self.cap.saturating_mul(2));
    let Ok(new_layout) = Layout::from_size_align(new_cap, self.align) else {
      capacity_overflow();
    };
    let new_base = if self.cap == 0 {
      // SAFETY: `new_layout` has a non-zero size because `new_cap >= GROW_MIN`.
      unsafe { alloc(new_layout) }
    } else {
      // SAFETY: `slide_front` left `cap` as the whole allocation size, the block
      // was created with exactly that layout, and `new_cap` is larger, so
      // `realloc` keeps the alignment and the old block stays valid on failure.
      unsafe { realloc(self.base.as_ptr(), layout(self.cap, self.align), new_cap) }
    };
    let Some(base) = NonNull::new(new_base) else {
      handle_alloc_error(new_layout);
    };
    self.base = base;
    self.ptr = base;
    self.cap = new_cap;
  }

  /// Appends `src`, reclaiming the front and growing the block when needed.
  #[inline]
  pub fn put_slice(&mut self, src: &[u8]) {
    self.reserve(src.len());
    // SAFETY: `reserve` left at least `src.len()` writable bytes past the
    // visible prefix, and a zero length reads and writes no byte.
    unsafe { copy_nonoverlapping(src.as_ptr(), self.ptr.as_ptr().add(self.len), src.len()) };
    self.len += src.len();
  }

  /// Appends one byte, reclaiming the front and growing the block when needed.
  #[inline]
  pub fn put_u8(&mut self, byte: u8) {
    self.reserve(1);
    // SAFETY: `reserve` left at least one writable byte past the visible prefix.
    unsafe { self.ptr.as_ptr().add(self.len).write(byte) };
    self.len += 1;
  }

  /// Consumes the first `n` visible bytes without copying or allocating.
  ///
  /// The visible prefix moves forward inside the same block, so the remaining
  /// bytes keep their addresses. Returns `false` and leaves the value untouched
  /// when `n` exceeds the visible length.
  #[inline]
  pub fn advance(&mut self, n: usize) -> bool {
    if n > self.len {
      return false;
    }
    if n == 0 {
      return true;
    }
    // SAFETY: `n <= len <= cap`, so the advanced pointer stays inside the
    // allocation this value owns.
    self.ptr = unsafe { self.ptr.add(n) };
    self.len -= n;
    self.cap -= n;
    true
  }

  /// Copies the visible prefix back to the aligned base without allocating.
  ///
  /// Returns the number of front bytes reclaimed, which become free space for
  /// the next append. The data address returns to the aligned base, so a buffer
  /// that appends and compacts keeps the direct-I/O alignment of its allocation.
  #[inline]
  pub fn compact(&mut self) -> usize {
    self.slide_front()
  }

  /// Sets the visible initialized length.
  ///
  /// # Safety
  /// Every byte in `len()`..`len` must already be initialized, and
  /// `len <= self.cap()`.
  #[inline]
  pub unsafe fn set_len(&mut self, len: usize) {
    self.len = len;
  }
}

impl Default for AlignedBufMut {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl_slice_deref!(mut AlignedBufMut);

impl Drop for AlignedBufMut {
  fn drop(&mut self) {
    let size = self.alloc_size();
    if size != 0 {
      // SAFETY: the allocation was created with exactly this layout and is still
      // owned by this value.
      unsafe { dealloc(self.base.as_ptr(), layout(size, self.align)) };
    }
  }
}

impl Debug for AlignedBufMut {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("AlignedBufMut")
      .field("len", &self.len)
      .field("cap", &self.cap)
      .field("align", &self.align)
      .finish()
  }
}

// SAFETY: `into_raw` moves the whole owner into the token and the data address
// stays stable for the life of the allocation.
unsafe impl IoBuf for AlignedBufMut {
  type Raw = (NonNull<u8>, NonNull<u8>, usize, usize, usize);

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let me = ManuallyDrop::new(self);
    let head = me.ptr.as_ptr();
    ((me.base, me.ptr, me.cap, me.len, me.align), head, me.len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (base, ptr, cap, len, align) = raw;
    Self {
      base,
      ptr,
      cap,
      len,
      align,
    }
  }
}

// SAFETY: any length up to the capacity is representable, and the caller
// guarantees that the bytes below it are initialized.
unsafe impl SetLen for AlignedBufMut {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from this method's contract.
    unsafe { AlignedBufMut::set_len(self, len) };
  }
}

// SAFETY: `as_uninit` exposes the writable tail from the owner's own pointer,
// and `into_raw_mut` moves the whole owner into the token.
unsafe impl IoBufMut for AlignedBufMut {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: `ptr` starts `cap` writable bytes owned by this value, and the
    // empty case keeps a non-null aligned dangling address with a zero length.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr().cast::<MaybeUninit<u8>>(), self.cap) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.cap
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let me = ManuallyDrop::new(self);
    let head = me.ptr.as_ptr();
    ((me.base, me.ptr, me.cap, me.len, me.align), head, me.cap)
  }
}
