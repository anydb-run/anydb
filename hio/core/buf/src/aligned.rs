//! Heap buffer whose data address is aligned for direct I/O.

use alloc::alloc::{Layout, alloc, alloc_zeroed, dealloc, handle_alloc_error};
use core::{
  mem::{ManuallyDrop, MaybeUninit},
  ops::{Deref, DerefMut},
  ptr::{self, NonNull, copy_nonoverlapping},
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::{IoBuf, IoBufMut, SetLen, assert_size};

use crate::{BufError, io_align};

/// Minimum direct-I/O alignment guaranteed by [`AlignedBuf::with_cap`].
pub const ALIGN_4K: usize = 4096;

/// Unified 16 KiB alignment supporting Linux 4K, Apple Silicon 16K, and raw block I/O.
pub const ALIGN_16K: usize = 16 * 1024;

/// Default block-device buffer alignment (`max(io_align(), ALIGN_16K)`).
#[inline]
pub fn block_io_align() -> usize {
  io_align().max(ALIGN_16K)
}

/// Dangling but `align`-aligned address used when no allocation is owned.
#[inline]
pub(crate) fn empty_ptr(align: usize) -> NonNull<u8> {
  // SAFETY: callers validate that `align` is a non-zero power of two, so the
  // pointer is never null.
  unsafe { NonNull::new_unchecked(ptr::without_provenance_mut(align)) }
}

/// Layout of an allocation of `cap` bytes aligned to `align`.
#[inline]
pub(crate) fn layout(cap: usize, align: usize) -> Layout {
  // SAFETY: only a capacity and alignment that `from_size_align` accepted at
  // allocation time reach this helper.
  unsafe { Layout::from_size_align_unchecked(cap, align) }
}

/// Validates a custom alignment against [`io_align`].
#[inline]
pub(crate) fn validate_align(align: usize) -> Result<(), BufError> {
  let min_align = io_align();
  if !align.is_power_of_two() || align < min_align {
    return Err(BufError::InvalidAlign { align, min_align });
  }
  Ok(())
}

/// Buffer whose first byte is aligned to at least [`io_align`].
///
/// The value owns its allocation uniquely, so it may move to another thread but
/// never shares its writable bytes.
#[derive(Debug)]
pub struct AlignedBuf {
  /// Base of the allocation, or a dangling aligned address when `cap == 0`.
  ptr: NonNull<u8>,
  /// Allocated bytes.
  cap: usize,
  /// Visible initialized prefix.
  len: usize,
  /// Byte alignment of the allocation (power of two >= `io_align()`).
  align: usize,
}

// A pointer plus three word-sized fields: 32 bytes on a 64-bit target and 16 on
// a 32-bit one.
#[cfg(target_pointer_width = "64")]
assert_size!(AlignedBuf, 32);
#[cfg(not(target_pointer_width = "64"))]
assert_size!(AlignedBuf <= 16);

// SAFETY: the allocation is exclusively owned, so moving it to another thread
// transfers no shared alias.
unsafe impl Send for AlignedBuf {}

// SAFETY: a shared borrow only exposes an immutable view of bytes this value
// owns exclusively.
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
  /// Allocates `cap` bytes aligned to [`io_align`] and leaves the visible length at zero.
  ///
  /// # Errors
  /// Returns [`BufError::CapOverflow`] when the layout cannot be represented.
  #[inline]
  pub fn try_with_cap(cap: usize) -> Result<Self, BufError> {
    Self::alloc_cap(cap, io_align(), false)
  }

  /// Allocates `cap` bytes aligned to `align` and leaves the visible length at zero.
  ///
  /// # Errors
  /// Returns [`BufError::InvalidAlign`] when `align` is not a power of two `>= io_align()`,
  /// or [`BufError::CapOverflow`] when the layout cannot be represented.
  #[inline]
  pub fn try_with_cap_align(cap: usize, align: usize) -> Result<Self, BufError> {
    validate_align(align)?;
    Self::alloc_cap(cap, align, false)
  }

  /// Allocates `cap` bytes aligned to [`io_align`] and leaves the visible length at zero.
  ///
  /// # Panics
  /// Panics when the layout cannot be represented in the address space.
  #[inline]
  pub fn with_cap(cap: usize) -> Self {
    Self::try_with_cap(cap).expect("aligned capacity overflows the address space")
  }

  /// Allocates `cap` bytes aligned to `align` and leaves the visible length at zero.
  ///
  /// # Panics
  /// Panics when `align` is invalid or the layout overflows the address space.
  #[inline]
  pub fn with_cap_align(cap: usize, align: usize) -> Self {
    Self::try_with_cap_align(cap, align).expect("invalid alignment or capacity overflow")
  }

  /// Allocates `cap` zeroed bytes aligned to [`io_align`] and exposes all of them.
  ///
  /// # Panics
  /// Panics when the layout cannot be represented in the address space.
  #[inline]
  pub fn with_zeroed(cap: usize) -> Self {
    Self::with_zeroed_align(cap, io_align())
  }

  /// Allocates `cap` zeroed bytes aligned to `align` and exposes all of them.
  ///
  /// # Errors
  /// Returns [`BufError::InvalidAlign`] or [`BufError::CapOverflow`] on invalid inputs.
  #[inline]
  pub fn try_with_zeroed_align(cap: usize, align: usize) -> Result<Self, BufError> {
    validate_align(align)?;
    let mut buf = Self::alloc_cap(cap, align, true)?;
    buf.len = cap;
    Ok(buf)
  }

  /// Allocates `cap` zeroed bytes aligned to `align` and exposes all of them.
  ///
  /// # Panics
  /// Panics when `align` is invalid or the layout overflows the address space.
  #[inline]
  pub fn with_zeroed_align(cap: usize, align: usize) -> Self {
    Self::try_with_zeroed_align(cap, align).expect("invalid alignment or capacity overflow")
  }

  /// Copies `src` into a fresh [`io_align`]-aligned allocation and exposes it.
  ///
  /// # Panics
  /// Panics when `src.len()` cannot be represented in the address space.
  #[inline]
  pub fn from_slice(src: &[u8]) -> Self {
    Self::from_slice_align(src, io_align())
  }

  /// Copies `src` into a fresh `align`-aligned allocation and exposes it.
  ///
  /// # Panics
  /// Panics when `align` is invalid or `src.len()` overflows the address space.
  #[inline]
  pub fn from_slice_align(src: &[u8], align: usize) -> Self {
    let mut buf = Self::with_cap_align(src.len(), align);
    if !src.is_empty() {
      // SAFETY: the buffer owns `src.len()` writable bytes starting at its base.
      unsafe { copy_nonoverlapping(src.as_ptr(), buf.ptr.as_ptr(), src.len()) };
    }
    buf.len = src.len();
    buf
  }

  /// Shared allocation path; `zeroed` selects zero-initialized memory.
  fn alloc_cap(cap: usize, align: usize, zeroed: bool) -> Result<Self, BufError> {
    if cap == 0 {
      return Ok(Self {
        ptr: empty_ptr(align),
        cap: 0,
        len: 0,
        align,
      });
    }
    let layout = Layout::from_size_align(cap, align).map_err(|_| BufError::CapOverflow { cap })?;
    // SAFETY: `layout` has a non-zero size because `cap > 0`.
    let head = unsafe {
      if zeroed {
        alloc_zeroed(layout)
      } else {
        alloc(layout)
      }
    };
    let ptr = NonNull::new(head).unwrap_or_else(|| handle_alloc_error(layout));
    Ok(Self {
      ptr,
      cap,
      len: 0,
      align,
    })
  }

  /// Byte alignment guaranteed for this buffer's base address.
  #[inline]
  pub fn align(&self) -> usize {
    self.align
  }

  /// Allocated capacity in bytes.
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

  /// Address of the first byte.
  #[inline]
  pub fn as_ptr(&self) -> *const u8 {
    self.ptr.as_ptr()
  }

  /// Writable address of the first byte.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut u8 {
    self.ptr.as_ptr()
  }

  /// Visible initialized prefix.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    // SAFETY: the empty address is non-null and aligned, so a zero-length slice
    // is valid; otherwise the first `len` bytes are initialized and owned here.
    unsafe { from_raw_parts(self.ptr.as_ptr(), self.len) }
  }

  /// Mutable view of the visible initialized prefix.
  #[inline]
  pub fn as_mut_slice(&mut self) -> &mut [u8] {
    // SAFETY: the empty address is non-null and aligned, so a zero-length slice
    // is valid; otherwise the first `len` bytes are initialized and owned here.
    unsafe { from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
  }

  /// Hides every byte.
  #[inline]
  pub fn clear(&mut self) {
    self.len = 0;
  }

  /// Hides bytes past `len`.
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.len = self.len.min(len);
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

impl_slice_deref!(mut AlignedBuf);

impl Drop for AlignedBuf {
  fn drop(&mut self) {
    if self.cap != 0 {
      // SAFETY: the allocation was created with exactly this layout and is
      // still owned by this value.
      unsafe { dealloc(self.ptr.as_ptr(), layout(self.cap, self.align)) };
    }
  }
}

// SAFETY: `into_raw` moves the whole owner into the token and the data address
// stays stable for the life of the allocation.
unsafe impl IoBuf for AlignedBuf {
  type Raw = (NonNull<u8>, usize, usize, usize);

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let me = ManuallyDrop::new(self);
    let head = me.ptr.as_ptr();
    ((me.ptr, me.cap, me.len, me.align), head, me.len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (ptr, cap, len, align) = raw;
    Self {
      ptr,
      cap,
      len,
      align,
    }
  }
}

// SAFETY: any length up to the capacity is representable, and the caller
// guarantees that the bytes below it are initialized.
unsafe impl SetLen for AlignedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: forwarded from this method's contract.
    unsafe { AlignedBuf::set_len(self, len) };
  }
}

// SAFETY: `as_uninit` exposes the whole allocation from the owner's own
// pointer, and `into_raw_mut` moves the whole owner into the token.
unsafe impl IoBufMut for AlignedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: the owner's pointer is read directly, so the slice keeps the
    // whole `0..cap` provenance; the empty case still uses the non-null,
    // aligned dangling address with a zero length.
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
    ((me.ptr, me.cap, me.len, me.align), head, me.cap)
  }
}
