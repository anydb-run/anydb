//! Raw decomposition helpers and unwind guards of buffers.

use alloc::{boxed::Box, vec::Vec};
use core::{
  mem::{ManuallyDrop, MaybeUninit, forget, take},
  ptr::{self, NonNull},
};

use super::*;

/// Destination entry the scatter/gather helpers fill.
///
/// Read and write vectors differ only in the entry type, so one helper serves
/// both and picks the concrete entry through this private trait.
pub(super) trait SliceSlot {
  /// Builds one entry from a data address and a length.
  fn new(ptr: *mut u8, len: usize) -> Self;
}

impl SliceSlot for IoSliceRaw {
  #[inline]
  fn new(ptr: *mut u8, len: usize) -> Self {
    Self {
      ptr: ptr.cast_const(),
      len,
    }
  }
}

impl SliceSlot for IoSliceMutRaw {
  #[inline]
  fn new(ptr: *mut u8, len: usize) -> Self {
    Self { ptr, len }
  }
}

/// Restores partly decomposed array elements when a decomposition panics.
///
/// Without it, an unwind between two `into_raw` calls would forget the tokens
/// already produced and leak the allocations they own.
struct RawGuard<B: IoBuf> {
  /// Base of the array being filled.
  base: *mut B::Raw,
  /// Number of initialized slots.
  filled: usize,
}

impl<B: IoBuf> Drop for RawGuard<B> {
  fn drop(&mut self) {
    for slot in 0..self.filled {
      // SAFETY: every slot below `filled` was written by one split call and has
      // not been handed back to the caller.
      let raw = unsafe { self.base.add(slot).read() };
      // SAFETY: `raw` came from one `into_raw` or `into_raw_mut` call that is
      // still un-restored.
      drop(unsafe { B::from_raw(raw) });
    }
  }
}

/// Restores partly decomposed vector elements when a decomposition panics.
struct VecRawGuard<B: IoBuf> {
  /// Tokens collected so far.
  raw_li: Vec<B::Raw>,
}

impl<B: IoBuf> Drop for VecRawGuard<B> {
  fn drop(&mut self) {
    for raw in self.raw_li.drain(..) {
      // SAFETY: every token came from one `into_raw` or `into_raw_mut` call
      // that is still un-restored.
      drop(unsafe { B::from_raw(raw) });
    }
  }
}

/// Rewrites a vector or boxed-slice buffer in place and releases it on unwind.
///
/// Slots below `filled` already hold `B::Raw`, slot `filled` was moved out and
/// is uninitialized, and the slots above it still hold `B`. A `Vec` and a
/// `Box<[B]>` allocation share one layout, so a zero-length `Vec<B>` with the
/// original capacity releases the buffer without dropping an element.
struct InPlaceGuard<B: IoBuf> {
  /// Base of the buffer being rewritten.
  base: *mut B,
  /// Number of leading slots that already hold a token.
  filled: usize,
  /// Number of live elements the buffer started with.
  live: usize,
  /// Original capacity in elements.
  cap: usize,
}

impl<B: IoBuf> InPlaceGuard<B> {
  /// Arms the guard for a buffer of `live` elements and `cap` capacity.
  #[inline]
  fn new(base: *mut B, live: usize, cap: usize) -> Self {
    Self {
      base,
      filled: 0,
      live,
      cap,
    }
  }

  /// Records that slot `slot` was moved out and is about to be split.
  #[inline]
  fn begin(&mut self, slot: usize) {
    self.filled = slot;
  }

  /// Records that slot `slot` holds a token again.
  #[inline]
  fn end(&mut self, slot: usize) {
    self.filled = slot + 1;
  }
}

impl<B: IoBuf> Drop for InPlaceGuard<B> {
  fn drop(&mut self) {
    for slot in 0..self.filled {
      // SAFETY: every slot below `filled` holds one token written by a split
      // call, and that token is still un-restored.
      let raw = unsafe { self.base.cast::<B::Raw>().add(slot).read() };
      // SAFETY: `raw` came from one un-restored split call on an element.
      drop(unsafe { B::from_raw(raw) });
    }
    for slot in (self.filled + 1)..self.live {
      // SAFETY: slot `filled` was moved out; every slot above it still holds
      // one live element that the unwind has to destroy.
      unsafe { ptr::drop_in_place(self.base.add(slot)) };
    }
    // SAFETY: the buffer still owns its original capacity and every element was
    // handled above, so a zero-length view drops nothing and releases the
    // allocation with the original layout.
    drop(unsafe { Vec::<B>::from_raw_parts(self.base, 0, self.cap) });
  }
}

/// Distributes `len` over `buf_li` in order, zeroing every later element.
///
/// # Safety
///
/// `len` must not exceed the summed capacity, and the bytes up to every
/// assigned length must be initialized.
#[inline]
pub(super) unsafe fn set_len_li<B: IoBufMut>(buf_li: &mut [B], mut len: usize) {
  for buf in buf_li {
    let part = len.min(buf.buf_cap());
    // SAFETY: `part` is within `buf.buf_cap()`, and the caller owns the
    // initialization invariant forwarded through this function's contract.
    unsafe { buf.set_len(part) };
    len -= part;
  }
}

/// Decomposes one readable element for a scatter/gather table.
///
/// The kernel-facing table stores a writable-shaped address, so the split
/// result is retyped with `cast_mut`.
#[inline]
pub(super) fn collect_raw<B: IoBuf>(buf: B) -> (B::Raw, *mut u8, usize) {
  let (raw, head, len) = buf.into_raw();
  (raw, head.cast_mut(), len)
}

/// Whether an owner token has the same size and alignment as its element.
///
/// The answer is a compile-time constant per monomorphization, so the unused
/// branch of every container helper disappears entirely.
const fn same_layout<B: IoBuf>() -> bool {
  size_of::<B>() == size_of::<B::Raw>() && align_of::<B>() == align_of::<B::Raw>()
}

/// Rewrites `len` element slots of `base` into tokens in place.
///
/// Returns the number of destination entries written. On unwind the guard
/// restores every token already produced and releases the buffer allocation.
#[inline]
pub(super) fn inplace_into_raw<B: IoBuf, S: SliceSlot>(
  base: *mut B,
  len: usize,
  cap: usize,
  dst_li: &mut [S],
  split: impl Fn(B) -> (B::Raw, *mut u8, usize),
) -> usize {
  let mut guard = InPlaceGuard::new(base, len, cap);
  for slot in 0..len {
    // SAFETY: `slot` is below `len` and still holds one live element.
    let buf = unsafe { base.add(slot).read() };
    guard.begin(slot);
    let (raw, head, elen) = split(buf);
    // SAFETY: `B` and `B::Raw` share one layout, so the token fits the slot the
    // element was just read from.
    unsafe { base.cast::<B::Raw>().add(slot).write(raw) };
    guard.end(slot);
    if let Some(dst) = dst_li.get_mut(slot) {
      *dst = S::new(head, elen);
    }
  }
  let wrote = dst_li.len().min(len);
  forget(guard);
  wrote
}

/// Restores `len` token slots of `base` into elements in place.
///
/// # Safety
///
/// `base` must point at `len` un-restored slots produced by
/// [`inplace_into_raw`] on the same element type.
#[inline]
pub(super) unsafe fn inplace_from_raw<B: IoBuf>(base: *mut B, len: usize) {
  for slot in 0..len {
    // SAFETY: `slot` is below `len`, so it holds one token produced by
    // `inplace_into_raw` that was not restored yet.
    let item = unsafe { base.cast::<B::Raw>().add(slot).read() };
    // SAFETY: `item` came from one un-restored split call on an element.
    let buf = unsafe { B::from_raw(item) };
    // SAFETY: `B` and `B::Raw` share one layout, so the restored element fits
    // back into the slot the token was read from.
    unsafe { base.add(slot).write(buf) };
  }
}

/// Decomposes a fixed array into a stack token table.
#[inline]
pub(super) fn arr_into_raw<B: IoBuf, S: SliceSlot, const N: usize>(
  buf_li: [B; N],
  dst_li: &mut [S],
  split: impl Fn(B) -> (B::Raw, *mut u8, usize),
) -> ([B::Raw; N], usize) {
  let mut raw_li = MaybeUninit::<[B::Raw; N]>::uninit();
  let mut guard = RawGuard::<B> {
    base: raw_li.as_mut_ptr().cast::<B::Raw>(),
    filled: 0,
  };
  for (slot, buf) in buf_li.into_iter().enumerate() {
    let (raw, head, len) = split(buf);
    // SAFETY: `slot` is below `N` and this slot has not been written yet.
    unsafe { guard.base.add(slot).write(raw) };
    guard.filled = slot + 1;
    if let Some(dst) = dst_li.get_mut(slot) {
      *dst = S::new(head, len);
    }
  }
  let wrote = dst_li.len().min(N);
  forget(guard);
  // SAFETY: the loop wrote exactly one token into every one of the `N` slots.
  let raw_li = unsafe { raw_li.assume_init() };
  (raw_li, wrote)
}

/// Restores a fixed array from its stack token table.
///
/// # Safety
///
/// `raw` must come from one un-restored [`arr_into_raw`] call on the same type.
#[inline]
pub(super) unsafe fn arr_from_raw<B: IoBuf, const N: usize>(raw: [B::Raw; N]) -> [B; N] {
  raw.map(|item| {
    // SAFETY: every token came from one un-restored split call on an element.
    unsafe { B::from_raw(item) }
  })
}

/// Ownership token of a decomposed `Vec` buffer: data pointer, length, capacity.
pub(super) type VecRaw<T> = (NonNull<T>, usize, usize);

/// Ownership token of a decomposed boxed slice: data pointer and length.
pub(super) type BoxRaw<T> = (NonNull<T>, usize);

/// Decomposes a `Vec`, rewriting its buffer in place when layouts match.
#[inline]
pub(super) fn vec_into_raw<B: IoBuf, S: SliceSlot>(
  buf_li: Vec<B>,
  dst_li: &mut [S],
  split: impl Fn(B) -> (B::Raw, *mut u8, usize),
) -> (VecRaw<B::Raw>, usize) {
  let len = buf_li.len();
  let cap = buf_li.capacity();
  if const { same_layout::<B>() } {
    let mut me = ManuallyDrop::new(buf_li);
    let base = me.as_mut_ptr();
    let wrote = inplace_into_raw(base, len, cap, dst_li, split);
    // SAFETY: `Vec` never stores a null data pointer, not even when empty.
    let head = unsafe { NonNull::new_unchecked(base.cast::<B::Raw>()) };
    ((head, len, cap), wrote)
  } else {
    let mut guard = VecRawGuard::<B> {
      raw_li: Vec::with_capacity(len),
    };
    for (slot, buf) in buf_li.into_iter().enumerate() {
      let (raw, head, elen) = split(buf);
      guard.raw_li.push(raw);
      if let Some(dst) = dst_li.get_mut(slot) {
        *dst = S::new(head, elen);
      }
    }
    let mut raw_li = ManuallyDrop::new(take(&mut guard.raw_li));
    // The guard would only walk the now empty table, so skip its drop.
    forget(guard);
    let wrote = dst_li.len().min(raw_li.len());
    let len = raw_li.len();
    let cap = raw_li.capacity();
    let head = raw_li.as_mut_ptr();
    // SAFETY: `Vec<B::Raw>` never stores a null data pointer.
    let head = unsafe { NonNull::new_unchecked(head) };
    ((head, len, cap), wrote)
  }
}

/// Restores a `Vec` token, rewriting its buffer in place when layouts match.
///
/// # Safety
///
/// `raw` must come from one un-restored [`vec_into_raw`] call on the same type.
#[inline]
pub(super) unsafe fn vec_from_raw<B: IoBuf>(raw: VecRaw<B::Raw>) -> Vec<B> {
  let (head, len, cap) = raw;
  if const { same_layout::<B>() } {
    let base = head.as_ptr().cast::<B>();
    // SAFETY: the token owns `len` slots written by `vec_into_raw` that were not
    // restored yet.
    unsafe { inplace_from_raw(base, len) };
    // SAFETY: the buffer keeps its original capacity and every slot is restored,
    // so it is again a valid `Vec<B>`.
    unsafe { Vec::from_raw_parts(base, len, cap) }
  } else {
    // SAFETY: the triple came from one `vec_into_raw` call and still owns that
    // live token vector.
    let raw_li = unsafe { Vec::from_raw_parts(head.as_ptr(), len, cap) };
    raw_li
      .into_iter()
      .map(|item| {
        // SAFETY: every token came from one un-restored split call.
        unsafe { B::from_raw(item) }
      })
      .collect()
  }
}

/// Decomposes a boxed slice, rewriting its buffer in place when layouts match.
#[inline]
pub(super) fn box_into_raw<B: IoBuf, S: SliceSlot>(
  buf_li: Box<[B]>,
  dst_li: &mut [S],
  split: impl Fn(B) -> (B::Raw, *mut u8, usize),
) -> (BoxRaw<B::Raw>, usize) {
  let len = buf_li.len();
  if const { same_layout::<B>() } {
    let base = Box::into_raw(buf_li).cast::<B>();
    let wrote = inplace_into_raw(base, len, len, dst_li, split);
    // SAFETY: a boxed allocation is non-null; a zero-length box keeps a
    // dangling but well aligned pointer.
    let head = unsafe { NonNull::new_unchecked(base.cast::<B::Raw>()) };
    ((head, len), wrote)
  } else {
    let mut guard = VecRawGuard::<B> {
      raw_li: Vec::with_capacity(len),
    };
    for (slot, buf) in buf_li.into_vec().into_iter().enumerate() {
      let (raw, head, elen) = split(buf);
      guard.raw_li.push(raw);
      if let Some(dst) = dst_li.get_mut(slot) {
        *dst = S::new(head, elen);
      }
    }
    let raw_li = take(&mut guard.raw_li);
    // The guard would only walk the now empty table, so skip its drop.
    forget(guard);
    let wrote = dst_li.len().min(raw_li.len());
    let token_len = raw_li.len();
    let wide = raw_li.into_boxed_slice();
    let head = Box::into_raw(wide).cast::<B::Raw>();
    // SAFETY: a boxed allocation is non-null; a zero-length box keeps a
    // dangling but well aligned pointer.
    let head = unsafe { NonNull::new_unchecked(head) };
    ((head, token_len), wrote)
  }
}

/// Restores a boxed-slice token, rewriting its buffer in place when layouts
/// match.
///
/// # Safety
///
/// `raw` must come from one un-restored [`box_into_raw`] call on the same type.
#[inline]
pub(super) unsafe fn box_from_raw<B: IoBuf>(raw: BoxRaw<B::Raw>) -> Box<[B]> {
  let (head, len) = raw;
  if const { same_layout::<B>() } {
    let base = head.as_ptr().cast::<B>();
    // SAFETY: the token owns `len` slots written by `box_into_raw` that were not
    // restored yet.
    unsafe { inplace_from_raw(base, len) };
    let wide = ptr::slice_from_raw_parts_mut(base, len);
    // SAFETY: the buffer keeps its original length and every slot is restored,
    // so it is again a valid boxed slice.
    unsafe { Box::from_raw(wide) }
  } else {
    let wide = ptr::slice_from_raw_parts_mut(head.as_ptr(), len);
    // SAFETY: the token came from one `box_into_raw` call and still owns that
    // live token allocation.
    let raw_li = unsafe { Box::from_raw(wide) };
    raw_li
      .into_vec()
      .into_iter()
      .map(|item| {
        // SAFETY: every token came from one un-restored split call.
        unsafe { B::from_raw(item) }
      })
      .collect::<Box<[B]>>()
  }
}
