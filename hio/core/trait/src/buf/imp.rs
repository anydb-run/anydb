//! Buffer trait implementations for the standard containers.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{
  mem::{ManuallyDrop, MaybeUninit},
  ptr::{self, NonNull},
  slice::from_raw_parts_mut,
};

use super::{
  raw::{
    BoxRaw, VecRaw, arr_from_raw, arr_into_raw, box_from_raw, box_into_raw, collect_raw,
    set_len_li, vec_from_raw, vec_into_raw,
  },
  *,
};

// SAFETY: `into_raw` reuses the write decomposition, `Raw` keeps the length and
// capacity, and `from_raw` rebuilds the vector from exactly those parts.
unsafe impl IoBuf for Vec<u8> {
  type Raw = VecRaw<u8>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let len = self.len();
    let (raw, head, _) = self.into_raw_mut();
    (raw, head.cast_const(), len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (head, len, cap) = raw;
    // SAFETY: the triple came from one decomposition call, so it still describes
    // the same live allocation with the same length and capacity.
    unsafe { Vec::from_raw_parts(head.as_ptr(), len, cap) }
  }
}

// SAFETY: `Vec` can represent any prefix length up to its capacity, and the
// caller guarantees that every byte below the new length is initialized.
unsafe impl SetLen for Vec<u8> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: the caller guarantees `len` fits the capacity and that the bytes
    // below it are initialized.
    unsafe { Vec::set_len(self, len) };
  }
}

// SAFETY: `into_raw_mut` moves the whole owner into the token and the data
// address stays stable for the life of the value.
unsafe impl IoBufMut for Vec<u8> {
  /// # Safety
  /// The visible prefix `0..len` must stay initialized until the next
  /// `set_len` or `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let cap = self.capacity();
    let head = self.as_mut_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the vector owns `cap` contiguous writable bytes.
    unsafe { from_raw_parts_mut(head, cap) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.capacity()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let mut me = ManuallyDrop::new(self);
    let len = me.len();
    let cap = me.capacity();
    let head = me.as_mut_ptr();
    // SAFETY: `Vec` never stores a null data pointer, not even when empty.
    let raw = unsafe { NonNull::new_unchecked(head) };
    ((raw, len, cap), head, cap)
  }
}

// SAFETY: `into_raw` reuses the write decomposition, `Raw` keeps the length, and
// `from_raw` rebuilds the boxed slice from exactly those parts.
unsafe impl IoBuf for Box<[u8]> {
  type Raw = BoxRaw<u8>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let (raw, head, len) = self.into_raw_mut();
    (raw, head.cast_const(), len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (head, len) = raw;
    let wide = ptr::slice_from_raw_parts_mut(head.as_ptr(), len);
    // SAFETY: the pair came from one decomposition call and still names the
    // same live allocation with the same length.
    unsafe { Box::from_raw(wide) }
  }
}

// SAFETY: a length within the capacity is accepted and the visible bytes stay
// initialized because the storage has no spare capacity.
unsafe impl SetLen for Box<[u8]> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // A boxed slice has no spare capacity, so a shorter length cannot be
    // represented; the whole slice stays visible and initialized.
    debug_assert!(len <= self.len(), "length exceeds the boxed slice length");
  }
}

// SAFETY: `into_raw_mut` moves the whole owner into the token and the data
// address stays stable for the life of the value.
unsafe impl IoBufMut for Box<[u8]> {
  /// # Safety
  /// The visible prefix `0..len` must stay initialized until the next
  /// `set_len` or `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let len = self.len();
    let head = self.as_mut_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the box owns `len` writable bytes.
    unsafe { from_raw_parts_mut(head, len) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.len()
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let wide = Box::into_raw(self);
    let len = wide.len();
    let head = wide.cast::<u8>();
    // SAFETY: a boxed allocation is non-null; a zero-length box keeps a
    // dangling but well aligned pointer.
    let raw = unsafe { NonNull::new_unchecked(head) };
    ((raw, len), head, len)
  }
}

// SAFETY: `into_raw` reuses the write decomposition, the token keeps the whole
// allocation, and `from_raw` rebuilds the boxed array from exactly that token.
unsafe impl<const N: usize> IoBuf for Box<[u8; N]> {
  type Raw = NonNull<[u8; N]>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_slice()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let (raw, head, len) = self.into_raw_mut();
    (raw, head.cast_const(), len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: the token came from one decomposition call on `Box<[u8; N]>` and
    // still owns that live allocation.
    unsafe { Box::from_raw(raw.as_ptr()) }
  }
}

// SAFETY: a length within the capacity is accepted and the visible bytes stay
// initialized because the storage has no spare capacity.
unsafe impl<const N: usize> SetLen for Box<[u8; N]> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // A boxed array has no spare capacity, so the whole array stays visible.
    debug_assert!(len <= N, "length exceeds the boxed array length");
  }
}

// SAFETY: `into_raw_mut` moves the whole owner into the token and the data
// address stays stable for the life of the value.
unsafe impl<const N: usize> IoBufMut for Box<[u8; N]> {
  /// # Safety
  /// The visible prefix `0..len` must stay initialized until the next
  /// `set_len` or `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    let head = self.as_mut_ptr().cast::<MaybeUninit<u8>>();
    // SAFETY: the box owns `N` writable bytes; `N == 0` yields an empty slice.
    unsafe { from_raw_parts_mut(head, N) }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    N
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let head = Box::into_raw(self);
    let data = head.cast::<u8>();
    // SAFETY: a boxed allocation is non-null; the `[u8; 0]` layout keeps a
    // dangling but well aligned pointer.
    let raw = unsafe { NonNull::new_unchecked(head) };
    (raw, data, N)
  }
}

// SAFETY: `into_raw` relies on the vector decomposition of the owned bytes, and
// `from_raw` rebuilds a `String` from exactly those parts.
unsafe impl IoBuf for String {
  type Raw = VecRaw<u8>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_bytes()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    // Keep the vector allocation with write provenance, then rebuild it as a
    // `String` in `from_raw`; only the read side is exposed here.
    let byte_li = self.into_bytes();
    let len = byte_li.len();
    let (raw, head, _) = byte_li.into_raw_mut();
    (raw, head.cast_const(), len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (head, len, cap) = raw;
    // SAFETY: the triple came from one decomposition call on a `String`, so the
    // bytes in `0..len` are still valid UTF-8.
    let byte_li = unsafe { Vec::from_raw_parts(head.as_ptr(), len, cap) };
    // SAFETY: `String` only ever hands out valid UTF-8, and the buffer was not
    // mutated while it was decomposed.
    unsafe { String::from_utf8_unchecked(byte_li) }
  }
}

// SAFETY: `into_raw` moves the whole owner into the token and `from_raw`
// rebuilds it from exactly those parts.
unsafe impl IoBuf for &'static [u8] {
  type Raw = Self;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let head = self.as_ptr();
    (self, head, self.len())
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

// SAFETY: `into_raw` moves the whole owner into the token and `from_raw`
// rebuilds it from exactly those parts.
unsafe impl IoBuf for &'static str {
  type Raw = Self;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_bytes()
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let byte_li = self.as_bytes();
    let head = byte_li.as_ptr();
    (self, head, byte_li.len())
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

/// Implements [`IoVecBuf`] for one container kind.
///
/// The container generics, type, token and decomposition helpers are passed
/// from the call site, so the generated impl binds the same `B` and `N` tokens
/// as its container and token types.
macro_rules! impl_iovec_read {
  (($($gen:tt)*), $ty:ty, $raw:ty, $into:ident, $from:ident) => {
    // SAFETY: every element is decomposed with `into_raw`, its token is kept in
    // `Raw`, and `from_raw` rebuilds the container from exactly those tokens.
    unsafe impl<$($gen)*> IoVecBuf for $ty {
      type Raw = $raw;

      #[inline]
      fn vec_len(&self) -> usize {
        self.len()
      }

      #[inline]
      fn total_len(&self) -> usize {
        self.iter().map(IoBuf::buf_len).sum()
      }

      #[inline]
      fn into_raw_vec(self, dst_li: &mut [IoSliceRaw]) -> (Self::Raw, usize) {
        $into(self, dst_li, collect_raw)
      }

      /// # Safety
      /// Inherits the contract of the corresponding trait method.
      #[inline]
      unsafe fn from_raw(raw: Self::Raw) -> Self {
        // SAFETY: forwarded from this method's contract.
        unsafe { $from(raw) }
      }
    }
  };
}

/// Implements [`IoVecBufMut`] for one container kind.
macro_rules! impl_iovec_mut {
  (($($gen:tt)*), $ty:ty, $raw:ty, $into:ident, $from:ident) => {
    // SAFETY: every element is decomposed with `into_raw_mut`, its token is kept
    // in `Raw`, and `from_raw` rebuilds the container from exactly those tokens.
    unsafe impl<$($gen)*> IoVecBufMut for $ty {
      type Raw = $raw;

      #[inline]
      fn vec_len(&self) -> usize {
        self.len()
      }

      #[inline]
      fn total_cap(&self) -> usize {
        self.iter().map(IoBufMut::buf_cap).sum()
      }

      #[inline]
      fn into_raw_mut_vec(self, dst_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize) {
        $into(self, dst_li, IoBufMut::into_raw_mut)
      }

      /// # Safety
      /// Inherits the contract of the corresponding trait method.
      #[inline]
      unsafe fn from_raw(raw: Self::Raw) -> Self {
        // SAFETY: forwarded from this method's contract.
        unsafe { $from(raw) }
      }

      /// # Safety
      /// Inherits the contract of the corresponding trait method.
      #[inline]
      unsafe fn set_vec_len(&mut self, len: usize) {
        // SAFETY: forwarded from this method's contract.
        unsafe { set_len_li(self, len) };
      }
    }
  };
}

impl_iovec_read!(
  (B: IoBuf, const N: usize),
  [B; N],
  [B::Raw; N],
  arr_into_raw,
  arr_from_raw
);
impl_iovec_read!((B: IoBuf), Vec<B>, VecRaw<B::Raw>, vec_into_raw, vec_from_raw);
impl_iovec_read!(
  (B: IoBuf),
  Box<[B]>,
  BoxRaw<B::Raw>,
  box_into_raw,
  box_from_raw
);

impl_iovec_mut!(
  (B: IoBufMut, const N: usize),
  [B; N],
  [B::Raw; N],
  arr_into_raw,
  arr_from_raw
);
impl_iovec_mut!((B: IoBufMut), Vec<B>, VecRaw<B::Raw>, vec_into_raw, vec_from_raw);
impl_iovec_mut!(
  (B: IoBufMut),
  Box<[B]>,
  BoxRaw<B::Raw>,
  box_into_raw,
  box_from_raw
);
