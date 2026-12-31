//! Pointer-bumping buffers and in-bounds unaligned primitives used on hot paths.

use std::{
  marker::PhantomData,
  mem::{ManuallyDrop, transmute_copy},
  ptr,
  slice::from_raw_parts,
};

/// `Vec<T>` with an end pointer: unchecked push is a single store + bump.
#[repr(C)]
pub struct FastVec<T> {
  start: *mut T,
  end: *mut T,
  cap: *mut T,
  _own: PhantomData<Vec<T>>,
}

// SAFETY: same ownership semantics as `Vec<T>`.
unsafe impl<T: Send> Send for FastVec<T> {}
// SAFETY: same ownership semantics as `Vec<T>`.
unsafe impl<T: Sync> Sync for FastVec<T> {}

impl<T> Default for FastVec<T> {
  fn default() -> Self {
    Self::from_vec(Vec::new())
  }
}

impl<T> Drop for FastVec<T> {
  fn drop(&mut self) {
    // SAFETY: fields always describe a live `Vec<T>` allocation.
    drop(unsafe { self.as_vec() });
  }
}

impl<T> FastVec<T> {
  fn from_vec(v: Vec<T>) -> Self {
    const { assert!(size_of::<T>() > 0, "FastVec does not support ZSTs") };
    let mut v = ManuallyDrop::new(v);
    let start = v.as_mut_ptr();
    // SAFETY: len / capacity are within the allocation.
    unsafe {
      Self {
        start,
        end: start.add(v.len()),
        cap: start.add(v.capacity()),
        _own: PhantomData,
      }
    }
  }

  /// SAFETY: the returned `Vec` must not be dropped while `self` stays live.
  unsafe fn as_vec(&mut self) -> Vec<T> {
    let len = self.len();
    // SAFETY: invariant of `FastVec`.
    unsafe { Vec::from_raw_parts(self.start, len, self.cap.offset_from_unsigned(self.start)) }
  }

  #[inline(always)]
  pub fn len(&self) -> usize {
    // SAFETY: `end` never precedes `start` within one allocation.
    unsafe { self.end.offset_from_unsigned(self.start) }
  }

  #[inline(always)]
  pub fn is_empty(&self) -> bool {
    self.end == self.start
  }

  #[inline(always)]
  pub fn as_slice(&self) -> &[T] {
    // SAFETY: `start..end` is initialized.
    unsafe { from_raw_parts(self.start, self.len()) }
  }

  pub fn clear(&mut self) {
    let s = ptr::slice_from_raw_parts_mut(self.start, self.len());
    self.end = self.start;
    // SAFETY: elements are no longer reachable through `self`.
    unsafe { ptr::drop_in_place(s) };
  }

  #[inline(always)]
  pub fn reserve(&mut self, n: usize) {
    // SAFETY: `cap >= end` within one allocation.
    if n > unsafe { self.cap.offset_from_unsigned(self.end) } {
      self.grow(n);
    }
  }

  #[cold]
  #[inline(never)]
  fn grow(&mut self, n: usize) {
    // Generic encoders monomorphize `FastVec::reserve` inside dead ZST branches (`prim()` returns `None`).
    // Avoid `Default`/`from_vec` here so `from_vec`'s compile-time ZST assertion still triggers on construction.
    if size_of::<T>() == 0 {
      return;
    }
    // SAFETY: `self` is reset to empty before `v.reserve` so an allocation panic cannot double-free.
    let mut v = unsafe { self.as_vec() };
    let dangling = ptr::NonNull::<T>::dangling().as_ptr();
    // SAFETY: old fields were moved into `v`; dangling pointers match an empty `Vec<T>` allocation.
    unsafe {
      ptr::write(
        self,
        Self {
          start: dangling,
          end: dangling,
          cap: dangling,
          _own: PhantomData,
        },
      );
    }
    v.reserve(n);
    let mut v = ManuallyDrop::new(v);
    let start = v.as_mut_ptr();
    // SAFETY: `self` was reset above and owns no live buffer; len / capacity are within the allocation.
    unsafe {
      ptr::write(
        self,
        Self {
          start,
          end: start.add(v.len()),
          cap: start.add(v.capacity()),
          _own: PhantomData,
        },
      );
    }
  }

  /// Current write cursor (at most `cap`).
  #[inline(always)]
  pub fn end_ptr(&mut self) -> *mut T {
    self.end
  }

  /// Updates the write cursor after direct writes into spare capacity.
  ///
  /// # Safety
  /// `end` must lie within `self.start..=self.cap` and `self.start..end` must be initialized.
  #[inline(always)]
  pub unsafe fn set_end_ptr(&mut self, end: *mut T) {
    debug_assert!(end >= self.start && end <= self.cap);
    self.end = end;
  }

  /// Pushes `v` without checking capacity.
  ///
  /// # Safety
  /// Caller must ensure `reserve` guaranteed spare capacity.
  #[inline(always)]
  pub unsafe fn push(&mut self, v: T) {
    debug_assert!(self.end < self.cap);
    // SAFETY: caller reserved capacity.
    unsafe {
      self.end.write(v);
      self.end = self.end.add(1);
    }
  }

  /// Appends a bitwise copy of `src` without checking capacity.
  ///
  /// # Safety
  /// `reserve(src.len())` must have succeeded and `T` must be plain data (bitwise copy).
  #[inline(always)]
  pub unsafe fn extend_copy(&mut self, src: &[T]) {
    // SAFETY: caller reserved `src.len()` slots.
    unsafe {
      copy_small_unaligned(src.as_ptr().cast(), self.end.cast(), size_of_val(src));
      self.end = self.end.add(src.len());
    }
  }

  /// Writes a bitwise copy of `*v` into `dst` and returns `dst.add(1)`.
  ///
  /// # Safety
  /// Caller must reserve spare capacity and ensure `T` allows bitwise copying.
  #[inline(always)]
  pub unsafe fn write_ref(dst: *mut T, v: &T) -> *mut T {
    // SAFETY: caller guarantees `dst` lies in reserved capacity and `T` is plain data.
    unsafe {
      ptr::copy_nonoverlapping(v, dst, 1);
      dst.add(1)
    }
  }

  /// Appends every item from `it`.
  ///
  /// # Safety
  /// Caller must reserve capacity for all yielded items.
  #[inline(always)]
  pub unsafe fn extend_iter<'v>(&mut self, it: impl Iterator<Item = &'v T>)
  where
    T: Copy + 'v,
  {
    let mut dst = self.end;
    for &v in it {
      // SAFETY: caller reserved capacity.
      unsafe {
        dst.write(v);
        dst = dst.add(1);
      }
    }
    self.end = dst;
  }
}

/// `#[repr(C)]` borrowed/owned cursor view (safe to cast across equal-size `Sized` types).
#[repr(C)]
pub struct ColView<'a, T> {
  ptr: *const T,
  end: *const T,
  _in: PhantomData<&'a [u8]>,
}

// SAFETY: `ptr` only reads plain data owned by the backing column or immutable input slice.
unsafe impl<T: Send> Send for ColView<'_, T> {}
// SAFETY: see above.
unsafe impl<T: Sync> Sync for ColView<'_, T> {}

impl<T> Default for ColView<'_, T> {
  fn default() -> Self {
    Self {
      ptr: ptr::null(),
      end: ptr::null(),
      _in: PhantomData,
    }
  }
}

impl<T> Clone for ColView<'_, T> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for ColView<'_, T> {}

impl<'a, T> ColView<'a, T> {
  /// Raw read cursor.
  #[inline(always)]
  pub fn ptr(&self) -> *const T {
    self.ptr
  }

  /// Exclusive end of the populated region.
  #[inline(always)]
  pub fn end_ptr(&self) -> *const T {
    self.end
  }

  /// Updates the read cursor.
  ///
  /// # Safety
  /// Must stay within the populated region.
  #[inline(always)]
  pub unsafe fn set_ptr(&mut self, p: *const T) {
    self.ptr = p;
  }

  /// Reads the next element and advances the cursor.
  ///
  /// # Safety
  /// At most the populated count may be read in total.
  #[inline(always)]
  pub unsafe fn next(&mut self) -> T {
    // SAFETY: caller upholds bounds.
    unsafe {
      let v = self.ptr.read_unaligned();
      self.ptr = self.ptr.add(1);
      v
    }
  }

  /// Copies `n` items to `dst` and advances.
  ///
  /// # Safety
  /// `dst` must have room for `n` items and `n` items must remain.
  #[inline(always)]
  pub unsafe fn copy_to(&mut self, dst: *mut T, n: usize) {
    // SAFETY: byte copy works for unaligned borrowed input pointers (`ColView` may point at arbitrary byte offsets).
    unsafe {
      copy_small_unaligned(self.ptr.cast(), dst.cast(), n * size_of::<T>());
      self.ptr = self.ptr.add(n);
    }
  }

  /// Reads one unaligned `T`, writes it as `U` to `dst`, and returns `src.add(1)`.
  ///
  /// # Safety
  /// `U` and `T` must share size and valid bit patterns; `src` readable and `dst` writable.
  #[inline(always)]
  pub unsafe fn read_to<U>(src: *const T, dst: *mut U) -> *const T {
    const { assert!(size_of::<U>() == size_of::<T>()) };
    // SAFETY: caller guarantees readable `src` and writable `dst`.
    unsafe {
      let v = src.read_unaligned();
      dst.write(transmute_copy::<T, U>(&v));
      src.add(1)
    }
  }

  /// Reads `n` values and writes them as `U` to `out + i * stride`.
  ///
  /// # Safety
  /// `U` and `T` must share size and valid bit patterns; `n` items must remain;
  /// `out.byte_add(i * stride)` must be valid for writes of `U` for `i in 0..n`.
  #[inline(always)]
  pub unsafe fn decode_transmute_to<U>(&mut self, out: *mut U, stride: usize, n: usize) {
    const { assert!(size_of::<U>() == size_of::<T>()) };
    let mut p = self.ptr;
    for i in 0..n {
      // SAFETY: `n` items remain in `self`; caller guarantees writable targets.
      unsafe {
        let v = p.read_unaligned();
        out.byte_add(i * stride).write(transmute_copy::<T, U>(&v));
        p = p.add(1);
      }
    }
    self.ptr = p;
  }
}

/// Decoded column: borrows LE input directly or owns a materialized `Vec<T>`.
#[repr(C)]
pub struct Col<'a, T> {
  view: ColView<'a, T>,
  vec: Vec<T>,
}

// SAFETY: `view` only reads plain data owned by `vec` or the input slice.
unsafe impl<T: Send> Send for Col<'_, T> {}
// SAFETY: see above.
unsafe impl<T: Sync> Sync for Col<'_, T> {}

impl<T> Default for Col<'_, T> {
  fn default() -> Self {
    Self {
      view: ColView::default(),
      vec: Vec::new(),
    }
  }
}

impl<'a, T> Col<'a, T> {
  /// Raw read cursor.
  #[inline(always)]
  pub fn ptr(&self) -> *const T {
    self.view.ptr()
  }

  /// Updates the read cursor.
  ///
  /// # Safety
  /// Must stay within the populated region.
  #[inline(always)]
  pub unsafe fn set_ptr(&mut self, p: *const T) {
    // SAFETY: caller upholds bounds.
    unsafe { self.view.set_ptr(p) };
  }

  /// Views the cursor region as `ColView<'a, U>` when `T` and `U` share size.
  ///
  /// # Safety
  /// `U` must have valid bit patterns matching all populated elements in this column.
  #[inline(always)]
  pub unsafe fn view_as_mut<U>(&mut self) -> &mut ColView<'a, U> {
    const { assert!(size_of::<U>() == size_of::<T>()) };
    // SAFETY: `ColView` is `#[repr(C)]` containing only thin pointers of identical layout.
    unsafe { &mut *ptr::from_mut(&mut self.view).cast::<ColView<'a, U>>() }
  }

  /// Shallow read cursor over the same data (for validation passes).
  #[inline]
  pub fn cursor(&self) -> ColView<'a, T> {
    self.view
  }

  /// Views the next `n` elements as a slice.
  ///
  /// # Safety
  /// `n` items must remain behind the cursor and `self.view.ptr` must be aligned for `T`.
  #[inline]
  pub unsafe fn as_slice(&self, n: usize) -> &[T] {
    // SAFETY: caller upholds bounds and alignment.
    unsafe { from_raw_parts(self.view.ptr, n) }
  }

  /// Clears the owned buffer for refill; call [`Self::seal`] after filling.
  #[inline]
  pub fn owned(&mut self) -> &mut Vec<T> {
    self.vec.clear();
    &mut self.vec
  }

  /// Points the cursor at the owned buffer.
  #[inline]
  pub fn seal(&mut self) {
    self.view.ptr = self.vec.as_ptr();
    // SAFETY: `self.vec.len()` elements reside at `self.view.ptr`.
    self.view.end = unsafe { self.view.ptr.add(self.vec.len()) };
  }

  /// Points the cursor at `n` unaligned `T` stored in `raw`.
  ///
  /// # Safety
  /// `raw` must hold valid `T` bit patterns in native layout for every element read.
  #[inline]
  pub unsafe fn borrow(&mut self, raw: &'a [u8]) {
    self.view.ptr = raw.as_ptr().cast();
    self.view.end = if size_of::<T>() == 0 {
      self.view.ptr
    } else {
      // SAFETY: `raw` holds `raw.len() / size_of::<T>()` elements of `T`.
      unsafe { self.view.ptr.add(raw.len() / size_of::<T>()) }
    };
  }

  /// Reads the next element and advances the cursor.
  ///
  /// # Safety
  /// At most the populated count may be read in total.
  #[inline(always)]
  pub unsafe fn next(&mut self) -> T {
    // SAFETY: caller upholds bounds.
    unsafe { self.view.next() }
  }

  /// Takes `n` items as a borrowed `'a` slice and advances (only for byte columns).
  ///
  /// # Safety
  /// This column must currently be in borrowed mode via [`Self::borrow`] (not [`Self::seal`]),
  /// `n` items must remain, and `T` must have alignment 1.
  #[inline(always)]
  pub unsafe fn take(&mut self, n: usize) -> &'a [T] {
    // SAFETY: caller guarantees borrowed backing data lives for `'a` and `n` items remain.
    unsafe {
      let s = from_raw_parts(self.view.ptr, n);
      self.view.ptr = self.view.ptr.add(n);
      s
    }
  }

  /// Reads `n` values and writes them as `U` to `out + i * stride`.
  ///
  /// # Safety
  /// See [`ColView::decode_transmute_to`].
  #[inline(always)]
  pub unsafe fn decode_transmute_to<U>(&mut self, out: *mut U, stride: usize, n: usize) {
    // SAFETY: caller upholds invariants.
    unsafe { self.view.decode_transmute_to(out, stride, n) };
  }
}

/// Copies `size_of::<Chunk>() <= len <= 2 * size_of::<Chunk>()` bytes via two overlapping unaligned accesses.
///
/// # Safety
/// `src` readable and `dst` writable for `len` bytes, non-overlapping, and
/// `size_of::<Chunk>() <= len <= 2 * size_of::<Chunk>()`.
#[inline(always)]
pub(crate) unsafe fn copy_range_unaligned<Chunk: Copy>(src: *const u8, dst: *mut u8, len: usize) {
  let w = size_of::<Chunk>();
  debug_assert!(len >= w && len <= 2 * w);
  // SAFETY: `0..w` and `len - w..len` both lie within `0..len`.
  unsafe {
    let head = src.cast::<Chunk>().read_unaligned();
    let tail = src.add(len - w).cast::<Chunk>().read_unaligned();
    dst.cast::<Chunk>().write_unaligned(head);
    dst.add(len - w).cast::<Chunk>().write_unaligned(tail);
  }
}

/// Copies `len` unaligned bytes in-bounds using overlapping loads/stores for `<= 64` bytes.
///
/// # Safety
/// `src` readable and `dst` writable for `len` bytes, non-overlapping.
#[inline(always)]
pub(crate) unsafe fn copy_small_unaligned(src: *const u8, dst: *mut u8, len: usize) {
  // SAFETY: every read/write stays inside `0..len` of both buffers.
  unsafe {
    if len <= 16 {
      if len >= 8 {
        copy_range_unaligned::<u64>(src, dst, len);
      } else if len >= 4 {
        copy_range_unaligned::<u32>(src, dst, len);
      } else if len >= 2 {
        copy_range_unaligned::<u16>(src, dst, len);
      } else if len == 1 {
        dst.write(src.read());
      }
    } else if len <= 32 {
      copy_range_unaligned::<[u8; 16]>(src, dst, len);
    } else if len <= 64 {
      copy_range_unaligned::<[u8; 32]>(src, dst, len);
    } else {
      src.copy_to_nonoverlapping(dst, len);
    }
  }
}

/// In-bounds load of `0 <= n <= 8` bytes at `p` as a zero-padded little-endian `u64`.
///
/// # Safety
/// `p..p + n` must be readable and `n <= 8`.
#[inline(always)]
pub(crate) unsafe fn load_u64_le(p: *const u8, n: usize) -> u64 {
  debug_assert!(n <= 8);
  // SAFETY: every read stays inside `0..n`.
  unsafe {
    if n >= 4 {
      let lo = u64::from(u32::from_le(p.cast::<u32>().read_unaligned()));
      let hi = u64::from(u32::from_le(p.add(n - 4).cast::<u32>().read_unaligned()));
      lo | (hi << ((n - 4) * 8))
    } else if n > 0 {
      u64::from(*p)
        | (u64::from(*p.add(n >> 1)) << ((n >> 1) * 8))
        | (u64::from(*p.add(n - 1)) << ((n - 1) * 8))
    } else {
      0
    }
  }
}

/// In-bounds load of `0 <= n <= 16` bytes at `p` as two zero-padded little-endian `u64` words.
///
/// # Safety
/// `p..p + n` must be readable and `n <= 16`.
#[inline(always)]
pub(crate) unsafe fn load_u128_le(p: *const u8, n: usize) -> (u64, u64) {
  debug_assert!(n <= 16);
  // SAFETY: every read stays inside `0..n`.
  unsafe {
    if n > 8 {
      (
        u64::from_le(p.cast::<u64>().read_unaligned()),
        load_u64_le(p.add(8), n - 8),
      )
    } else {
      (load_u64_le(p, n), 0)
    }
  }
}
