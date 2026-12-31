//! Raw decomposition of a paired buffer.

use core::mem::{ManuallyDrop, forget};

use hio_trait::{IoBuf, IoBufMut, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut};

/// Number of entries one pair decomposes into.
const PAIR_LEN: usize = 2;

/// Two buffers handed to the kernel as one two-entry vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IoPair<A, B>(pub A, pub B);

impl<A, B> IoPair<A, B> {
  /// Wraps a first and a second buffer.
  #[inline]
  pub const fn new(first: A, second: B) -> Self {
    Self(first, second)
  }

  /// Returns both buffers.
  #[inline]
  pub fn into_inner(self) -> (A, B) {
    (self.0, self.1)
  }
}

/// Restores the first token when the second split panics.
///
/// The guard owns the token, so an unwind between the two split calls drops it
/// exactly once instead of leaking it or dropping a second copy.
struct PairGuard<A: IoBuf>(ManuallyDrop<A::Raw>);

impl<A: IoBuf> Drop for PairGuard<A> {
  fn drop(&mut self) {
    // SAFETY: the guard owns the token and never restored it.
    let raw = unsafe { ManuallyDrop::take(&mut self.0) };
    // SAFETY: `raw` came from one `into_raw` or `into_raw_mut` call that is
    // still un-restored.
    drop(unsafe { A::from_raw(raw) });
  }
}

/// Builds one vector entry from a writable address and a length.
trait PairSlot {
  /// Stores an address and a length into the entry.
  fn new(ptr: *mut u8, len: usize) -> Self;
}

impl PairSlot for IoSliceRaw {
  #[inline]
  fn new(ptr: *mut u8, len: usize) -> Self {
    Self {
      ptr: ptr.cast_const(),
      len,
    }
  }
}

impl PairSlot for IoSliceMutRaw {
  #[inline]
  fn new(ptr: *mut u8, len: usize) -> Self {
    Self { ptr, len }
  }
}

/// Splits the first buffer returning a writable-shaped address.
#[inline]
fn split_read<B: IoBuf>(buf: B) -> (B::Raw, *mut u8, usize) {
  let (raw, head, len) = buf.into_raw();
  (raw, head.cast_mut(), len)
}

/// Ownership tokens of both buffers plus the number of entries written.
type PairRaw<A, B> = ((<A as IoBuf>::Raw, <B as IoBuf>::Raw), usize);

/// Splits both buffers into one entry each while a guard owns the first token.
///
/// The guard restores the first token if the second split panics, so no token
/// is leaked and none is dropped twice.
fn pair_split<A, B, S, FA, FB>(
  first: A,
  second: B,
  dst_li: &mut [S],
  split_a: FA,
  split_b: FB,
) -> PairRaw<A, B>
where
  A: IoBuf,
  B: IoBuf,
  S: PairSlot,
  FA: FnOnce(A) -> (A::Raw, *mut u8, usize),
  FB: FnOnce(B) -> (B::Raw, *mut u8, usize),
{
  let (raw_a, head_a, len_a) = split_a(first);
  let mut guard = PairGuard::<A>(ManuallyDrop::new(raw_a));
  let (raw_b, head_b, len_b) = split_b(second);
  let written = dst_li.len().min(PAIR_LEN);
  dst_li
    .iter_mut()
    .zip([(head_a, len_a), (head_b, len_b)])
    .for_each(|(slot, (ptr, len))| *slot = S::new(ptr, len));
  // SAFETY: the guard owns the token, so taking it out and forgetting the guard
  // leaves exactly one owner.
  let raw_a = unsafe { ManuallyDrop::take(&mut guard.0) };
  forget(guard);
  ((raw_a, raw_b), written)
}

// SAFETY: both elements are split with `into_raw`, their tokens stay in `Raw`,
// at most two entries are written, and `from_raw` rebuilds exactly the pair
// those tokens describe.
unsafe impl<A: IoBuf, B: IoBuf> IoVecBuf for IoPair<A, B> {
  type Raw = (A::Raw, B::Raw);

  #[inline]
  fn vec_len(&self) -> usize {
    PAIR_LEN
  }

  #[inline]
  fn total_len(&self) -> usize {
    self.0.buf_len() + self.1.buf_len()
  }

  fn into_raw_vec(self, dst_li: &mut [IoSliceRaw]) -> (Self::Raw, usize) {
    pair_split(self.0, self.1, dst_li, split_read, split_read)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (raw_a, raw_b) = raw;
    // SAFETY: both tokens came from one un-restored split call.
    Self(unsafe { A::from_raw(raw_a) }, unsafe { B::from_raw(raw_b) })
  }
}

// SAFETY: both elements are split with `into_raw_mut`, their tokens stay in
// `Raw`, at most two entries are written, and `from_raw` rebuilds exactly the
// pair those tokens describe.
unsafe impl<A: IoBufMut, B: IoBufMut> IoVecBufMut for IoPair<A, B> {
  type Raw = (A::Raw, B::Raw);

  #[inline]
  fn vec_len(&self) -> usize {
    PAIR_LEN
  }

  #[inline]
  fn total_cap(&self) -> usize {
    self.0.buf_cap() + self.1.buf_cap()
  }

  fn into_raw_mut_vec(self, dst_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize) {
    pair_split(
      self.0,
      self.1,
      dst_li,
      |buf| buf.into_raw_mut(),
      |buf| buf.into_raw_mut(),
    )
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (raw_a, raw_b) = raw;
    // SAFETY: both tokens came from one un-restored split call.
    Self(unsafe { A::from_raw(raw_a) }, unsafe { B::from_raw(raw_b) })
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn set_vec_len(&mut self, len: usize) {
    let first_len = len.min(self.0.buf_cap());
    // SAFETY: `first_len` fits the first capacity and the caller guarantees the
    // bytes below it are initialized.
    unsafe { self.0.set_len(first_len) };
    // SAFETY: the caller guarantees `len` fits the summed capacity, so the
    // remainder fits the second capacity with initialized bytes.
    unsafe { self.1.set_len(len - first_len) };
  }
}
