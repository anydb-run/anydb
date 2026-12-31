//! Zero-boxing stream combinators over the rental traits.
//!
//! Every extension here loops one ownership-lending call at a time and returns
//! a native `impl Future`, so a caller never pays for a boxed or dynamically
//! dispatched future. Each failure path hands the buffer back, which lets a
//! cancelled or failed operation reuse the same allocation.
//!
//! The two managed copiers copy one read window into a reusable stage and
//! retire the window before submitting the write, so the write never borrows
//! the reader's ring and a cancelled future never reads a retired window.

use alloc::{vec, vec::Vec};
use core::{future::Future, mem::MaybeUninit};

use hio_trait::{
  AsyncReadAtRent, AsyncReadRent, AsyncWriteAtRent, AsyncWriteRent, AsyncWriteRentVec, BufResult,
  ErrorKind, IoBuf, IoBufMut, IoError, IoResult, IoSliceRaw, IoVecBuf, SetLen,
};

use crate::{BufError, IoPair, Slice};

/// Validates the byte count of a whole-buffer transfer.
///
/// `Ok(false)` means the buffer is empty and the caller must succeed without
/// touching the stream; `Ok(true)` means the transfer may proceed. A length
/// past the `u32` slice-offset ceiling is rejected before the buffer is offered.
#[inline]
fn transfer_len(len: usize) -> Result<bool, BufError> {
  if len == 0 {
    return Ok(false);
  }
  if len > u32::MAX as usize {
    return Err(BufError::CapOverflow { cap: len });
  }
  Ok(true)
}

/// Buffer handed to one transport call of the advance loops: whole ownership on
/// the first call, a positioned view afterwards.
///
/// The wrapper lets the shared advance loop keep one closure type, because a
/// generic sink method accepts either form but a closure cannot be generic.
enum Part<B> {
  /// Full ownership, the common one-call case.
  Whole(B),
  /// View over the not-yet-transferred span of a partly consumed buffer.
  View(Slice<B>),
}

/// Ownership token of [`Part`], mirroring the raw tokens of both forms.
///
/// [`IoBufMut`] reuses [`IoBuf::Raw`], so one token enum serves both traits.
enum PartRaw<B>
where
  B: IoBuf,
{
  /// Token of a whole buffer.
  Whole(<B as IoBuf>::Raw),
  /// Token of a positioned view.
  View(<Slice<B> as IoBuf>::Raw),
}

// SAFETY: the wrapper exposes exactly the span its inner form exposes, so the
// data-address and capacity invariants of both inner forms carry over.
unsafe impl<B: IoBuf> IoBuf for Part<B> {
  type Raw = PartRaw<B>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    match self {
      Part::Whole(buf) => buf.as_init(),
      Part::View(view) => view.as_init(),
    }
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    match self {
      Part::Whole(buf) => {
        let (raw, ptr, len) = buf.into_raw();
        (PartRaw::Whole(raw), ptr, len)
      }
      Part::View(view) => {
        let (raw, ptr, len) = view.into_raw();
        (PartRaw::View(raw), ptr, len)
      }
    }
  }

  // SAFETY: both tokens reconstruct the exact form that produced them.
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    match raw {
      // SAFETY: forwarded from this method's contract.
      PartRaw::Whole(raw) => Part::Whole(unsafe { <B as IoBuf>::from_raw(raw) }),
      // SAFETY: forwarded from this method's contract.
      PartRaw::View(raw) => Part::View(unsafe { <Slice<B> as IoBuf>::from_raw(raw) }),
    }
  }
}

// SAFETY: the view delegates to the inner buffer's own set_len, which the
// transport already relies on for plain buffers.
unsafe impl<B: IoBufMut> SetLen for Part<B> {
  // SAFETY: forwarded from this method's contract.
  unsafe fn set_len(&mut self, len: usize) {
    match self {
      // SAFETY: forwarded from this method's contract.
      Part::Whole(buf) => unsafe { <B as SetLen>::set_len(buf, len) },
      // SAFETY: forwarded from this method's contract.
      Part::View(view) => unsafe { <Slice<B> as SetLen>::set_len(view, len) },
    }
  }
}

// SAFETY: the wrapper exposes exactly the writable span its inner form exposes,
// so the IoBufMut invariants carry over from the delegated implementation.
unsafe impl<B: IoBufMut> IoBufMut for Part<B> {
  /// # Safety
  /// The visible prefix of the delegated form must stay initialized until the
  /// next `set_len` or `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    match self {
      // SAFETY: forwarded from this method's contract to the inner buffer.
      Part::Whole(buf) => unsafe { buf.as_uninit() },
      // SAFETY: forwarded from this method's contract to the inner buffer.
      Part::View(view) => unsafe { view.as_uninit() },
    }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    match self {
      Part::Whole(buf) => buf.buf_cap(),
      Part::View(view) => view.buf_cap(),
    }
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    match self {
      Part::Whole(buf) => {
        let (raw, ptr, len) = buf.into_raw_mut();
        (PartRaw::Whole(raw), ptr, len)
      }
      Part::View(view) => {
        let (raw, ptr, len) = view.into_raw_mut();
        (PartRaw::View(raw), ptr, len)
      }
    }
  }
}

/// Takes the buffer back out of one transport call's answer.
#[inline]
fn part_into_buf<B>(part: Part<B>) -> B {
  match part {
    Part::Whole(buf) => buf,
    Part::View(view) => view.into_inner(),
  }
}

/// Error of a call that transfers no byte.
#[inline]
fn zero_error<const EOF: bool>() -> IoError {
  if EOF {
    IoError::new(ErrorKind::UnexpectedEof)
  } else {
    IoError::new(ErrorKind::Other)
  }
}

/// Advance loop shared by both exact variants.
///
/// `limit` is the whole capacity for a fill and the initialized prefix for a
/// drain. `op` performs one transport call at the byte offset `off_of` derives
/// from the progress position; the closure reports [`BufError::OffsetOverflow`]
/// when the next positional offset leaves the addressable span, while the
/// streaming variants pass a constant zero that never fails. `keep` wraps the
/// not-yet-transferred span, and `CHECK` rejects a stream that reports more
/// progress than it published.
///
/// The whole span is valid at position zero, so the first call hands the buffer
/// to the stream directly and skips the [`Slice`] wrapper. A stream that
/// finishes in one call, the common small-packet case, then pays nothing for
/// the loop.
///
/// # Errors
///
/// Returns [`ErrorKind::UnexpectedEof`] when a fill source ends early,
/// [`ErrorKind::Other`] when a drain sink accepts no byte, and any transport
/// failure beside the untouched or partly transferred buffer. A stream that
/// shrinks the buffer it was handed is reported as [`ErrorKind::InvalidData`]
/// instead of losing the buffer.
async fn exact_loop<B, F, P, K, const CHECK: bool, const EOF: bool>(
  mut buf: B,
  limit: usize,
  mut op: F,
  off_of: P,
  mut keep: K,
) -> BufResult<(), B>
where
  B: IoBuf,
  F: AsyncFnMut(Part<B>, u64) -> BufResult<usize, Part<B>>,
  P: Fn(usize) -> Result<u64, BufError>,
  K: FnMut(B, usize, usize) -> Result<Slice<B>, (BufError, B)>,
{
  let first_off = match off_of(0) {
    Ok(off) => off,
    Err(err) => return (Err(err.into()), buf),
  };
  // The whole span is valid at position zero, so the first call hands the
  // buffer over directly. A signal that interrupts before any progress keeps
  // that form instead of falling back to a positioned view of the same span.
  let res = loop {
    let (res, part) = op(Part::Whole(buf), first_off).await;
    buf = part_into_buf(part);
    match res {
      Err(err) if err.kind() == ErrorKind::Interrupted => {}
      res => break res,
    }
  };
  let mut pos = match res {
    Ok(0) => return (Err(zero_error::<EOF>()), buf),
    Ok(cnt) => {
      let pos = cnt.min(limit);
      // A stream may report progress without publishing it, so the first
      // iteration is checked too, not only the loop header.
      if CHECK && pos > buf.buf_len() {
        return (Err(IoError::new(ErrorKind::InvalidData)), buf);
      }
      if pos == limit {
        return (Ok(()), buf);
      }
      pos
    }
    Err(err) => return (Err(err), buf),
  };
  while pos < limit {
    let cur_off = match off_of(pos) {
      Ok(off) => off,
      Err(err) => return (Err(err.into()), buf),
    };
    // The keeper rejects a start beyond the prefix or an end beyond its own
    // bound, so a stream that shrank the buffer is caught here without losing
    // it.
    let slice = match keep(buf, pos, limit) {
      Ok(slice) => slice,
      Err((_, buf)) => {
        return (Err(IoError::new(ErrorKind::InvalidData)), buf);
      }
    };
    let (res, view) = op(Part::View(slice), cur_off).await;
    buf = part_into_buf(view);
    match res {
      Ok(0) => return (Err(zero_error::<EOF>()), buf),
      Ok(cnt) => {
        pos = pos.saturating_add(cnt).min(limit);
        if CHECK && pos > buf.buf_len() {
          return (Err(IoError::new(ErrorKind::InvalidData)), buf);
        }
      }
      Err(err) if err.kind() == ErrorKind::Interrupted => {}
      Err(err) => return (Err(err), buf),
    }
  }
  (Ok(()), buf)
}

/// Reads until the whole capacity of `buf` is initialized.
async fn fill_exact<B, F, P>(buf: B, cap: usize, op: F, off_of: P) -> BufResult<(), B>
where
  B: IoBufMut,
  F: AsyncFnMut(Part<B>, u64) -> BufResult<usize, Part<B>>,
  P: Fn(usize) -> Result<u64, BufError>,
{
  exact_loop::<_, _, _, _, true, true>(buf, cap, op, off_of, Slice::new_mut_keep).await
}

/// Writes the whole initialized prefix of `buf`.
async fn drain_exact<B, F, P>(buf: B, total: usize, op: F, off_of: P) -> BufResult<(), B>
where
  B: IoBuf,
  F: AsyncFnMut(Part<B>, u64) -> BufResult<usize, Part<B>>,
  P: Fn(usize) -> Result<u64, BufError>,
{
  exact_loop::<_, _, _, _, false, false>(buf, total, op, off_of, Slice::new_keep).await
}

/// Filling read loop over [`AsyncReadRent`].
pub trait ReadRentExt: AsyncReadRent {
  /// Reads into the spare capacity of `buf`, extending its visible length.
  ///
  /// The caller reserves capacity first; a `buf` with no spare capacity reads
  /// nothing and reports `Ok(0)`. The spare span is handed to the stream as one
  /// [`Slice`] view, so a short read publishes exactly the bytes the stream
  /// produced and never copies through a second allocation.
  ///
  /// # Errors
  ///
  /// Returns the transport failure beside the original buffer, whose visible
  /// length is unchanged.
  fn append<'a>(
    &'a mut self,
    buf: Vec<u8>,
  ) -> impl Future<Output = BufResult<usize, Vec<u8>>> + use<'a, Self> {
    async move {
      let len = buf.len();
      let cap = buf.capacity();
      if cap == len {
        return (Ok(0), buf);
      }
      let view = match Slice::new_mut_keep(buf, len, cap) {
        Ok(view) => view,
        Err((err, buf)) => return (Err(err.into()), buf),
      };
      let (res, view) = self.read(view).await;
      (res, view.into_inner())
    }
  }

  /// Reads until `0..buf.buf_cap()` is filled.
  ///
  /// The buffer comes back with its whole capacity initialized on success. A
  /// zero capacity succeeds without touching the stream, and a capacity beyond
  /// `u32::MAX` is rejected before the buffer is offered.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::UnexpectedEof`] when the source ends early, and any
  /// other transport failure beside the untouched or partly filled buffer. A
  /// stream that shrinks the buffer it was handed is reported as
  /// [`ErrorKind::InvalidData`] instead of losing the buffer.
  fn read_exact<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<(), B>> + use<'a, Self, B> {
    async move {
      let cap = buf.buf_cap();
      match transfer_len(cap) {
        Ok(false) => return (Ok(()), buf),
        Err(err) => return (Err(err.into()), buf),
        Ok(true) => {}
      }
      fill_exact(
        buf,
        cap,
        async move |buf, _off| self.read(buf).await,
        |_| Ok(0),
      )
      .await
    }
  }
}

/// Draining write loop over [`AsyncWriteRent`].
pub trait WriteRentExt: AsyncWriteRent {
  /// Writes the initialized prefix of `buf` in full.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::Other`] when the sink accepts no byte, and any
  /// transport failure beside the buffer. A stream that shrinks the buffer is
  /// reported as [`ErrorKind::InvalidData`] and keeps it intact.
  fn write_all<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<(), B>> + use<'a, Self, B> {
    async move {
      let total = buf.buf_len();
      match transfer_len(total) {
        Ok(false) => return (Ok(()), buf),
        Err(err) => return (Err(err.into()), buf),
        Ok(true) => {}
      }
      drain_exact(
        buf,
        total,
        async move |buf, _off| self.write(buf).await,
        |_| Ok(0),
      )
      .await
    }
  }

  /// Writes a scattered vector in full.
  ///
  /// A partly accepted call advances `skip`, and the next call hands the sink
  /// an internal cursor adapter that hides the bytes already accepted, so a
  /// partial write may end anywhere inside an entry.
  ///
  /// The original vector comes back untouched on every path, so it still
  /// describes every byte of the scatter. The returned count is the number of
  /// bytes the sink accepted before the call finished or failed: a caller that
  /// replays the vector itself must consult it, because any byte above zero
  /// already left for the sink and replaying from the front would duplicate it.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::Other`] when the sink accepts no byte, and any
  /// transport failure beside the original vector.
  ///
  /// Returns `(result, accepted_cnt, vector)`.
  fn write_vec_all<'a, V: IoVecBuf>(
    &'a mut self,
    buf_li: V,
  ) -> impl Future<Output = (IoResult<()>, usize, V)> + use<'a, Self, V>
  where
    Self: AsyncWriteRentVec,
  {
    async move {
      let total = buf_li.total_len();
      if total == 0 {
        return (Ok(()), 0, buf_li);
      }
      let mut buf_li = buf_li;
      let mut skip = 0usize;
      loop {
        // The first submission hands the vector over untouched, so a sink that
        // accepts it in one call never sees the cursor wrapper: no compact scan
        // and no fallback table allocation.
        let (cnt, interrupted) = if skip == 0 {
          let (res, back) = self.write_vec(buf_li).await;
          buf_li = back;
          match res {
            Ok(cnt) => (cnt, false),
            Err(err) if err.kind() == ErrorKind::Interrupted => (0, true),
            Err(err) => return (Err(err), skip, buf_li),
          }
        } else {
          let cursor = VecCursor {
            inner: buf_li,
            skip,
          };
          let (res, cursor) = self.write_vec(cursor).await;
          buf_li = cursor.inner;
          match res {
            Ok(cnt) => (cnt, false),
            Err(err) if err.kind() == ErrorKind::Interrupted => (0, true),
            Err(err) => return (Err(err), skip, buf_li),
          }
        };
        if interrupted {
          continue;
        }
        if cnt == 0 {
          return (Err(IoError::new(ErrorKind::Other)), skip, buf_li);
        }
        skip = skip.saturating_add(cnt).min(total);
        if skip == total {
          return (Ok(()), total, buf_li);
        }
      }
    }
  }

  /// Writes `first` then `second` in one vectored submission, falling back to
  /// two ordered sequential writes when the sink rejects scatter/gather with
  /// [`ErrorKind::Unsupported`] before accepting any byte.
  ///
  /// Both buffers come back untouched on every path.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::Other`] when the sink accepts no byte, and any
  /// transport failure beside both buffers.
  fn write_pair_all<'a, A: IoBuf, B: IoBuf>(
    &'a mut self,
    first: A,
    second: B,
  ) -> impl Future<Output = (IoResult<()>, A, B)> + use<'a, Self, A, B>
  where
    Self: AsyncWriteRentVec,
  {
    async move {
      let (res, written, pair) = self.write_vec_all(IoPair::new(first, second)).await;
      let (first, second) = pair.into_inner();
      match res {
        Err(err) if err.kind() == ErrorKind::Unsupported && written == 0 => {
          let (res, first) = self.write_all(first).await;
          if res.is_err() {
            return (res, first, second);
          }
          let (res, second) = self.write_all(second).await;
          (res, first, second)
        }
        res => (res, first, second),
      }
    }
  }
}

/// Positional filling read loop over [`AsyncReadAtRent`].
pub trait ReadAtRentExt: AsyncReadAtRent {
  /// Reads until `0..buf.buf_cap()` is filled starting at `off`.
  ///
  /// The file offset advances with every accepted call, so the whole capacity
  /// is filled by consecutive positional reads that share no cursor.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::UnexpectedEof`] when the source ends early, and any
  /// transport failure beside the buffer. An offset sum beyond `u64::MAX`
  /// becomes [`BufError::OffsetOverflow`] with the buffer intact.
  fn read_exact_at<'a, B: IoBufMut>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<(), B>> + use<'a, Self, B> {
    async move {
      let cap = buf.buf_cap();
      match transfer_len(cap) {
        Ok(false) => return (Ok(()), buf),
        Err(err) => return (Err(err.into()), buf),
        Ok(true) => {}
      }
      fill_exact(
        buf,
        cap,
        async move |buf, off| self.read_at(buf, off).await,
        |delta| {
          off
            .checked_add(delta as u64)
            .ok_or(BufError::OffsetOverflow { off, delta })
        },
      )
      .await
    }
  }
}

/// Positional draining write loop over [`AsyncWriteAtRent`].
pub trait WriteAtRentExt: AsyncWriteAtRent {
  /// Writes the initialized prefix of `buf` in full starting at `off`.
  ///
  /// The receiver is shared, so a caller may run several positional writes on
  /// one handle at the same time.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::Other`] when the sink accepts no byte, and any
  /// transport failure beside the buffer. An offset sum beyond `u64::MAX`
  /// becomes [`BufError::OffsetOverflow`] with the buffer intact.
  fn write_all_at<'a, B: IoBuf>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<(), B>> + use<'a, Self, B> {
    async move {
      let total = buf.buf_len();
      match transfer_len(total) {
        Ok(false) => return (Ok(()), buf),
        Err(err) => return (Err(err.into()), buf),
        Ok(true) => {}
      }
      drain_exact(
        buf,
        total,
        async move |buf, off| self.write_at(buf, off).await,
        |delta| {
          off
            .checked_add(delta as u64)
            .ok_or(BufError::OffsetOverflow { off, delta })
        },
      )
      .await
    }
  }
}

impl<T: AsyncReadRent + ?Sized> ReadRentExt for T {}

impl<T: AsyncWriteRent + ?Sized> WriteRentExt for T {}

impl<T: AsyncReadAtRent + ?Sized> ReadAtRentExt for T {}

impl<T: AsyncWriteAtRent + ?Sized> WriteAtRentExt for T {}

/// Vector view that hides the first `skip` bytes of its inner vector.
///
/// The adapter owns the inner vector, so a partial write rebuilds the same
/// container without a second allocation and without losing an entry.
struct VecCursor<V> {
  /// Wrapped vector.
  inner: V,
  /// Bytes already accepted from the front.
  skip: usize,
}

/// Drops every entry fully covered by `skip` and trims the first partial one,
/// compacting the live entries to the front.
///
/// Returns the live entry count. A driver must submit exactly this many
/// entries: the return value of [`IoVecBuf::into_raw_vec`], not the wrapped
/// vector's own count, is the authority once a skip hides part of the front.
fn skip_compact(entry_li: &mut [IoSliceRaw], skip: usize) -> usize {
  // Trim the accepted prefix in place: a fully consumed entry becomes empty,
  // and the entry that straddles the boundary advances its pointer.
  let mut rem = skip;
  for entry in entry_li.iter_mut() {
    if rem == 0 {
      break;
    }
    if rem < entry.len {
      // SAFETY: `rem < entry.len`, so the advanced pointer stays inside the
      // readable span the entry describes.
      entry.ptr = unsafe { entry.ptr.add(rem) };
      entry.len -= rem;
      break;
    }
    rem -= entry.len;
    entry.len = 0;
  }
  // Compact every run of live entries to the front with one move per run.
  let mut live = 0usize;
  let mut read = 0usize;
  while read < entry_li.len() {
    let run_start = read;
    while read < entry_li.len() && entry_li[read].len != 0 {
      read += 1;
    }
    let run_len = read - run_start;
    if run_len != 0 {
      if live != run_start {
        entry_li.copy_within(run_start..read, live);
      }
      live += run_len;
    }
    // The entry that ended the run is empty; skip it and scan the next run.
    read += 1;
  }
  live
}

// SAFETY: `into_raw_vec` decomposes the inner vector and compacts the entries
// the skip leaves live to the front of the destination table, so the returned
// count names only live entries; the token keeps every element allocation
// alive, and `from_raw` rebuilds exactly the wrapped vector plus the skip.
unsafe impl<V: IoVecBuf> IoVecBuf for VecCursor<V> {
  type Raw = (V::Raw, usize);

  /// Entry count upper bound of the wrapped vector.
  ///
  /// Skipped entries lower the live count below this bound; the count that
  /// `into_raw_vec` returns is the authority a driver submits.
  #[inline]
  fn vec_len(&self) -> usize {
    self.inner.vec_len()
  }

  #[inline]
  fn total_len(&self) -> usize {
    self.inner.total_len().saturating_sub(self.skip)
  }

  fn into_raw_vec(self, dst_li: &mut [IoSliceRaw]) -> (Self::Raw, usize) {
    let skip = self.skip;
    let inner = self.inner;
    // Nothing is hidden at the front, so the wrapped vector fills the driver
    // table by itself and no compaction or fallback table is needed.
    if skip == 0 {
      let (raw, written) = inner.into_raw_vec(dst_li);
      return ((raw, 0), written);
    }
    if inner.vec_len() <= dst_li.len() {
      // Common path: the driver table holds every entry, so the skip is applied
      // to the entries in place and nothing is allocated.
      let (raw, written) = inner.into_raw_vec(dst_li);
      let live = skip_compact(&mut dst_li[..written], skip);
      ((raw, skip), live)
    } else {
      // Fallback: the driver table is smaller than the vector, so the whole
      // entry table is materialized once, compacted, and the live prefix is
      // handed over up to the driver table's size.
      let vec_len = inner.vec_len();
      let mut table_li = vec![IoSliceRaw::EMPTY; vec_len];
      let (raw, written) = inner.into_raw_vec(&mut table_li);
      let live = skip_compact(&mut table_li[..written], skip);
      let cnt = live.min(dst_li.len());
      dst_li[..cnt].copy_from_slice(&table_li[..cnt]);
      ((raw, skip), cnt)
    }
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    let (raw, skip) = raw;
    Self {
      // SAFETY: the token came from one un-restored split call on the inner
      // vector.
      inner: unsafe { V::from_raw(raw) },
      skip,
    }
  }
}

mod copy;

pub use copy::{copy_managed, copy_managed_pooled};
