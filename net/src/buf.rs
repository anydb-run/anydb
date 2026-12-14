//! Pool-backed receive and write buffer shared across protocol transports.

use std::io::ErrorKind;

use hio::{
  IoError, IoResult,
  buf::{
    AsyncReadRent, AsyncWriteRent, AsyncWriteRentVec, BufPool, IoBuf, IoPair, PooledBuf, Slice,
    WriteRentExt,
  },
};

/// Buffer that leases blocks from the core buffer pool with heap fallback.
///
/// A pooled block covers normal frame sizes and returns to the pool as soon as
/// the buffer is dropped. Payloads above the largest pool class fall back to a
/// heap vector so the pool ceiling never caps a protocol message.
pub enum RecvBuf {
  /// Block leased from the per-core buffer pool.
  Pooled(PooledBuf),
  /// Heap fallback for payloads larger than every pool class.
  Heap(Vec<u8>),
}

/// Writes two buffers as one vectored submission, falling back to two ordered
/// writes when the transport rejects scatter/gather.
///
/// A Unix domain socket rejects `writev` with [`ErrorKind::Unsupported`]; the
/// fallback keeps such a connection usable instead of poisoning it for the
/// whole response batch. The two buffers are returned untouched in that case.
async fn write_pair_vec<A, B, S>(first: A, second: B, io: &mut S) -> (IoResult<()>, A, B)
where
  A: IoBuf,
  B: IoBuf,
  S: AsyncWriteRentVec,
{
  let (res, _cnt, pair) = io.write_vec_all(IoPair::new(first, second)).await;
  let (first, second) = pair.into_inner();
  match res {
    Err(err) if err.kind() == ErrorKind::Unsupported => {
      let (res, first) = io.write_all(first).await;
      if res.is_err() {
        return (res, first, second);
      }
      let (res, second) = io.write_all(second).await;
      (res, first, second)
    }
    res => (res, first, second),
  }
}

impl RecvBuf {
  /// Allocates a buffer with at least `size` writable bytes.
  pub fn alloc(pool: &BufPool, size: usize) -> Self {
    match pool.alloc_for(size.max(1)) {
      Some(buf) => Self::Pooled(buf),
      None => Self::Heap(Vec::with_capacity(size.max(1))),
    }
  }

  /// Visible initialized byte count.
  #[inline]
  pub fn len(&self) -> usize {
    match self {
      Self::Pooled(buf) => buf.len(),
      Self::Heap(vec) => vec.len(),
    }
  }

  /// Whether no initialized byte is visible.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Writable byte count of the whole block.
  #[inline]
  pub fn cap(&self) -> usize {
    match self {
      Self::Pooled(buf) => buf.cap(),
      Self::Heap(vec) => vec.capacity(),
    }
  }

  /// Visible initialized bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    match self {
      Self::Pooled(buf) => buf.as_slice(),
      Self::Heap(vec) => vec,
    }
  }

  /// Hides every visible byte without releasing the block.
  #[inline]
  pub fn clear(&mut self) {
    match self {
      Self::Pooled(buf) => buf.clear(),
      Self::Heap(vec) => vec.clear(),
    }
  }

  /// Appends `src`, growing the block when the remaining capacity is too small.
  ///
  /// A full pooled block becomes a heap block instead of aborting the process,
  /// so both variants keep the same append contract.
  pub fn push(&mut self, src: &[u8]) {
    match self {
      Self::Pooled(buf) => {
        let at = buf.len();
        if buf.cap() - at < src.len() {
          let mut grown = Vec::with_capacity(at + src.len());
          grown.extend_from_slice(buf.as_slice());
          grown.extend_from_slice(src);
          *self = Self::Heap(grown);
          return;
        }
        buf.open_mut(at, src.len()).copy_from_slice(src);
      }
      Self::Heap(vec) => vec.extend_from_slice(src),
    }
  }

  /// Moves the live bytes starting at `from` to the front and drops the rest.
  pub fn compact(&mut self, from: usize) {
    if from == 0 {
      return;
    }
    let len = self.len();
    if from >= len {
      self.clear();
      return;
    }
    let live = len - from;
    match self {
      Self::Pooled(buf) => {
        buf.as_mut_slice().copy_within(from..len, 0);
        buf.truncate(live);
      }
      Self::Heap(vec) => {
        vec.copy_within(from.., 0);
        vec.truncate(live);
      }
    }
  }

  /// Writes every visible byte of this buffer and hands ownership back.
  pub async fn write_all<S: AsyncWriteRent>(self, io: &mut S) -> (IoResult<()>, Self) {
    match self {
      Self::Pooled(buf) => {
        let (res, buf) = io.write_all(buf).await;
        (res, Self::Pooled(buf))
      }
      Self::Heap(buf) => {
        let (res, buf) = io.write_all(buf).await;
        (res, Self::Heap(buf))
      }
    }
  }

  /// Writes both visible prefixes in one vectored submission and hands both
  /// buffers back.
  ///
  /// A pooled block pairs with a heap fallback, because [`IoPair`] accepts any
  /// two buffer values. The pair reaches the kernel as one `writev` whenever
  /// the sink accepts it whole, so a frame batch split over two segments
  /// normally costs one syscall. A sink without scatter/gather support, such as
  /// a Unix domain socket, falls back to two ordered writes.
  pub async fn write_pair_all<S: AsyncWriteRentVec>(
    first: Self,
    second: Self,
    io: &mut S,
  ) -> (IoResult<()>, Self, Self) {
    match (first, second) {
      (Self::Pooled(a), Self::Pooled(b)) => {
        let (res, a, b) = write_pair_vec(a, b, io).await;
        (res, Self::Pooled(a), Self::Pooled(b))
      }
      (Self::Heap(a), Self::Heap(b)) => {
        let (res, a, b) = write_pair_vec(a, b, io).await;
        (res, Self::Heap(a), Self::Heap(b))
      }
      (Self::Pooled(a), Self::Heap(b)) => {
        let (res, a, b) = write_pair_vec(a, b, io).await;
        (res, Self::Pooled(a), Self::Heap(b))
      }
      (Self::Heap(a), Self::Pooled(b)) => {
        let (res, a, b) = write_pair_vec(a, b, io).await;
        (res, Self::Heap(a), Self::Pooled(b))
      }
    }
  }

  /// Reads into `start..end` of this buffer and hands ownership back.
  ///
  /// The caller proves the span lies within `start <= len`, `start <= end`,
  /// `end <= cap` and the driver's `u32` offset limit. An out-of-bounds span
  /// returns the original buffer unchanged; a slice-construction failure that
  /// contradicts those checks returns an error and an empty heap block.
  pub async fn read_into<S: AsyncReadRent>(
    self,
    io: &mut S,
    start: usize,
    end: usize,
  ) -> (IoResult<usize>, Self) {
    let len = self.len();
    let cap = self.cap();
    if start > len || start > end || end > cap || end > u32::MAX as usize {
      return (
        Err(IoError::invalid_input("receive window out of bounds")),
        self,
      );
    }
    match self {
      Self::Pooled(inner) => {
        let Ok(view) = Slice::new_mut(inner, start, end) else {
          return (
            // The pre-checks above already reject every invalid span, so this
            // branch only guards against a library-side mismatch.
            Err(IoError::invalid_input("invalid receive slice")),
            Self::Heap(Vec::new()),
          );
        };
        let (res, view) = io.read(view).await;
        (res, Self::Pooled(view.into_inner()))
      }
      Self::Heap(vec) => {
        let Ok(view) = Slice::new_mut(vec, start, end) else {
          return (
            // The pre-checks above already reject every invalid span, so this
            // branch only guards against a library-side mismatch.
            Err(IoError::invalid_input("invalid receive slice")),
            Self::Heap(Vec::new()),
          );
        };
        let (res, view) = io.read(view).await;
        (res, Self::Heap(view.into_inner()))
      }
    }
  }
}
