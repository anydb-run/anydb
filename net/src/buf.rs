//! Pool-backed receive and write buffer shared across protocol transports.

use hio::{
  IoError, IoResult,
  buf::{AsyncReadRent, AsyncWriteRent, BufPool, PooledBuf, Slice, WriteRentExt},
};
use hio_buf::IoPair;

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

  /// Appends `src`; the caller guarantees the remaining capacity.
  pub fn push(&mut self, src: &[u8]) {
    match self {
      Self::Pooled(buf) => {
        let at = buf.len();
        buf.open_mut(at, src.len()).copy_from_slice(src);
      }
      Self::Heap(vec) => vec.extend_from_slice(src),
    }
  }

  /// Moves the live bytes starting at `from` to the front and drops the rest.
  ///
  /// The caller guarantees `from <= len`.
  pub fn compact(&mut self, from: usize) {
    let live = self.len() - from;
    match self {
      Self::Pooled(buf) => {
        let len = buf.len();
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
  /// normally costs one syscall.
  pub async fn write_pair_all<S: AsyncWriteRent>(
    first: Self,
    second: Self,
    io: &mut S,
  ) -> (IoResult<()>, Self, Self) {
    match (first, second) {
      (Self::Pooled(a), Self::Pooled(b)) => {
        let (res, _cnt, pair) = io.write_vec_all(IoPair::new(a, b)).await;
        let (a, b) = pair.into_inner();
        (res, Self::Pooled(a), Self::Pooled(b))
      }
      (Self::Heap(a), Self::Heap(b)) => {
        let (res, _cnt, pair) = io.write_vec_all(IoPair::new(a, b)).await;
        let (a, b) = pair.into_inner();
        (res, Self::Heap(a), Self::Heap(b))
      }
      (Self::Pooled(a), Self::Heap(b)) => {
        let (res, _cnt, pair) = io.write_vec_all(IoPair::new(a, b)).await;
        let (a, b) = pair.into_inner();
        (res, Self::Pooled(a), Self::Heap(b))
      }
      (Self::Heap(a), Self::Pooled(b)) => {
        let (res, _cnt, pair) = io.write_vec_all(IoPair::new(a, b)).await;
        let (a, b) = pair.into_inner();
        (res, Self::Heap(a), Self::Pooled(b))
      }
    }
  }

  /// Reads into `start..end` of this buffer and hands ownership back.
  ///
  /// The caller proves the span lies within capacity; an out-of-bounds span
  /// replaces the buffer with an empty one instead of panicking.
  pub async fn read_into<S: AsyncReadRent>(
    self,
    io: &mut S,
    start: usize,
    end: usize,
  ) -> (IoResult<usize>, Self) {
    match self {
      Self::Pooled(inner) => match Slice::new_mut(inner, start, end) {
        Ok(view) => {
          let (res, view) = io.read(view).await;
          (res, Self::Pooled(view.into_inner()))
        }
        Err(_) => (
          Err(IoError::invalid_input("receive window out of bounds")),
          Self::Heap(Vec::new()),
        ),
      },
      Self::Heap(vec) => match Slice::new_mut(vec, start, end) {
        Ok(view) => {
          let (res, view) = io.read(view).await;
          (res, Self::Heap(view.into_inner()))
        }
        Err(_) => (
          Err(IoError::invalid_input("receive window out of bounds")),
          Self::Heap(Vec::new()),
        ),
      },
    }
  }
}
