//! Ownership-lending stream contract shared by every byte-oriented layer.
//!
//! A completion-based runtime owns the buffer while the kernel fills or drains
//! it, so a read or write returns the buffer together with the outcome instead
//! of borrowing a slice. [`AsyncReadRent`] and [`AsyncWriteRent`] state that
//! hand-off for a sequential stream, [`AsyncReadRentVec`] and
//! [`AsyncWriteRentVec`] add the optional scatter/gather capability, and
//! [`AsyncReadAtRent`] and
//! [`AsyncWriteAtRent`] state it for a positional file, and
//! [`AsyncReadManaged`] covers the zero-copy case where the transport keeps the
//! bytes in a ring and lends out a read-only window.
//!
//! Every method returns a bare future: no `Send` bound is imposed, because a
//! stream belongs to exactly one core thread. The explicit `use<'a, ..>` list
//! captures the borrow of `self`, so a wrapper can hold `&mut stream` across an
//! `.await` without the compiler demanding a `'static` or `Send` future.
//!
//! Only `&mut T` forwards automatically for the sequential read and write
//! halves, their scatter/gather extensions and the managed window. A transport
//! that is genuinely shareable,
//! such as a socket read half handed out as `&OwnedReadHalf`, implements those
//! methods for its own type directly, so the crate must not pre-empt it with a
//! blanket `&T` implementation. [`AsyncReadAtRent`] is the exception: it takes
//! `&self` by design, so it forwards through both `&T` and `&mut T` and a
//! positional file implements it once for the handle itself.

use core::future::Future;

use crate::{BufResult, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut};

/// Sequential source that reads into an owned buffer.
pub trait AsyncReadRent {
  /// Reads bytes into `buf`.
  ///
  /// On success `Ok(n)` lands in `0..=buf.buf_cap()` bytes produced, and `buf`
  /// comes back holding them as its initialized prefix. `Ok(0)` means the
  /// source reported end of input or that no capacity was offered.
  ///
  /// # Errors
  ///
  /// The error is returned beside the buffer; a failed call produces nothing.
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;
}

/// Sequential sink that writes from an owned buffer.
pub trait AsyncWriteRent {
  /// Writes the initialized prefix of `buf`.
  ///
  /// One call is at most one submission to the transport, so a short count is
  /// normal and never an error. `Ok(0)` means the sink accepts nothing, either
  /// because the buffer was empty or because the peer is gone.
  ///
  /// # Errors
  ///
  /// The error is returned beside the buffer; a failed call writes nothing.
  fn write<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Pushes every buffered byte towards the transport.
  ///
  /// # Errors
  ///
  /// Reports a transport failure that prevented the flush.
  fn flush<'a>(&'a mut self) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Ends the output direction after the buffered bytes are sent.
  ///
  /// # Errors
  ///
  /// Reports a transport failure that prevented the half close.
  fn shutdown<'a>(&'a mut self) -> impl Future<Output = IoResult<()>> + use<'a, Self>;
}

/// Sequential source that can also read into a scattered vector of buffers.
///
/// The capability is separate from [`AsyncReadRent`] because a transport such
/// as a Unix domain stream has no scatter/gather call in its contract, and a
/// caller that writes generic code over vectors must reject such a transport at
/// compile time instead of receiving an error at run time.
pub trait AsyncReadRentVec: AsyncReadRent {
  /// Reads bytes into a scattered vector of buffers.
  ///
  /// Data is placed in order across the elements, matching one
  /// [`AsyncReadRent::read`] call on the concatenated buffers.
  fn read_vec<'a, B: IoVecBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;
}

/// Sequential sink that can also write a scattered vector of buffers.
///
/// Like [`AsyncReadRentVec`], this stays apart from [`AsyncWriteRent`] so a
/// transport without vectored sends is rejected when the vector path is
/// required, not when the payload first tries to leave.
pub trait AsyncWriteRentVec: AsyncWriteRent {
  /// Writes a scattered vector of buffers.
  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;
}

/// Positional source that reads into an owned buffer at an offset.
///
/// The receiver is shared because a positional read does not advance any file
/// cursor, which lets several readers borrow one file handle at once.
pub trait AsyncReadAtRent {
  /// Reads into `buf` starting at byte offset `off`.
  fn read_at<'a, B: IoBufMut>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;
}

/// Positional sink that writes from an owned buffer at an offset.
///
/// The receiver is shared because a positional write names its own offset and
/// never advances a cursor. Backends submit it with an explicit offset
/// (`pwrite`, an overlapped write or a ring entry), so several writes to
/// disjoint spans of one handle may be in flight at the same time.
pub trait AsyncWriteAtRent {
  /// Writes the initialized prefix of `buf` starting at byte offset `off`.
  fn write_at<'a, B: IoBuf>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;
}

/// Source that lends out a read-only window over its internal buffer ring.
///
/// The pair mirrors the standard buffered reader: [`Self::fill_buf`] hands out
/// a window that stays valid until the next call, and [`Self::consume`] retires
/// a prefix of it. A kernel receive ring or a paged buffer pool uses this to
/// avoid copying every byte through a caller-owned buffer.
pub trait AsyncReadManaged {
  /// Returns the window of bytes that are ready to be read.
  ///
  /// An empty window reports end of input. The borrow keeps the window alive,
  /// so the stream cannot be touched again until it is dropped, which is what
  /// makes the zero-copy hand-off sound.
  ///
  /// # Errors
  ///
  /// Reports a transport failure instead of a window.
  fn fill_buf<'a>(&'a mut self) -> impl Future<Output = IoResult<&'a [u8]>> + use<'a, Self>;

  /// Retires `amt` bytes from the front of the last window.
  ///
  /// `amt` must not exceed the length of the window last returned by
  /// [`Self::fill_buf`]. An implementation may clamp or panic when `amt` is
  /// larger, so a caller has to stay within that bound. A caller that consumes
  /// every byte it was offered keeps the window cursor aligned with the ring and
  /// never re-reads a retired byte.
  fn consume(&mut self, amt: usize);
}

impl<'t, T: AsyncReadRent + ?Sized> AsyncReadRent for &'t mut T {
  #[inline]
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::read(&mut **self, buf)
  }
}

impl<'t, T: AsyncReadRentVec + ?Sized> AsyncReadRentVec for &'t mut T {
  #[inline]
  fn read_vec<'a, B: IoVecBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::read_vec(&mut **self, buf)
  }
}

impl<'t, T: AsyncWriteRent + ?Sized> AsyncWriteRent for &'t mut T {
  #[inline]
  fn write<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::write(&mut **self, buf)
  }

  #[inline]
  fn flush<'a>(&'a mut self) -> impl Future<Output = IoResult<()>> + use<'a, 't, T> {
    T::flush(&mut **self)
  }

  #[inline]
  fn shutdown<'a>(&'a mut self) -> impl Future<Output = IoResult<()>> + use<'a, 't, T> {
    T::shutdown(&mut **self)
  }
}

impl<'t, T: AsyncWriteRentVec + ?Sized> AsyncWriteRentVec for &'t mut T {
  #[inline]
  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::write_vec(&mut **self, buf)
  }
}

impl<'t, T: AsyncReadAtRent + ?Sized> AsyncReadAtRent for &'t T {
  #[inline]
  fn read_at<'a, B: IoBufMut>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::read_at(&**self, buf, off)
  }
}

impl<'t, T: AsyncReadAtRent + ?Sized> AsyncReadAtRent for &'t mut T {
  #[inline]
  fn read_at<'a, B: IoBufMut>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::read_at(&**self, buf, off)
  }
}

impl<'t, T: AsyncWriteAtRent + ?Sized> AsyncWriteAtRent for &'t T {
  #[inline]
  fn write_at<'a, B: IoBuf>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::write_at(&**self, buf, off)
  }
}

impl<'t, T: AsyncWriteAtRent + ?Sized> AsyncWriteAtRent for &'t mut T {
  #[inline]
  fn write_at<'a, B: IoBuf>(
    &'a self,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 't, T, B> {
    T::write_at(&**self, buf, off)
  }
}

impl<'t, T: AsyncReadManaged + ?Sized> AsyncReadManaged for &'t mut T {
  #[inline]
  fn fill_buf<'a>(&'a mut self) -> impl Future<Output = IoResult<&'a [u8]>> + use<'a, 't, T> {
    T::fill_buf(&mut **self)
  }

  #[inline]
  fn consume(&mut self, amt: usize) {
    T::consume(&mut **self, amt);
  }
}

/// Stream transport that can tell a caller whether a read would block.
///
/// Used by wrapper streams such as TLS so callers know whether decrypted bytes
/// or unconsumed frames already sit in user space before parking the
/// underlying socket for OS readiness.
pub trait AsyncReadable {
  /// Whether a read would make progress without waiting for the transport.
  fn has_buffered_read(&self) -> bool;

  /// Waits until a read would make progress.
  fn readable<'a>(&'a self) -> impl Future<Output = IoResult<()>> + use<'a, Self>;
}

impl<'t, T: AsyncReadable + ?Sized> AsyncReadable for &'t T {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    T::has_buffered_read(*self)
  }

  #[inline]
  fn readable<'a>(&'a self) -> impl Future<Output = IoResult<()>> + use<'a, 't, T> {
    T::readable(*self)
  }
}

impl<'t, T: AsyncReadable + ?Sized> AsyncReadable for &'t mut T {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    T::has_buffered_read(*self)
  }

  #[inline]
  fn readable<'a>(&'a self) -> impl Future<Output = IoResult<()>> + use<'a, 't, T> {
    T::readable(*self)
  }
}
