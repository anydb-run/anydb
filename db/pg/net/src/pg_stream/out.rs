//! Direct backend-message encoding into the pooled write segment.
//!
//! The encoder writes a message straight into the shared framed channel's tail
//! block and patches each length field in place, so an outbound response is
//! never staged in a scratch vector first.

use anydb_pg_proto::{BeMessage, WireBuf, encode_flat_data_row};
use hio_conn::{ManagedFrameRead, RecvBuf};
use hio_trait::{AsyncReadRent, AsyncWriteRentVec};

use super::{AUTH_TAG, Error, LEN_FIELD_LEN, PgStream, Result};

/// Writable view of one pending write segment.
///
/// On the single-pass fast path (`limit < usize::MAX`), writes that would cross
/// `limit` stop touching `buf` and set `overflow` while keeping `len` exact, so
/// [`RecvBuf::Pooled`] never promotes to [`RecvBuf::Heap`].
struct FrameSink<'a> {
  /// Tail segment borrowed from the shared channel.
  buf: &'a mut RecvBuf,
  /// Byte ceiling (`buf.cap()` on fast path, `usize::MAX` after reserve).
  limit: usize,
  /// Logical byte offset tracked across frame writes.
  len: usize,
  /// Set once a write exceeds `limit`.
  overflow: bool,
}

impl WireBuf for FrameSink<'_> {
  #[inline]
  fn len(&self) -> usize {
    self.len
  }

  #[inline]
  fn push(&mut self, value: u8) {
    if !self.overflow {
      if self.len < self.limit {
        self.buf.push(&[value]);
      } else {
        self.overflow = true;
      }
    }
    self.len = self.len.saturating_add(1);
  }

  #[inline]
  fn extend_from_slice(&mut self, src: &[u8]) {
    let next = self.len.saturating_add(src.len());
    if !self.overflow {
      if next <= self.limit {
        self.buf.push(src);
      } else {
        self.overflow = true;
      }
    }
    self.len = next;
  }

  #[inline]
  fn truncate(&mut self, len: usize) {
    self.len = len;
    if len <= self.buf.len() {
      truncate_recv(self.buf, len);
      self.overflow = false;
    }
  }

  #[inline]
  fn patch_u32(&mut self, pos: usize, value: u32) {
    let Some(end) = pos.checked_add(LEN_FIELD_LEN) else {
      return;
    };
    if self.overflow || end > self.buf.len() {
      return;
    }
    let dst = match self.buf {
      RecvBuf::Pooled(buf) => &mut buf.as_mut_slice()[pos..end],
      RecvBuf::Heap(vec) => &mut vec[pos..end],
    };
    dst.copy_from_slice(&value.to_be_bytes());
  }
}

/// Outcome of encoding into the active tail segment.
enum SegmentWrite {
  /// Message fit inside the segment; carries whether `AuthenticationOk` was queued.
  Done(bool),
  /// Segment lacked spare room; carries the exact encoded frame size.
  Overflow(usize),
}

/// Encodes one frame into `buf` without promoting a pooled block when `allow_grow` is false.
fn write_segment_with(
  buf: &mut RecvBuf,
  max: usize,
  allow_grow: bool,
  check_auth_ok: bool,
  encode: impl FnOnce(&mut FrameSink<'_>) -> anydb_pg_proto::Result<()>,
) -> Result<SegmentWrite> {
  let start = buf.len();
  let mut sink = FrameSink {
    limit: if allow_grow { usize::MAX } else { buf.cap() },
    len: start,
    buf,
    overflow: false,
  };
  if let Err(err) = encode(&mut sink) {
    sink.truncate(start);
    return Err(Error::Proto(err));
  }
  let total = sink.len - start;
  if total > max {
    sink.truncate(start);
    return Err(Error::FrameTooLarge(total, max));
  }
  if sink.overflow {
    sink.truncate(start);
    return Ok(SegmentWrite::Overflow(total));
  }
  // Every authentication request shares tag `R`; only an exact 9-byte
  // `AuthenticationOk` (`'R'`, len=8, code=0) ends the password exchange.
  let raw = &sink.buf.as_slice()[start..];
  let auth_ok = check_auth_ok && total == 9 && raw == [AUTH_TAG, 0, 0, 0, 8, 0, 0, 0, 0];
  Ok(SegmentWrite::Done(auth_ok))
}

/// Hides every byte after `len` while keeping the block allocation.
fn truncate_recv(buf: &mut RecvBuf, len: usize) {
  match buf {
    RecvBuf::Pooled(inner) => inner.truncate(len),
    RecvBuf::Heap(vec) => vec.truncate(len),
  }
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead> PgStream<S> {
  /// Encodes one backend message directly into the pending write segment.
  ///
  /// The message writes its tag, a four-byte placeholder and its body in a
  /// single pass straight into the tail pooled block whenever spare capacity
  /// suffices, falling back to segment reservation only across a block
  /// boundary. No scratch vector is involved, so steady-state responses never
  /// scan strings or copy frames twice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_message(&mut self, message: &BeMessage<'_>) -> Result<()> {
    let max = self.cfg().max_frame;
    let auth_ok = match self.tail_mut(0, |buf| {
      write_segment_with(buf, max, false, true, |sink| message.encode(sink))
    })?? {
      SegmentWrite::Done(auth_ok) => auth_ok,
      SegmentWrite::Overflow(need) => {
        match self.tail_mut(need, |buf| {
          write_segment_with(buf, max, true, true, |sink| message.encode(sink))
        })?? {
          SegmentWrite::Done(auth_ok) => auth_ok,
          SegmentWrite::Overflow(actual) => return Err(Error::FrameTooLarge(actual, max)),
        }
      }
    };
    if auth_ok {
      self.mark_authenticated();
    }
    Ok(())
  }

  /// Encodes one flat-buffered `DataRow` frame directly into the pending write segment.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Proto`] when any cell span is invalid.
  pub fn push_flat_data_row(&mut self, flat_buf: &[u8], row_spans: &[(u32, u32)]) -> Result<()> {
    let max = self.cfg().max_frame;
    match self.tail_mut(0, |buf| {
      write_segment_with(buf, max, false, false, |sink| {
        encode_flat_data_row(sink, flat_buf, row_spans)
      })
    })?? {
      SegmentWrite::Done(_) => Ok(()),
      SegmentWrite::Overflow(need) => {
        match self.tail_mut(need, |buf| {
          write_segment_with(buf, max, true, false, |sink| {
            encode_flat_data_row(sink, flat_buf, row_spans)
          })
        })?? {
          SegmentWrite::Done(_) => Ok(()),
          SegmentWrite::Overflow(actual) => Err(Error::FrameTooLarge(actual, max)),
        }
      }
    }
  }
}
