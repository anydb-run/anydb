//! Direct backend-message encoding into the pooled write segment.

use anydb_net::RecvBuf;
use anydb_pg_proto::{BeMessage, WireBuf};
use hio::buf::{AsyncReadRent, AsyncWriteRentVec, BufPool};

use super::{AUTH_TAG, Error, LEN_FIELD_LEN, PgStream, Result, StreamCfg, grow::grow_segment};

/// Writable view of one pending write segment.
///
/// The backend encoder writes straight into the pooled block and patches each
/// frame length in place, so an outbound message is never staged in a scratch
/// vector first.
struct FrameSink<'a> {
  /// Tail segment owned by the channel during the encode call.
  buf: &'a mut RecvBuf,
  /// Per-core pool used when the segment must grow.
  pool: &'a BufPool,
  /// Channel tuning that bounds the growth policy.
  cfg: StreamCfg,
}

impl WireBuf for FrameSink<'_> {
  #[inline]
  fn len(&self) -> usize {
    self.buf.len()
  }

  #[inline]
  fn push(&mut self, value: u8) {
    self.extend_from_slice(&[value]);
  }

  fn extend_from_slice(&mut self, src: &[u8]) {
    if self.buf.cap().saturating_sub(self.buf.len()) < src.len() {
      grow_segment(self.buf, self.pool, self.cfg, src.len());
    }
    self.buf.push(src);
  }

  fn truncate(&mut self, len: usize) {
    truncate_recv(self.buf, len);
  }

  fn patch_u32(&mut self, pos: usize, value: u32) {
    let dst = match self.buf {
      RecvBuf::Pooled(buf) => &mut buf.as_mut_slice()[pos..pos + LEN_FIELD_LEN],
      RecvBuf::Heap(vec) => &mut vec[pos..pos + LEN_FIELD_LEN],
    };
    dst.copy_from_slice(&value.to_be_bytes());
  }
}

/// Hides every byte after `len` while keeping the block allocation.
fn truncate_recv(buf: &mut RecvBuf, len: usize) {
  match buf {
    RecvBuf::Pooled(inner) => inner.truncate(len),
    RecvBuf::Heap(vec) => vec.truncate(len),
  }
}

impl<S: AsyncReadRent + AsyncWriteRentVec> PgStream<S> {
  /// Encodes one backend message directly into the pending write segment.
  ///
  /// The message writes its tag, a four-byte placeholder and its body into the
  /// pooled block, then patches the length field in place. No scratch vector is
  /// involved, so a response batch never copies a frame twice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::FrameTooLarge`] when the encoded frame exceeds the
  /// configured ceiling, and [`Error::Cancelled`] after a cancelled transfer.
  pub fn push_message(&mut self, message: &BeMessage<'_>) -> Result<()> {
    self.ensure_live()?;
    // Always append to the tail segment, so a raw frame queued before this
    // message still reaches the peer first. Reserving before the encode mirrors
    // `push_frame`: a full first segment is left intact and the message starts
    // a second one instead of growing and copying every already-encoded frame.
    let need = message.encoded_len().map_err(Error::Proto)?;
    self.reserve_out(need);
    let second = self.wbuf_b.is_some();
    let mut buf = if second {
      self.wbuf_b.take().ok_or(Error::Cancelled)?
    } else {
      self.wbuf.take().ok_or(Error::Cancelled)?
    };
    let start = buf.len();
    let res = {
      let mut sink = FrameSink {
        buf: &mut buf,
        pool: &self.pool,
        cfg: self.cfg,
      };
      message.encode(&mut sink)
    };
    if let Err(err) = res {
      truncate_recv(&mut buf, start);
      self.restore_tail(second, buf);
      return Err(Error::Proto(err));
    }
    let total = buf.len() - start;
    if total > self.cfg.max_frame {
      truncate_recv(&mut buf, start);
      self.restore_tail(second, buf);
      return Err(Error::FrameTooLarge(total, self.cfg.max_frame));
    }
    // Every authentication request shares tag `R`; only `AuthenticationOk`
    // carries the four-byte code zero and ends the password exchange.
    if self.unauth {
      let raw = &buf.as_slice()[start..];
      if raw.first() == Some(&AUTH_TAG) && raw.get(5..9) == Some(&[0, 0, 0, 0]) {
        self.unauth = false;
      }
    }
    self.restore_tail(second, buf);
    Ok(())
  }

  /// Returns the encoded segment to the slot it came from.
  #[inline]
  fn restore_tail(&mut self, second: bool, buf: RecvBuf) {
    if second {
      self.wbuf_b = Some(buf);
    } else {
      self.wbuf = Some(buf);
    }
  }
}
