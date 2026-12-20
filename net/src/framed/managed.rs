//! Deferred-consumption helpers over a transport's managed receive window.

use hio::buf::{AsyncReadRent, AsyncWriteRentVec};

use super::{
  FrameCodec, FrameHead, FramedStream, TransferGuard,
  codec::validate_head,
};
use crate::{error::Result, stream::ManagedFrameRead};

/// Next step decided after inspecting the pending managed receive slice.
pub(super) enum ManagedStep {
  /// No unread bytes remain in the managed receive window.
  Empty,
  /// A partial frame is buffered and must spill into the staging buffer.
  Spill,
  /// A complete frame is available inside the managed receive window.
  Ready(FrameHead),
}

impl<S: AsyncReadRent + AsyncWriteRentVec + ManagedFrameRead, C: FrameCodec> FramedStream<S, C> {
  /// Unconsumed bytes currently parked in the transport's managed window.
  #[inline]
  pub(super) fn managed_slice(&self) -> &[u8] {
    let raw = self.io.managed_buffered_slice();
    if self.managed_consumed < raw.len() {
      &raw[self.managed_consumed..]
    } else {
      &[]
    }
  }

  /// Retires any deferred consumption on the transport's managed window.
  #[inline]
  pub(super) fn flush_managed(&mut self) {
    let amt = self.managed_consumed;
    if amt > 0 {
      self.managed_consumed = 0;
      self.io.consume_managed(amt);
    }
  }

  /// Copies any unread managed window bytes into `rbuf` and retires the window.
  pub(super) fn spill_managed(&mut self) {
    let total = self.io.managed_buffered_slice().len();
    let avail = total.saturating_sub(self.managed_consumed);
    if avail > 0 {
      self.reserve_exact(avail);
      if let Some(rbuf) = self.rbuf.as_mut() {
        let raw = self.io.managed_buffered_slice();
        rbuf.push(&raw[self.managed_consumed..]);
      }
      self.managed_consumed = total;
    }
    self.flush_managed();
  }

  /// Decides whether the pending managed slice holds a complete frame.
  pub(super) fn next_managed_step(&self) -> Result<ManagedStep> {
    let avail = self.managed_slice();
    if avail.is_empty() {
      return Ok(ManagedStep::Empty);
    }
    if avail.len() < C::HEAD_LEN {
      return Ok(ManagedStep::Spill);
    }
    let head = validate_head(
      C::parse(&avail[..C::HEAD_LEN], self.cfg.max_frame)?,
      C::HEAD_LEN,
      self.cfg.max_frame,
    )?;
    if avail.len() >= head.total {
      Ok(ManagedStep::Ready(head))
    } else {
      Ok(ManagedStep::Spill)
    }
  }

  /// Fills the transport's managed receive window and returns its unread bytes.
  pub(super) async fn fill_managed(&mut self) -> Result<usize> {
    let poisoned = &self.poisoned;
    let res = {
      let mut guard = TransferGuard {
        poisoned,
        done: false,
      };
      let out = self.io.fill_managed_buf().await;
      guard.done = true;
      out
    };
    match res {
      Ok(Some(slice)) => Ok(slice.len()),
      Ok(None) => Ok(0),
      Err(err) => {
        self.poisoned.set(true);
        Err(err.into())
      }
    }
  }
}
