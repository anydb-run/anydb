//! Channel error definitions powered by `thiserror`.

use core::fmt::{Debug, Formatter, Result as FmtResult};

use thiserror::Error;

/// Error returned by non-blocking [`crate::BlockTx::try_send`] operations.
#[derive(Clone, Copy, PartialEq, Eq, Error)]
pub enum TrySendErr<T> {
  /// Bounded channel is at capacity, or a concurrent producer won the slot
  /// before this single-probe attempt claimed it.
  #[error("channel is full")]
  Full(T),
  /// All receivers have been dropped and the channel is closed.
  #[error("channel is closed")]
  Closed(T),
}

impl<T> Debug for TrySendErr<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Full(_) => f.write_str("TrySendErr::Full(..)"),
      Self::Closed(_) => f.write_str("TrySendErr::Closed(..)"),
    }
  }
}

impl<T> TrySendErr<T> {
  /// Recovers the rejected message payload.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Full(val) | Self::Closed(val) => val,
    }
  }

  /// Returns `true` if the send failed only because the queue was full.
  #[inline]
  pub const fn is_full(&self) -> bool {
    matches!(self, Self::Full(_))
  }

  /// Returns `true` if all receivers have closed.
  #[inline]
  pub const fn is_closed(&self) -> bool {
    matches!(self, Self::Closed(_))
  }
}

/// Error returned when sending fails because all receivers have closed.
#[derive(Clone, Copy, PartialEq, Eq, Error)]
#[error("channel is closed")]
pub struct SendErr<T>(pub T);

impl<T> SendErr<T> {
  /// Recovers the unsent message payload.
  #[inline]
  pub fn into_inner(self) -> T {
    self.0
  }
}

// Payload types need no `Debug` bound: the message text alone identifies the failure.
impl<T> Debug for SendErr<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("SendErr(..)")
  }
}

/// Error returned by deadline-bounded [`crate::BlockTx::send_timeout`] and async timeout sends.
#[derive(Clone, Copy, PartialEq, Eq, Error)]
pub enum SendTimeoutErr<T> {
  /// The timeout elapsed before capacity became available.
  #[error("channel send timed out")]
  Timeout(T),
  /// All receivers have been dropped and the channel is closed.
  #[error("channel is closed")]
  Closed(T),
}

impl<T> Debug for SendTimeoutErr<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Timeout(_) => f.write_str("SendTimeoutErr::Timeout(..)"),
      Self::Closed(_) => f.write_str("SendTimeoutErr::Closed(..)"),
    }
  }
}

impl<T> SendTimeoutErr<T> {
  /// Recovers the unsent message payload.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Timeout(val) | Self::Closed(val) => val,
    }
  }

  /// Returns `true` if the operation stopped due to timeout expiry.
  #[inline]
  pub const fn is_timeout(&self) -> bool {
    matches!(self, Self::Timeout(_))
  }

  /// Returns `true` if all receivers have closed.
  #[inline]
  pub const fn is_closed(&self) -> bool {
    matches!(self, Self::Closed(_))
  }
}

/// Error returned by sink-style [`crate::AsyncSink::poll_send`].
#[derive(Clone, Copy, PartialEq, Eq, Error)]
pub enum SinkErr<T> {
  /// The sink was polled while idle without an item, so no send could start.
  #[error("async sink polled without an item while idle")]
  Idle,
  /// A send was already in flight, so the newly supplied item was rejected and
  /// handed back instead of being dropped.
  #[error("async sink already has a send in flight")]
  Busy(T),
  /// All receivers have been dropped; the payload is returned unsent.
  #[error("channel is closed")]
  Closed(T),
}

impl<T> SinkErr<T> {
  /// Recovers the rejected or unsent message payload, or `None` for the idle case.
  #[inline]
  pub fn into_inner(self) -> Option<T> {
    match self {
      Self::Idle => None,
      Self::Busy(val) | Self::Closed(val) => Some(val),
    }
  }

  /// Returns `true` when the failure only reports an in-flight send.
  #[inline]
  pub const fn is_busy(&self) -> bool {
    matches!(self, Self::Busy(_))
  }
}

// Payload types need no `Debug` bound: the variant alone identifies the failure.
impl<T> Debug for SinkErr<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Idle => f.write_str("SinkErr::Idle"),
      Self::Busy(_) => f.write_str("SinkErr::Busy(..)"),
      Self::Closed(_) => f.write_str("SinkErr::Closed(..)"),
    }
  }
}

/// Error returned by [`crate::BlockRx::recv_timeout`] and async timeout receives.
pub use hio_queue::OneshotRecvTimeoutErr as RecvTimeoutErr;
/// Error returned when receiving fails because the channel is empty and every
/// sender closed.
pub use hio_queue::RecvErr;
/// Error returned by non-blocking [`crate::BlockRx::try_recv`] operations.
pub use hio_queue::TryRecvErr;

/// Why a receiver could not be registered with a selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SelectError {
  /// The receiver is already registered in this selector, or a single-waiter
  /// receiver is already bound to another selector.
  #[error("receiver is already registered with a selector")]
  AlreadySelected,
  /// The selector already holds [`SLOT_CAP`](crate::sel_state::SLOT_CAP) receivers.
  #[error("selector receiver slot capacity exceeded")]
  Full,
}
