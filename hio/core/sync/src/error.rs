//! Failures of the non-blocking lock, permit and channel operations.

use core::{
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
};

/// Text shown when a non-blocking acquisition finds the lock taken.
const TXT_WOULD_BLOCK: &str = "lock is already held";
/// Text shown when a semaphore has been closed.
const TXT_CLOSED: &str = "semaphore is closed";
/// Text shown when a semaphore has too few available permits.
const TXT_NO_PERMIT: &str = "no permits available";
/// Text shown when a channel is closed.
const TXT_CHANNEL_CLOSED: &str = "channel closed";
/// Text shown when a gate has been closed.
const TXT_GATE_CLOSED: &str = "gate is closed";
/// Text shown when a watch channel has been closed.
const TXT_WATCH_CLOSED: &str = "watch closed";
/// Text shown when an operation was aborted.
const TXT_ABORTED: &str = "operation aborted";
/// Text shown when a channel has no value yet.
const TXT_CHANNEL_EMPTY: &str = "channel empty";
/// Text shown when a bounded channel buffer is full.
const TXT_CHANNEL_FULL: &str = "channel full";

/// Implements `Display` and `Error` for an error with one fixed message.
macro_rules! fixed_error {
  ($ty:ty, $text:expr) => {
    impl Display for $ty {
      #[inline]
      fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str($text)
      }
    }

    impl Error for $ty {}
  };
}

/// Why a non-blocking lock acquisition failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryLockError {
  /// The lock is currently held in a way that excludes the request.
  WouldBlock,
}

impl Display for TryLockError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::WouldBlock => f.write_str(TXT_WOULD_BLOCK),
    }
  }
}

impl Error for TryLockError {}

/// The semaphore was closed before the request could be satisfied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedError;

fixed_error!(ClosedError, TXT_CLOSED);

/// The [`Gate`](crate::Gate) has been closed and no longer accepts new guards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateClosed;

fixed_error!(GateClosed, TXT_GATE_CLOSED);

/// The [`Watch`](crate::watch::Watch) has been closed and accepts no further updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchClosed;

fixed_error!(WatchClosed, TXT_WATCH_CLOSED);

/// The [`AbortSource`](crate::AbortSource) has requested cooperative cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbortedError;

fixed_error!(AbortedError, TXT_ABORTED);

/// Text shown when a timed permit acquisition expired before permits arrived.
#[cfg(feature = "hio_exec")]
const TXT_TIMED_OUT: &str = "semaphore acquisition timed out";

/// Why a timed permit acquisition failed.
#[cfg(feature = "hio_exec")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireTimeoutError {
  /// The semaphore was closed before enough permits were granted.
  Closed,
  /// The timeout elapsed while waiting for permits.
  TimedOut,
}

#[cfg(feature = "hio_exec")]
impl Display for AcquireTimeoutError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Closed => f.write_str(TXT_CLOSED),
      Self::TimedOut => f.write_str(TXT_TIMED_OUT),
    }
  }
}

#[cfg(feature = "hio_exec")]
impl Error for AcquireTimeoutError {}

#[cfg(feature = "hio_exec")]
impl From<ClosedError> for AcquireTimeoutError {
  #[inline]
  fn from(_: ClosedError) -> Self {
    Self::Closed
  }
}

/// Why a non-blocking permit acquisition failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryAcquireError {
  /// The semaphore is closed and issues no new permits.
  Closed,
  /// Too few permits are available for the request.
  NoPermit,
}

impl Display for TryAcquireError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Closed => f.write_str(TXT_CLOSED),
      Self::NoPermit => f.write_str(TXT_NO_PERMIT),
    }
  }
}

impl Error for TryAcquireError {}

impl From<ClosedError> for TryAcquireError {
  #[inline]
  fn from(_: ClosedError) -> Self {
    Self::Closed
  }
}

/// Why a non-blocking receive failed.
///
/// Reported by the [`mpsc`](crate::mpsc) receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryRecvError {
  /// No value is buffered while the channel is still open.
  Empty,
  /// Every sender is gone, or the receiver was closed.
  Closed,
}

impl Display for TryRecvError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Empty => f.write_str(TXT_CHANNEL_EMPTY),
      Self::Closed => f.write_str(TXT_CHANNEL_CLOSED),
    }
  }
}

impl Error for TryRecvError {}

/// The bounded channel closed before the value could be sent.
///
/// The value is handed back, so a caller that retries elsewhere never loses
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> Display for SendError<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(TXT_CHANNEL_CLOSED)
  }
}

impl<T: Debug> Error for SendError<T> {}

/// Why a non-blocking send failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrySendError<T> {
  /// Every buffer slot is taken, so the value could not be queued.
  Full(T),
  /// The receiver closed and accepts no new value.
  Closed(T),
}

impl<T> TrySendError<T> {
  /// Returns the value that could not be sent.
  #[inline]
  pub fn into_inner(self) -> T {
    match self {
      Self::Full(val) | Self::Closed(val) => val,
    }
  }
}

impl<T> Display for TrySendError<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Full(_) => f.write_str(TXT_CHANNEL_FULL),
      Self::Closed(_) => f.write_str(TXT_CHANNEL_CLOSED),
    }
  }
}

impl<T: Debug> Error for TrySendError<T> {}

impl<T> From<SendError<T>> for TrySendError<T> {
  #[inline]
  fn from(err: SendError<T>) -> Self {
    Self::Closed(err.0)
  }
}
