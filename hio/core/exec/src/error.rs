//! Failure of one task or of the executor that drives it.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};
#[cfg(feature = "std")]
use std::io;

#[cfg(not(feature = "std"))]
use hio_trait::ErrorKind;
use hio_trait::IoError;

const TXT_CANCELLED: &str = "task cancelled";
const TXT_PANICKED: &str = "task panicked";
const TXT_NO_EXECUTOR: &str = "no executor available";
const TXT_CLOSED: &str = "executor closed";

/// Raw code carrying a task failure inside a [`hio_trait::IoError`].
///
/// A bare build has no boxed error source to downcast, so the executor stores
/// the exact [`ExecError`] in the raw-code field of the portable error and
/// recovers it there.
#[cfg(not(feature = "std"))]
const CODE_CANCELLED: i32 = -1;
#[cfg(not(feature = "std"))]
const CODE_PANICKED: i32 = -2;
#[cfg(not(feature = "std"))]
const CODE_NO_EXECUTOR: i32 = -3;
#[cfg(not(feature = "std"))]
const CODE_CLOSED: i32 = -4;

/// Why a task handle could not produce an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecError {
  /// The task was cancelled before it produced an output.
  Cancelled,
  /// The future panicked while it was polled.
  Panicked,
  /// The handle was not created on, and is not driven by, an executor.
  NoExecutor,
  /// The executor, or the join side of the task, is already closed.
  Closed,
}

impl ExecError {
  /// Raw code that carries this failure through a portable [`IoError`].
  #[cfg(not(feature = "std"))]
  #[inline]
  const fn code(self) -> i32 {
    match self {
      Self::Cancelled => CODE_CANCELLED,
      Self::Panicked => CODE_PANICKED,
      Self::NoExecutor => CODE_NO_EXECUTOR,
      Self::Closed => CODE_CLOSED,
    }
  }

  /// Inverse of [`Self::code`].
  #[cfg(not(feature = "std"))]
  #[inline]
  const fn from_code(code: i32) -> Option<Self> {
    match code {
      CODE_CANCELLED => Some(Self::Cancelled),
      CODE_PANICKED => Some(Self::Panicked),
      CODE_NO_EXECUTOR => Some(Self::NoExecutor),
      CODE_CLOSED => Some(Self::Closed),
      _ => None,
    }
  }
}

impl Display for ExecError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(match self {
      Self::Cancelled => TXT_CANCELLED,
      Self::Panicked => TXT_PANICKED,
      Self::NoExecutor => TXT_NO_EXECUTOR,
      Self::Closed => TXT_CLOSED,
    })
  }
}

impl Error for ExecError {}

#[cfg(feature = "std")]
impl From<ExecError> for io::Error {
  #[inline]
  fn from(err: ExecError) -> Self {
    Self::other(err)
  }
}

#[cfg(feature = "std")]
impl From<ExecError> for IoError {
  #[inline]
  fn from(err: ExecError) -> Self {
    io::Error::from(err).into()
  }
}

#[cfg(not(feature = "std"))]
impl From<ExecError> for IoError {
  #[inline]
  fn from(err: ExecError) -> Self {
    IoError::from_os(ErrorKind::Other, err.code())
  }
}

/// Extracts the task failure carried by an `io::Error`.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn exec_error_of(err: &io::Error) -> Option<ExecError> {
  err.get_ref()?.downcast_ref::<ExecError>().copied()
}

/// Extracts the task failure carried by a portable [`IoError`].
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn exec_error_of(err: &IoError) -> Option<ExecError> {
  err.raw_os_error().and_then(ExecError::from_code)
}
