//! Failures of opening, awaiting and closing a signal watch.

use std::io;

use hio_trait::IoError;

/// Why a signal operation failed.
#[derive(Debug, thiserror::Error)]
pub enum SignalError {
  /// The backend rejected the operation.
  #[error(transparent)]
  Io(#[from] io::Error),
  /// The requested set selects no signal.
  #[error("signal set is empty")]
  EmptySet,
  /// The backend cannot deliver the selection: a strict selection rejects one
  /// missing kind, a supported selection rejects an empty intersection.
  #[error("signal kind is not supported by the backend")]
  Unsupported,
  /// The call ran outside an executor context.
  #[error("no executor is running on this thread")]
  NoRuntime,
}

impl SignalError {
  /// Standard I/O kind that best describes this failure.
  fn io_kind(&self) -> io::ErrorKind {
    match self {
      Self::Io(err) => err.kind(),
      Self::EmptySet => io::ErrorKind::InvalidInput,
      Self::Unsupported => io::ErrorKind::Unsupported,
      Self::NoRuntime => io::ErrorKind::Other,
    }
  }
}

impl From<SignalError> for io::Error {
  fn from(err: SignalError) -> Self {
    match err {
      // A backend error keeps its original payload and kind.
      SignalError::Io(err) => err,
      err => {
        let kind = err.io_kind();
        io::Error::new(kind, err)
      }
    }
  }
}

impl From<IoError> for SignalError {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}

impl From<SignalError> for IoError {
  #[inline]
  fn from(err: SignalError) -> Self {
    io::Error::from(err).into()
  }
}
