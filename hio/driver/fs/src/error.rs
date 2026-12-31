//! Failure of a file-system operation.

use core::result::Result as CoreResult;
#[cfg(feature = "std")]
use std::io::{Error as StdIoError, ErrorKind as StdErrorKind};

#[cfg(not(feature = "std"))]
use hio_trait::ErrorKind;
use hio_trait::IoError;
use thiserror::Error as ThisError;

/// Why a file-system operation or a file handle was rejected.
#[derive(Debug, ThisError)]
pub enum FsError {
  /// An operating system call failed; forwarded unchanged.
  #[cfg(feature = "std")]
  #[error(transparent)]
  Io(#[from] StdIoError),
  /// An operating system call failed; forwarded unchanged.
  #[cfg(not(feature = "std"))]
  #[error(transparent)]
  Io(#[from] IoError),
  /// A direct writer was given a sector size the device cannot honour.
  ///
  /// Every unbuffered platform aligns the transfer offset, length and buffer to
  /// the device sector, which is at least [`hio_buf::io_align`]. A larger power
  /// of two is accepted by [`crate::DirectBufWriter`] for a device that reports
  /// one.
  #[error("sector size {0} must be a power of two of at least the direct-I/O alignment")]
  InvalidSectorSize(usize),
  /// A zero-copy transfer joined a file and a socket from different drivers.
  #[error("file and socket belong to different drivers")]
  DriverMismatch,
}

/// Convenience alias shared by the file-system layer.
pub type Result<T> = CoreResult<T, FsError>;

/// Collapses a file-system failure into the closest standard kind.
///
/// The mapping is total, so a caller that only knows the standard trait still
/// receives a meaningful kind while the richer enum stays available inside the
/// crate.
#[cfg(feature = "std")]
impl From<FsError> for StdIoError {
  #[inline]
  fn from(err: FsError) -> Self {
    match err {
      FsError::Io(err) => err,
      FsError::InvalidSectorSize(_) | FsError::DriverMismatch => {
        StdIoError::new(StdErrorKind::InvalidInput, err)
      }
    }
  }
}

impl From<FsError> for IoError {
  #[inline]
  fn from(err: FsError) -> Self {
    #[cfg(feature = "std")]
    {
      StdIoError::from(err).into()
    }
    #[cfg(not(feature = "std"))]
    {
      match err {
        FsError::Io(err) => err,
        FsError::InvalidSectorSize(_) | FsError::DriverMismatch => {
          IoError::new(ErrorKind::InvalidInput)
        }
      }
    }
  }
}

/// Without the standard IO error the `#[from]` derive above already provides
/// the identity conversion, so only the hosted build maps through `StdIoError`.
#[cfg(feature = "std")]
impl From<IoError> for FsError {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}
