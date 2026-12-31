//! Driver failure classes.
//!
//! Every failure is a field-free value or a raw device status, so the type
//! stays allocation free and usable from interrupt-adjacent code. The type is
//! crate-private: the hook traits report [`hio_trait::IoResult`], and this enum
//! only carries the more specific cause until it is mapped into
//! [`hio_trait::IoError`], which keeps the portable classification and the raw
//! device code.
//!
//! A feature slice that compiles none of the constructors of a class gates the
//! variant out too, so the crate stays warning free under every feature set.

use core::fmt::{self, Formatter, Result as FmtResult};

#[cfg(any(feature = "fs", feature = "net"))]
use hio_trait::IoResult;
use hio_trait::{ErrorKind, IoError};

/// Failure of the bare-metal driver contract.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BareError {
  /// The pre-reserved completion slot table is full.
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  SlotExhausted,
  /// A completion named a key that no live operation owns.
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  StaleKey(u64),
  /// The device reported a negative status.
  #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
  Device(i32),
  /// The board does not implement this operation.
  #[cfg(any(
    feature = "fs",
    feature = "watch",
    feature = "shm",
    feature = "proc",
    feature = "tty",
    feature = "signal"
  ))]
  Unsupported,
  /// A watch handle was closed and can no longer be awaited.
  #[cfg(any(feature = "watch", feature = "signal"))]
  Closed,
  /// A descriptor field cannot be expressed on this board.
  #[cfg(any(feature = "fs", feature = "net"))]
  FieldOverflow,
  /// A caller supplied a value the board cannot accept.
  #[cfg(any(
    feature = "watch",
    feature = "shm",
    feature = "proc",
    feature = "signal"
  ))]
  InvalidInput,
}

impl fmt::Display for BareError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      Self::SlotExhausted => f.write_str("completion slot table is full"),
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      Self::StaleKey(key) => write!(f, "stale completion for key {key}"),
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      Self::Device(code) => write!(f, "device reported status {code}"),
      #[cfg(any(
        feature = "fs",
        feature = "watch",
        feature = "shm",
        feature = "proc",
        feature = "tty",
        feature = "signal"
      ))]
      Self::Unsupported => f.write_str("operation unsupported on this platform"),
      #[cfg(any(feature = "watch", feature = "signal"))]
      Self::Closed => f.write_str("watch handle is closed"),
      #[cfg(any(feature = "fs", feature = "net"))]
      Self::FieldOverflow => f.write_str("descriptor field exceeds the board limit"),
      #[cfg(any(
        feature = "watch",
        feature = "shm",
        feature = "proc",
        feature = "signal"
      ))]
      Self::InvalidInput => f.write_str("invalid bare-driver input"),
    }
  }
}

impl From<BareError> for IoError {
  fn from(err: BareError) -> Self {
    match err {
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      BareError::SlotExhausted => Self::new(ErrorKind::OutOfMemory),
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      BareError::StaleKey(_) => Self::new(ErrorKind::Other),
      #[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
      BareError::Device(code) => Self::from_os(ErrorKind::Other, code.wrapping_neg()),
      #[cfg(any(
        feature = "fs",
        feature = "watch",
        feature = "shm",
        feature = "proc",
        feature = "tty",
        feature = "signal"
      ))]
      BareError::Unsupported => Self::new(ErrorKind::Unsupported),
      #[cfg(any(feature = "watch", feature = "signal"))]
      BareError::Closed => Self::closed(),
      #[cfg(any(feature = "fs", feature = "net"))]
      BareError::FieldOverflow => Self::new(ErrorKind::InvalidInput),
      #[cfg(any(
        feature = "watch",
        feature = "shm",
        feature = "proc",
        feature = "signal"
      ))]
      BareError::InvalidInput => Self::new(ErrorKind::InvalidInput),
    }
  }
}

/// Maps a negative device status to a portable error.
#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
#[inline]
pub(crate) fn device_err(res: i32) -> IoError {
  BareError::Device(res).into()
}

/// Turns a status completion into `Ok(())` or the device error.
#[cfg(any(feature = "fs", feature = "net"))]
#[inline]
pub(crate) fn decode_status(res: i32, _flag: u32) -> IoResult<()> {
  if res < 0 {
    Err(device_err(res))
  } else {
    Ok(())
  }
}
