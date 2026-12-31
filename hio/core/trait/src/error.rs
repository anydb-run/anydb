//! Zero-allocation error carrier and result aliases shared by every package.
//!
//! `hio_trait` sits at the bottom of the workspace and takes no dependency, so
//! the formatting and conversion impls below are hand written instead of
//! derived with `thiserror`. Higher layers keep using `thiserror` and forward
//! this error transparently.
//!
//! [`IoError`] is a fixed eight-byte value: an [`ErrorKind`] plus the raw
//! operating-system code. It owns no allocation, which lets the whole contract
//! layer compile under `#![no_std]` while still preserving the exact system
//! error code a backend observed.

use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};
#[cfg(feature = "std")]
use std::io::{Error as StdIoError, ErrorKind as StdIoErrorKind};

/// Portable classification of an operating-system failure.
///
/// The set mirrors the stable `StdIoErrorKind` variants a runtime acts
/// on, plus [`ErrorKind::Other`] for anything a backend cannot classify. The
/// discriminants are part of the ABI because [`IoError`] is `#[repr(C)]`;
/// [`ErrorKind::Other`] keeps discriminant 18 and every later kind is appended
/// after it, so previously published values never shift.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
  /// An entity was not found.
  NotFound,
  /// Access to an entity was denied.
  PermissionDenied,
  /// A connection could not be established because nothing listened.
  ConnectionRefused,
  /// A connection was reset by the peer.
  ConnectionReset,
  /// A connection was aborted locally.
  ConnectionAborted,
  /// The socket is not connected.
  NotConnected,
  /// The address is already in use.
  AddrInUse,
  /// The address is not available on this host.
  AddrNotAvailable,
  /// A write reached a closed pipe or socket.
  BrokenPipe,
  /// The entity already exists.
  AlreadyExists,
  /// The operation would block but the handle is non-blocking.
  WouldBlock,
  /// A caller supplied an invalid input value.
  InvalidInput,
  /// Data was invalid for the operation.
  InvalidData,
  /// The operation timed out.
  TimedOut,
  /// The operation was interrupted by a signal.
  Interrupted,
  /// The operation is not supported by the backend or handle.
  Unsupported,
  /// The input ended before a complete value had been read.
  UnexpectedEof,
  /// Memory allocation failed.
  OutOfMemory,
  /// A failure outside the named classes.
  Other,
  /// A directory removal or replacement found the directory non-empty.
  DirectoryNotEmpty,
  /// The remote host could not be reached.
  HostUnreachable,
  /// The network could not be reached.
  NetworkUnreachable,
  /// A datagram or message exceeded the transport's maximum size.
  MessageTooLong,
  /// The backing filesystem is mounted read-only.
  ReadOnlyFilesystem,
  /// A path component or target is not a directory.
  NotADirectory,
}

impl ErrorKind {
  /// Static English description used by [`Display`].
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::NotFound => "entity not found",
      Self::PermissionDenied => "permission denied",
      Self::ConnectionRefused => "connection refused",
      Self::ConnectionReset => "connection reset",
      Self::ConnectionAborted => "connection aborted",
      Self::NotConnected => "not connected",
      Self::AddrInUse => "address in use",
      Self::AddrNotAvailable => "address not available",
      Self::BrokenPipe => "broken pipe",
      Self::AlreadyExists => "entity already exists",
      Self::WouldBlock => "operation would block",
      Self::InvalidInput => "invalid input",
      Self::InvalidData => "invalid data",
      Self::TimedOut => "timed out",
      Self::Interrupted => "operation interrupted",
      Self::Unsupported => "operation unsupported",
      Self::UnexpectedEof => "unexpected end of file",
      Self::OutOfMemory => "out of memory",
      Self::Other => "operation failed",
      Self::DirectoryNotEmpty => "directory not empty",
      Self::HostUnreachable => "host unreachable",
      Self::NetworkUnreachable => "network unreachable",
      Self::MessageTooLong => "message too long",
      Self::ReadOnlyFilesystem => "read-only filesystem",
      Self::NotADirectory => "not a directory",
    }
  }

  /// Converts a standard error kind into the portable classification.
  #[cfg(feature = "std")]
  #[inline]
  pub const fn from_std(kind: StdIoErrorKind) -> Self {
    use StdIoErrorKind as K;
    match kind {
      K::NotFound => Self::NotFound,
      K::PermissionDenied => Self::PermissionDenied,
      K::ConnectionRefused => Self::ConnectionRefused,
      K::ConnectionReset => Self::ConnectionReset,
      K::ConnectionAborted => Self::ConnectionAborted,
      K::NotConnected => Self::NotConnected,
      K::AddrInUse => Self::AddrInUse,
      K::AddrNotAvailable => Self::AddrNotAvailable,
      K::BrokenPipe => Self::BrokenPipe,
      K::AlreadyExists => Self::AlreadyExists,
      K::WouldBlock => Self::WouldBlock,
      K::InvalidInput => Self::InvalidInput,
      K::InvalidData => Self::InvalidData,
      K::TimedOut => Self::TimedOut,
      K::Interrupted => Self::Interrupted,
      K::Unsupported => Self::Unsupported,
      K::UnexpectedEof => Self::UnexpectedEof,
      K::OutOfMemory => Self::OutOfMemory,
      K::DirectoryNotEmpty => Self::DirectoryNotEmpty,
      K::HostUnreachable => Self::HostUnreachable,
      K::NetworkUnreachable => Self::NetworkUnreachable,
      K::ReadOnlyFilesystem => Self::ReadOnlyFilesystem,
      K::NotADirectory => Self::NotADirectory,
      _ => Self::Other,
    }
  }

  /// Maps the portable classification onto the closest standard error kind.
  #[cfg(feature = "std")]
  #[inline]
  pub const fn to_std(self) -> StdIoErrorKind {
    use StdIoErrorKind as K;
    match self {
      Self::NotFound => K::NotFound,
      Self::PermissionDenied => K::PermissionDenied,
      Self::ConnectionRefused => K::ConnectionRefused,
      Self::ConnectionReset => K::ConnectionReset,
      Self::ConnectionAborted => K::ConnectionAborted,
      Self::NotConnected => K::NotConnected,
      Self::AddrInUse => K::AddrInUse,
      Self::AddrNotAvailable => K::AddrNotAvailable,
      Self::BrokenPipe => K::BrokenPipe,
      Self::AlreadyExists => K::AlreadyExists,
      Self::WouldBlock => K::WouldBlock,
      Self::InvalidInput => K::InvalidInput,
      Self::InvalidData => K::InvalidData,
      Self::TimedOut => K::TimedOut,
      Self::Interrupted => K::Interrupted,
      Self::Unsupported => K::Unsupported,
      Self::UnexpectedEof => K::UnexpectedEof,
      Self::OutOfMemory => K::OutOfMemory,
      Self::Other => K::Other,
      Self::DirectoryNotEmpty => K::DirectoryNotEmpty,
      Self::HostUnreachable => K::HostUnreachable,
      Self::NetworkUnreachable => K::NetworkUnreachable,
      Self::MessageTooLong => K::InvalidInput,
      Self::ReadOnlyFilesystem => K::ReadOnlyFilesystem,
      Self::NotADirectory => K::NotADirectory,
    }
  }
}

impl Display for ErrorKind {
  #[inline]
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(self.as_str())
  }
}

/// Compares the portable classification with a standard kind by meaning.
///
/// `ErrorKind::Other` has no finer equivalent, so it equals only
/// [`StdIoErrorKind::Other`]; every other variant matches exactly one kind.
#[cfg(feature = "std")]
impl PartialEq<StdIoErrorKind> for ErrorKind {
  #[inline]
  fn eq(&self, other: &StdIoErrorKind) -> bool {
    self.to_std() == *other
  }
}

#[cfg(feature = "std")]
impl PartialEq<ErrorKind> for StdIoErrorKind {
  #[inline]
  fn eq(&self, other: &ErrorKind) -> bool {
    other.to_std() == *self
  }
}

/// Builds the error reported when a handle is used through a loop that did not
/// open it.
///
/// The text names the owning component at the call site; [`IoError`] itself
/// keeps only the kind and the OS code.
#[inline]
pub const fn foreign_handle(txt: &'static str) -> IoError {
  IoError::invalid_input(txt)
}

/// Failure of one operating-system call, carried without an allocation.
///
/// The layout is exactly eight bytes: a one-byte [`ErrorKind`], three bytes of
/// padding and the 32-bit raw code reported by the kernel. A zero `os_code`
/// means the failure has no system code, which is what [`IoError::new`]
/// produces.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IoError {
  kind: ErrorKind,
  os_code: i32,
}

crate::assert_size!(IoError, 8);

/// Raw system code of a closed-handle failure on this platform.
///
/// POSIX uses `EBADF` and Windows reports `ERROR_INVALID_HANDLE`; both values
/// belong to the stable platform ABI, so the contract layer spells them instead
/// of depending on a platform crate. A bare target has no system codes, so it
/// uses a non-zero sentinel: a zero code is what every kind-only `Other` error
/// carries, and reusing it would report those as closed handles.
#[cfg(unix)]
const CLOSED_OS_CODE: i32 = 9;
#[cfg(windows)]
const CLOSED_OS_CODE: i32 = 6;
#[cfg(not(any(unix, windows)))]
const CLOSED_OS_CODE: i32 = i32::MIN;

/// Raw `EMSGSIZE` of the platform ABI.
///
/// The standard library still classifies an oversized datagram as
/// `Uncategorized`, so the portable layer recovers [`ErrorKind::MessageTooLong`]
/// from the stable system code instead. Linux and the BSD family use different
/// numbers, and Windows spells it `WSAEMSGSIZE`.
#[cfg(all(feature = "std", any(target_os = "linux", target_os = "android")))]
const MESSAGE_TOO_LONG_OS_CODE: i32 = 90;
#[cfg(all(
  feature = "std",
  any(
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly",
    target_os = "solaris",
    target_os = "illumos",
  ),
))]
const MESSAGE_TOO_LONG_OS_CODE: i32 = 40;
#[cfg(all(feature = "std", windows))]
const MESSAGE_TOO_LONG_OS_CODE: i32 = 10040;
#[cfg(all(
  feature = "std",
  not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly",
    target_os = "solaris",
    target_os = "illumos",
    windows,
  )),
))]
const MESSAGE_TOO_LONG_OS_CODE: i32 = i32::MIN;

impl IoError {
  /// Builds an error with no raw system code.
  #[inline]
  pub const fn new(kind: ErrorKind) -> Self {
    Self { kind, os_code: 0 }
  }

  /// Error reported when an operation names a handle that was already closed.
  ///
  /// Every backend used to spell this failure differently (a raw `EBADF`, an
  /// `InvalidInput` message or a cancellation), so a caller could not classify
  /// it portably. The unified value keeps the platform's closed-handle raw code
  /// and one portable kind.
  #[inline]
  pub const fn closed() -> Self {
    Self::from_os(ErrorKind::Other, CLOSED_OS_CODE)
  }

  /// Error reported when a non-blocking call made no progress.
  #[inline]
  pub const fn would_block() -> Self {
    Self::new(ErrorKind::WouldBlock)
  }

  /// Builds an `InvalidInput` failure for an argument a backend rejected.
  ///
  /// Every backend used to spell this construction out locally, as
  /// `IoError::from(io::Error::new(io::ErrorKind::InvalidInput, txt))`. The
  /// unified constructor keeps the caller's text as compile-time documentation
  /// only: [`IoError`] carries just the kind and the OS code, so no allocation
  /// or copy happens at run time.
  #[inline]
  pub const fn invalid_input(_txt: &'static str) -> Self {
    Self::new(ErrorKind::InvalidInput)
  }

  /// Builds an error that preserves the raw system code.
  #[inline]
  pub const fn from_os(kind: ErrorKind, os_code: i32) -> Self {
    Self { kind, os_code }
  }

  /// Portable classification of this failure.
  #[inline]
  pub const fn kind(&self) -> ErrorKind {
    self.kind
  }

  /// Raw system code reported by the kernel, when there is one.
  #[inline]
  pub const fn raw_os_error(&self) -> Option<i32> {
    if self.os_code == 0 {
      None
    } else {
      Some(self.os_code)
    }
  }

  /// Whether this failure names a handle that was already closed.
  #[inline]
  pub const fn is_closed(&self) -> bool {
    matches!(self.kind, ErrorKind::Other) && self.os_code == CLOSED_OS_CODE
  }
}

impl From<ErrorKind> for IoError {
  #[inline]
  fn from(kind: ErrorKind) -> Self {
    Self::new(kind)
  }
}

/// Builds a kind-only error from a standard kind, keeping call sites that name
/// `std::io::ErrorKind` unchanged.
#[cfg(feature = "std")]
impl From<StdIoErrorKind> for IoError {
  #[inline]
  fn from(kind: StdIoErrorKind) -> Self {
    Self::new(ErrorKind::from_std(kind))
  }
}

impl Display for IoError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(self.kind.as_str())?;
    match self.os_code {
      0 => Ok(()),
      code => write!(f, " (os error {code})"),
    }
  }
}

impl Error for IoError {}

#[cfg(feature = "std")]
impl From<StdIoError> for IoError {
  #[inline]
  fn from(err: StdIoError) -> Self {
    match err.raw_os_error() {
      Some(code) if code == MESSAGE_TOO_LONG_OS_CODE => {
        Self::from_os(ErrorKind::MessageTooLong, code)
      }
      Some(code) => Self::from_os(ErrorKind::from_std(err.kind()), code),
      None => Self::new(ErrorKind::from_std(err.kind())),
    }
  }
}

#[cfg(feature = "std")]
impl From<IoError> for StdIoError {
  #[inline]
  fn from(err: IoError) -> Self {
    // A raw code round-trips the exact system failure; without one the kind
    // maps to the closest standard class and the static text keeps the message
    // allocation free on the way in.
    match err.raw_os_error() {
      Some(code) => Self::from_raw_os_error(code),
      None => Self::new(err.kind.to_std(), err.kind.as_str()),
    }
  }
}

/// Completion result that always hands the buffer back.
///
/// An asynchronous operation owns its buffer while the system call is in
/// flight, so even a failed call has to return it. The pair keeps the two
/// halves together and lets a caller destructure them with `let (res, buf)`.
pub type BufResult<T, B> = (IoResult<T>, B);

/// Result whose failure carries the allocation-free [`IoError`].
pub type IoResult<T> = Result<T, IoError>;
