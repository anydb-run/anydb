//! Protocol-agnostic failures of the per-core network and idle pool layer.

use core::{mem::size_of, result};
use std::io;

use anydb_base::Error as AnydbBaseError;
use hio::{IoError, signal::SignalError};
use hio_buf::BufError;
use hio_tls::TlsError;
use thiserror::Error;

/// Result alias shared by the network layer.
pub type Result<T> = result::Result<T, Error>;

/// One transport or idle-pool failure crossing the network boundary.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
  /// Underlying socket or driver I/O failure.
  #[error(transparent)]
  Io(#[from] io::Error),

  /// TLS handshake or stream failure.
  #[error(transparent)]
  Tls(#[from] TlsError),

  /// Signal watch could not be armed.
  #[error(transparent)]
  Signal(#[from] SignalError),

  /// Stream or session still holds buffered state and cannot dehydrate.
  #[error("connection still has buffered state and cannot dehydrate")]
  IdleWouldBlock,

  /// A TLS certificate or key is missing or empty.
  #[error("TLS certificate or key is missing")]
  TlsMaterial,

  /// The listener or stream is a local socket, not a TCP connection.
  #[error("transport is not TCP")]
  NotTcp,

  /// TLS handshake requested while TLS is not configured.
  #[error("TLS requested but TLS is not configured")]
  TlsUnavailable,

  /// Plaintext connection rejected because TLS is required.
  #[error("TLS is required")]
  TlsRequired,

  /// Startup or handshake timed out.
  #[error("startup negotiation timed out")]
  StartupTimeout,

  /// Idle wait timed out.
  #[error("idle timeout elapsed")]
  IdleTimeout,

  /// Operation cancelled or transport desynchronized.
  #[error("transport cancelled or desynchronized")]
  Cancelled,

  /// Transport or pool reached an inconsistent state.
  #[error("{0}")]
  State(&'static str),
}

const _: () = assert!(size_of::<Error>() <= 96);

impl Error {
  /// Converts a shared engine base error into a network layer error.
  pub(crate) fn from_base(err: anydb_base::Error) -> Self {
    match err {
      AnydbBaseError::Io(err) => Self::Io(err),
      other => Self::Io(io::Error::other(other)),
    }
  }

  /// Standard I/O kind a caller can branch on.
  fn io_kind(&self) -> io::ErrorKind {
    match self {
      Self::Io(err) => err.kind(),
      Self::Tls(_)
      | Self::TlsMaterial
      | Self::TlsUnavailable
      | Self::TlsRequired
      | Self::State(_) => io::ErrorKind::InvalidData,
      Self::Signal(_) => io::ErrorKind::Other,
      Self::NotTcp => io::ErrorKind::InvalidInput,
      Self::IdleTimeout | Self::StartupTimeout => io::ErrorKind::TimedOut,
      Self::Cancelled => io::ErrorKind::Interrupted,
      Self::IdleWouldBlock => io::ErrorKind::WouldBlock,
    }
  }

  /// Static label used when the error crosses into the shared base error type.
  const fn base_label(&self) -> &'static str {
    match self {
      Self::Io(_) => "io",
      Self::Tls(_) => "tls",
      Self::Signal(_) => "signal",
      Self::IdleWouldBlock => "idle buffer",
      Self::TlsMaterial => "tls material",
      Self::NotTcp => "not tcp",
      Self::TlsUnavailable => "tls unavailable",
      Self::TlsRequired => "tls required",
      Self::StartupTimeout => "startup timeout",
      Self::IdleTimeout => "idle timeout",
      Self::Cancelled => "cancelled",
      Self::State(label) => label,
    }
  }
}

impl From<IoError> for Error {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}

impl From<BufError> for Error {
  #[inline]
  fn from(err: BufError) -> Self {
    Self::Io(err.into())
  }
}

impl From<Error> for io::Error {
  fn from(err: Error) -> Self {
    match err {
      Error::Io(err) => err,
      other => {
        let kind = other.io_kind();
        Self::new(kind, other)
      }
    }
  }
}

impl From<Error> for anydb_base::Error {
  fn from(err: Error) -> Self {
    match err {
      Error::Io(err) => Self::Io(err),
      other => Self::Protocol(other.base_label()),
    }
  }
}
