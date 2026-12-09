//! Protocol-agnostic failures of the per-core network and idle pool layer.

use core::{mem::size_of, result};
use std::io;

use anydb_base::Error as AnydbBaseError;
use hio::{IoError, buf::BufError, signal::SignalError, tls::TlsError};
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

  /// Non-IO engine failure preserved losslessly across the network boundary.
  #[error(transparent)]
  Base(Box<AnydbBaseError>),

  /// Stream or session still holds buffered state and cannot dehydrate.
  #[error("connection still has buffered state and cannot dehydrate")]
  IdleWouldBlock,

  /// A TLS certificate or key is missing or empty.
  #[error("TLS certificate or key is missing")]
  TlsMaterial,

  /// No usable trust anchor is available for a verifying TLS client mode.
  #[error("TLS trust anchors are unavailable: {0}")]
  TlsTrust(String),

  /// The listener or stream is a local socket, not a TCP connection.
  #[error("transport is not TCP")]
  NotTcp,

  /// Transport or pool reached an inconsistent state.
  #[error("{0}")]
  State(&'static str),

  /// A declared frame length cannot hold its own header.
  #[error("frame length {len} is below the header width {min}")]
  FrameLength {
    /// Declared total frame length.
    len: usize,
    /// Smallest total length that can hold the header.
    min: usize,
  },

  /// A declared frame length exceeds the configured ceiling.
  #[error("frame length {len} exceeds the limit {limit}")]
  FrameTooLarge {
    /// Declared total frame length.
    len: usize,
    /// Configured ceiling.
    limit: usize,
  },

  /// The peer closed the transport inside a frame.
  #[error("unexpected end of stream inside a frame")]
  UnexpectedEof,

  /// The configured receive deadline elapsed before a frame arrived.
  #[error("receive deadline elapsed")]
  IdleTimeout,

  /// A cancelled transfer left the stream desynchronized.
  #[error("a cancelled transfer desynchronized the stream")]
  Cancelled,
}

const _: () = assert!(size_of::<Error>() <= 96);

impl Error {
  /// Converts a shared engine base error into a network layer error.
  pub(crate) fn from_base(err: AnydbBaseError) -> Self {
    match err {
      AnydbBaseError::Io(err) => Self::Io(err),
      other => Self::Base(Box::new(other)),
    }
  }

  /// Standard I/O kind a caller can branch on.
  fn io_kind(&self) -> io::ErrorKind {
    match self {
      Self::Io(err) => err.kind(),
      Self::Base(_) => io::ErrorKind::Other,
      Self::Tls(_) | Self::TlsMaterial | Self::TlsTrust(_) | Self::State(_) => {
        io::ErrorKind::InvalidData
      }
      Self::Signal(_) => io::ErrorKind::Other,
      Self::NotTcp => io::ErrorKind::InvalidInput,
      Self::IdleWouldBlock => io::ErrorKind::WouldBlock,
      Self::FrameLength { .. }
      | Self::FrameTooLarge { .. }
      | Self::UnexpectedEof
      | Self::Cancelled => io::ErrorKind::InvalidData,
      Self::IdleTimeout => io::ErrorKind::TimedOut,
    }
  }

  /// Static label used when the error crosses into the shared base error type.
  const fn base_label(&self) -> &'static str {
    match self {
      Self::Io(_) => "io",
      Self::Base(_) => "base",
      Self::Tls(_) => "tls",
      Self::Signal(_) => "signal",
      Self::IdleWouldBlock => "idle buffer",
      Self::TlsMaterial => "tls material",
      Self::TlsTrust(_) => "tls trust",
      Self::NotTcp => "not tcp",
      Self::State(label) => label,
      Self::FrameLength { .. } => "frame length",
      Self::FrameTooLarge { .. } => "frame too large",
      Self::UnexpectedEof => "unexpected eof",
      Self::IdleTimeout => "idle timeout",
      Self::Cancelled => "cancelled transfer",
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

impl From<Error> for AnydbBaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Io(err) => Self::Io(err),
      Error::Base(err) => *err,
      other => Self::Protocol(other.base_label()),
    }
  }
}
