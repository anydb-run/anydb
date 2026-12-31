//! Failure vocabulary of the TLS-enabled QUIC stack.
//!
//! Wraps [`hio_quic_core::error::Error`] with the `rustls` handshake error.

use core::result::Result as CoreResult;
use std::io::Error as StdIoError;

use hio_cert::CertError;
pub use hio_quic_core::error::{Error as CoreError, ErrorKind as CoreErrorKind, code};
use hio_quic_core::fan_in::AcceptFailure;
use hio_trait::IoError;
use rustls::Error as RustlsError;
use thiserror::Error as ThisError;

/// Why a QUIC operation failed.
#[derive(Debug, ThisError)]
pub enum Error {
  /// An operating-system or driver call failed; forwarded unchanged.
  #[error(transparent)]
  Io(#[from] StdIoError),
  /// The TLS state machine rejected the handshake.
  #[error(transparent)]
  Rustls(#[from] RustlsError),
  /// A peer frame or packet violated RFC 9000.
  #[error("protocol violation: {0}")]
  Protocol(&'static str),
  /// A transport parameter was malformed or not allowed for its sender.
  #[error("transport parameter error: {0}")]
  TransportParam(&'static str),
  /// Endpoint policy is outside the range the stack supports.
  #[error("invalid configuration: {0}")]
  Config(&'static str),
  /// The handshake crypto stream exceeded its receive window.
  #[error("crypto buffer exceeded")]
  CryptoBuffer,
  /// A stream operation has no data yet and may be retried after a wake-up.
  #[error("operation pending")]
  Pending,
  /// The peer reset a stream.
  #[error("stream reset: {0}")]
  StreamReset(u64),
  /// The peer asked for a stream to stop.
  #[error("stream stopped: {0}")]
  StreamStop(u64),
  /// The connection is already closed.
  #[error("connection closed")]
  Closed,
  /// The handshake has not completed, so the connection still carries no streams.
  #[error("connection not established")]
  NotEstablished,
  /// A packet or frame ended before its declared size.
  #[error("truncated wire data")]
  Short,
  /// The connection is draining after a shutdown request.
  #[error("endpoint is draining")]
  Draining,
  /// A stream operation is not allowed in the current state.
  #[error("invalid stream state")]
  StreamState,
  /// No stream slot is available yet.
  #[error("stream limit reached")]
  StreamLimit,
  /// The peer exceeded a flow-control window.
  #[error("flow control limit exceeded")]
  FlowControl,
  /// A retransmission changed the established final size of a stream.
  #[error("stream final size changed")]
  FinalSize,
  /// The connection has no keys for the requested packet space.
  #[error("packet space has no keys")]
  NoKey,
  /// The packet could not be decrypted or authenticated.
  #[error("packet authentication failed")]
  Decrypt,
}

/// Convenience alias shared by the QUIC layer.
pub type Result<T> = CoreResult<T, Error>;

impl AcceptFailure for Error {
  #[inline]
  fn draining() -> Self {
    Self::Draining
  }

  #[inline]
  fn closed() -> Self {
    Self::Closed
  }

  #[inline]
  fn clone_owned(&self) -> Self {
    Error::clone_owned(self)
  }
}

impl From<IoError> for Error {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}

impl From<CertError> for Error {
  fn from(err: CertError) -> Self {
    match err {
      CertError::Rustls(err) => Self::Rustls(err),
      CertError::Io(err) => Self::Io(err),
      CertError::Pem(_) => Self::Config("invalid PEM input"),
      CertError::EmptyChain => Self::Config("empty PEM certificate chain"),
      CertError::MissingKey => Self::Config("invalid PEM private key"),
      CertError::InvalidKey => Self::Config("invalid DER private key"),
      CertError::InvalidValidity => Self::Config("invalid certificate validity"),
      CertError::TrustStore(_) => Self::Config("invalid CA trust store"),
    }
  }
}

impl From<CoreError> for Error {
  #[inline]
  fn from(err: CoreError) -> Self {
    match err {
      CoreError::Io(e) => Self::Io(e),
      CoreError::Protocol(m) => Self::Protocol(m),
      CoreError::TransportParam(m) => Self::TransportParam(m),
      CoreError::Config(m) => Self::Config(m),
      CoreError::CryptoBuffer => Self::CryptoBuffer,
      CoreError::Pending => Self::Pending,
      CoreError::StreamReset(c) => Self::StreamReset(c),
      CoreError::StreamStop(c) => Self::StreamStop(c),
      CoreError::Closed => Self::Closed,
      CoreError::Short => Self::Short,
      CoreError::Draining => Self::Draining,
      CoreError::StreamState => Self::StreamState,
      CoreError::StreamLimit => Self::StreamLimit,
      CoreError::FlowControl => Self::FlowControl,
      CoreError::FinalSize => Self::FinalSize,
      CoreError::NoKey => Self::NoKey,
      CoreError::Decrypt => Self::Decrypt,
    }
  }
}

impl Error {
  /// Maps this error onto the shared core classification, if it has one.
  #[inline]
  #[must_use]
  pub fn core_kind(&self) -> Option<CoreErrorKind> {
    match self {
      Self::Io(_) => Some(CoreErrorKind::Io),
      Self::Rustls(_) => None,
      Self::Protocol(_) => Some(CoreErrorKind::Protocol),
      Self::TransportParam(_) => Some(CoreErrorKind::TransportParam),
      Self::Config(_) => Some(CoreErrorKind::Config),
      Self::CryptoBuffer => Some(CoreErrorKind::CryptoBuffer),
      Self::Pending => Some(CoreErrorKind::Pending),
      Self::StreamReset(_) => Some(CoreErrorKind::StreamReset),
      Self::StreamStop(_) => Some(CoreErrorKind::StreamStop),
      Self::Closed => Some(CoreErrorKind::Closed),
      Self::NotEstablished => None,
      Self::Short => Some(CoreErrorKind::Short),
      Self::Draining => Some(CoreErrorKind::Draining),
      Self::StreamState => Some(CoreErrorKind::StreamState),
      Self::StreamLimit => Some(CoreErrorKind::StreamLimit),
      Self::FlowControl => Some(CoreErrorKind::FlowControl),
      Self::FinalSize => Some(CoreErrorKind::FinalSize),
      Self::NoKey => Some(CoreErrorKind::NoKey),
      Self::Decrypt => Some(CoreErrorKind::Decrypt),
    }
  }

  /// RFC 9000 transport error code the peer should observe, when there is one.
  ///
  /// The classification-to-code mapping lives in [`CoreErrorKind`], so this
  /// wrapper and the core transport never disagree.
  #[inline]
  #[must_use]
  pub fn transport_code(&self) -> Option<u64> {
    self.core_kind().and_then(CoreErrorKind::transport_code)
  }

  /// Clones this error into an owned value with the same classification and message.
  #[must_use]
  pub fn clone_owned(&self) -> Self {
    match self {
      Self::Io(io) => Self::Io(StdIoError::new(io.kind(), io.to_string())),
      Self::Rustls(err) => Self::Rustls(err.clone()),
      Self::Protocol(msg) => Self::Protocol(msg),
      Self::TransportParam(msg) => Self::TransportParam(msg),
      Self::Config(msg) => Self::Config(msg),
      Self::CryptoBuffer => Self::CryptoBuffer,
      Self::Pending => Self::Pending,
      Self::StreamReset(c) => Self::StreamReset(*c),
      Self::StreamStop(c) => Self::StreamStop(*c),
      Self::Closed => Self::Closed,
      Self::NotEstablished => Self::NotEstablished,
      Self::Short => Self::Short,
      Self::Draining => Self::Draining,
      Self::StreamState => Self::StreamState,
      Self::StreamLimit => Self::StreamLimit,
      Self::FlowControl => Self::FlowControl,
      Self::FinalSize => Self::FinalSize,
      Self::NoKey => Self::NoKey,
      Self::Decrypt => Self::Decrypt,
    }
  }
}
