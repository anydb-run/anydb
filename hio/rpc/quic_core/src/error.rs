//! Failure vocabulary of the encryption-free QUIC transport core.

use core::result::Result as CoreResult;
use std::io::Error as StdIoError;

use hio_trait::IoError;
use thiserror::Error as ThisError;

/// RFC 9000 transport error codes raised by the stack.
pub mod code {
  /// No error; used by a close that carries an application error.
  pub const NO_ERROR: u64 = 0x0;
  /// An internal implementation limit was exceeded.
  pub const INTERNAL_ERROR: u64 = 0x1;
  /// A stream carried more data than its flow-control window allows.
  pub const FLOW_CONTROL_ERROR: u64 = 0x3;
  /// The peer opened more streams than the advertised limit allows.
  pub const STREAM_LIMIT_ERROR: u64 = 0x4;
  /// A frame referenced a stream in the wrong direction or state.
  pub const STREAM_STATE_ERROR: u64 = 0x5;
  /// A retransmission changed the final size of a stream.
  pub const FINAL_SIZE_ERROR: u64 = 0x6;
  /// A transport parameter was malformed or not allowed for the sender.
  pub const TRANSPORT_PARAMETER_ERROR: u64 = 0x8;
  /// A frame was not valid in the packet space it arrived in.
  pub const PROTOCOL_VIOLATION: u64 = 0xa;
  /// An application close that could not be sent before 1-RTT keys existed.
  pub const APPLICATION_ERROR: u64 = 0xc;
  /// The handshake crypto stream exceeded its receive window.
  pub const CRYPTO_BUFFER_EXCEEDED: u64 = 0xd;
  /// The handshake did not complete in time.
  pub const HANDSHAKE_TIMEOUT: u64 = 0x42;
  /// The peer stopped responding.
  pub const IDLE_TIMEOUT: u64 = 0x47;
  /// A packet arrived for a connection that no longer exists.
  pub const STATELESS_RESET: u64 = 0x48;
}

/// Coarse classification of a core transport error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
  /// Operating-system or driver failure.
  Io,
  /// RFC 9000 protocol violation.
  Protocol,
  /// Invalid transport parameter.
  TransportParam,
  /// Endpoint policy rejected the configuration.
  Config,
  /// Handshake crypto receive window exceeded.
  CryptoBuffer,
  /// Stream operation has no data yet.
  Pending,
  /// Peer reset a stream.
  StreamReset,
  /// Peer requested a stream stop.
  StreamStop,
  /// Connection already closed.
  Closed,
  /// Truncated wire data.
  Short,
  /// Endpoint is draining.
  Draining,
  /// Invalid stream state.
  StreamState,
  /// Stream limit reached.
  StreamLimit,
  /// Flow-control window exceeded.
  FlowControl,
  /// Stream final size changed.
  FinalSize,
  /// Packet space has no keys.
  NoKey,
  /// Packet authentication failed.
  Decrypt,
}

impl ErrorKind {
  /// RFC 9000 transport error code this classification raises, when it raises
  /// one.
  ///
  /// The mapping lives here once, so both [`Error`] and the TLS-enabled wrapper
  /// in `hio_quic` report the same code for the same classification.
  #[inline]
  #[must_use]
  pub const fn transport_code(self) -> Option<u64> {
    match self {
      Self::Protocol | Self::Short | Self::Decrypt => Some(code::PROTOCOL_VIOLATION),
      Self::TransportParam => Some(code::TRANSPORT_PARAMETER_ERROR),
      Self::CryptoBuffer => Some(code::CRYPTO_BUFFER_EXCEEDED),
      Self::FlowControl => Some(code::FLOW_CONTROL_ERROR),
      Self::FinalSize => Some(code::FINAL_SIZE_ERROR),
      Self::StreamState => Some(code::STREAM_STATE_ERROR),
      Self::StreamLimit => Some(code::STREAM_LIMIT_ERROR),
      _ => None,
    }
  }
}

/// Core QUIC transport error without TLS crate dependencies.
#[derive(Debug, ThisError)]
pub enum Error {
  /// An operating-system or driver call failed; forwarded unchanged.
  #[error(transparent)]
  Io(#[from] StdIoError),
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

/// Convenience alias shared by the QUIC core layer.
pub type Result<T> = CoreResult<T, Error>;

impl From<IoError> for Error {
  #[inline]
  fn from(err: IoError) -> Self {
    Self::Io(err.into())
  }
}

impl Error {
  /// Classifies this error without inspecting its payload.
  #[inline]
  #[must_use]
  pub const fn kind(&self) -> ErrorKind {
    match self {
      Self::Io(_) => ErrorKind::Io,
      Self::Protocol(_) => ErrorKind::Protocol,
      Self::TransportParam(_) => ErrorKind::TransportParam,
      Self::Config(_) => ErrorKind::Config,
      Self::CryptoBuffer => ErrorKind::CryptoBuffer,
      Self::Pending => ErrorKind::Pending,
      Self::StreamReset(_) => ErrorKind::StreamReset,
      Self::StreamStop(_) => ErrorKind::StreamStop,
      Self::Closed => ErrorKind::Closed,
      Self::Short => ErrorKind::Short,
      Self::Draining => ErrorKind::Draining,
      Self::StreamState => ErrorKind::StreamState,
      Self::StreamLimit => ErrorKind::StreamLimit,
      Self::FlowControl => ErrorKind::FlowControl,
      Self::FinalSize => ErrorKind::FinalSize,
      Self::NoKey => ErrorKind::NoKey,
      Self::Decrypt => ErrorKind::Decrypt,
    }
  }

  /// Clones this error into an owned value with the same classification and payload.
  #[must_use]
  pub fn clone_owned(&self) -> Self {
    match self {
      Self::Io(io) => Self::Io(StdIoError::new(io.kind(), io.to_string())),
      Self::Protocol(msg) => Self::Protocol(msg),
      Self::TransportParam(msg) => Self::TransportParam(msg),
      Self::Config(msg) => Self::Config(msg),
      Self::CryptoBuffer => Self::CryptoBuffer,
      Self::Pending => Self::Pending,
      Self::StreamReset(code) => Self::StreamReset(*code),
      Self::StreamStop(code) => Self::StreamStop(*code),
      Self::Closed => Self::Closed,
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

  /// RFC 9000 transport error code the peer should observe, when there is one.
  #[inline]
  #[must_use]
  pub fn transport_code(&self) -> Option<u64> {
    self.kind().transport_code()
  }
}
