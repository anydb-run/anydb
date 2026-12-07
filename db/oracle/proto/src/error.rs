use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_oracle_err::Error as OracleError;
use thiserror::Error;

/// Oracle TNS framing failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Native Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Oracle(#[from] OracleError),
  /// The buffer cannot hold a complete packet header.
  #[error("TNS packet header truncated: got {0} bytes")]
  ShortHeader(usize),
  /// The declared packet length cannot cover the header itself.
  #[error("TNS packet length {0} is shorter than the header")]
  BadLength(u16),
  /// The declared payload is longer than the supplied buffer.
  #[error("TNS packet truncated: need {need} bytes, got {got}")]
  TruncatedPacket {
    /// Total packet length implied by the header.
    need: usize,
    /// Bytes actually available.
    got: usize,
  },
  /// The packet type is not one the TNS envelope defines.
  #[error("unknown TNS packet type {0}")]
  BadPacketType(u8),
  /// One packet exceeds the negotiated or absolute ceiling.
  #[error("TNS packet length {len} exceeds the ceiling {max}")]
  PacketTooLarge {
    /// Declared packet length.
    len: usize,
    /// Maximum accepted length.
    max: usize,
  },
  /// The connect descriptor exceeds the pre-allocation ceiling.
  #[error("TNS connect descriptor length {0} exceeds the ceiling")]
  ConnectDataTooLarge(usize),
  /// The connect data offset points inside the fixed handshake header.
  #[error("TNS connect data offset {0} is invalid")]
  BadConnectOffset(u16),
  /// A framed packet contradicts its own length or offset fields.
  #[error("malformed TNS packet: {0}")]
  MalformedPacket(&'static str),
  /// The connect descriptor is not well formed.
  #[error("malformed TNS connect descriptor: {0}")]
  BadDescriptor(&'static str),
  /// A login name is not a valid `user@tenant` form.
  #[error("malformed Oracle login name: {0}")]
  BadLogin(&'static str),
  /// The requested SDU cannot carry a packet header and payload.
  #[error("invalid TNS SDU {0}")]
  BadSdu(usize),
  /// A TTC message type byte is unknown.
  #[error("unknown TTC message type {0}")]
  BadTtcKind(u8),
  /// A TTC length prefix cannot describe its message.
  #[error("malformed TTC length prefix")]
  BadTtcLength,
  /// One TTC message exceeds the absolute ceiling.
  #[error("TTC message length {0} exceeds the ceiling")]
  TtcFrameTooLarge(usize),
  /// A TTC function opcode is unknown.
  #[error("unknown TTC function {0}")]
  BadFunction(u8),
  /// A TTC data type byte is unknown.
  #[error("unknown TTC data type {0}")]
  BadDty(u8),
  /// A TTC error packet carries an invalid SQLSTATE.
  #[error("malformed Oracle SQLSTATE: {0}")]
  BadSqlstate(&'static str),
  /// A text field is not valid UTF-8.
  #[error("invalid UTF-8 in an Oracle wire field")]
  BadUtf8,
  /// The buffer ends before a requested field completes.
  #[error("input truncated: need {need} bytes, got {got}")]
  NeedBytes {
    /// Bytes the current field requires.
    need: usize,
    /// Bytes still available.
    got: usize,
  },
  /// The operating-system entropy source is unavailable.
  #[error("operating-system entropy source unavailable")]
  Entropy,
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Base(err) => err,
      Error::Oracle(err) => match err {
        OracleError::Base(err) => err,
        OracleError::Native { message, .. } => Self::Protocol(message),
      },
      Error::BadLogin(_) => Self::Auth,
      Error::Entropy => Self::Internal("oracle protocol: entropy unavailable"),
      Error::ShortHeader(_)
      | Error::BadLength(_)
      | Error::TruncatedPacket { .. }
      | Error::BadPacketType(_)
      | Error::PacketTooLarge { .. }
      | Error::ConnectDataTooLarge(_)
      | Error::BadConnectOffset(_)
      | Error::MalformedPacket(_)
      | Error::BadDescriptor(_)
      | Error::BadSdu(_)
      | Error::BadTtcKind(_)
      | Error::BadTtcLength
      | Error::TtcFrameTooLarge(_)
      | Error::BadFunction(_)
      | Error::BadDty(_)
      | Error::BadSqlstate(_)
      | Error::BadUtf8
      | Error::NeedBytes { .. } => Self::Protocol("TNS: bad packet"),
    }
  }
}

/// Result alias for TNS framing operations.
pub type Result<T> = CoreResult<T, Error>;
