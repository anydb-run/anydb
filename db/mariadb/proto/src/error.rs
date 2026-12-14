//! Errors raised while decoding or encoding MariaDB wire frames.

use core::{result, str::Utf8Error};

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// Failure while decoding or encoding a MariaDB wire frame.
///
/// Every decoder validates lengths before touching a buffer, so a malformed
/// peer can only produce an error, never a panic or an oversized allocation.
#[derive(Debug, Error)]
pub enum Error {
  /// Fewer than four header bytes are available.
  #[error("MariaDB packet is shorter than the four-byte header")]
  ShortHeader,
  /// A payload exceeds the 16 MiB physical packet limit.
  #[error("MariaDB packet payload of {0} bytes exceeds the 16 MiB limit")]
  PayloadTooLarge(usize),
  /// A fixed-width field or payload ended before enough bytes arrived.
  #[error("packet body needs {need} bytes, only {got} remain")]
  Eof {
    /// Required byte count.
    need: usize,
    /// Available byte count.
    got: usize,
  },
  /// A length prefix is not a legal canonical length-encoded value.
  #[error("invalid length-encoded prefix {0:#04x}")]
  BadLength(u8),
  /// A length-encoded integer does not fit the target width.
  #[error("length-encoded integer overflows the target width")]
  LengthOverflow,
  /// A NUL terminated string lacks its terminator or is truncated.
  #[error("unterminated NUL string")]
  MissingNul,
  /// A string payload is not valid UTF-8.
  #[error("invalid UTF-8: {0}")]
  Utf8(#[from] Utf8Error),
  /// A value does not match its declared protocol type or length.
  #[error("invalid {0}")]
  BadValue(&'static str),
  /// A NULL length-encoded value appeared where a value is mandatory.
  #[error("unexpected NULL length-encoded value")]
  UnexpectedNull,
  /// The handshake protocol version is not MySQL / MariaDB 4.1+.
  #[error("unsupported handshake protocol version {0}")]
  UnsupportedProtocol(u8),
  /// A command byte is not part of the MariaDB command set.
  #[error("unknown command byte {0:#04x}")]
  UnknownCommand(u8),
  /// A column or parameter type has no binary value codec.
  #[error("unsupported column type code {0}")]
  UnsupportedType(u8),
  /// The authentication plugin name is not supported.
  #[error("unsupported authentication plugin")]
  UnknownAuthPlugin,
  /// Bytes remain after the last field of a message.
  #[error("{0} trailing bytes in message")]
  Trailing(usize),
  /// A logical message exceeds the reassembly limit.
  #[error("logical message of {0} bytes exceeds the limit")]
  MessageTooLarge(usize),
  /// A continuation packet broke the sequence id chain.
  #[error("packet sequence {got} does not follow {expected}")]
  SequenceMismatch {
    /// Sequence id the previous frame announced.
    expected: u8,
    /// Sequence id found on the wire.
    got: u8,
  },
  /// A frame requires a capability the peer did not negotiate.
  #[error("missing capability {0}")]
  MissingCapability(&'static str),
  /// A binlog event is shorter than its 19-byte common header.
  #[error("binlog event needs 19 header bytes, only {0} arrived")]
  BinlogHeaderTooShort(usize),
  /// A binlog event header size differs from the received frame.
  #[error("binlog event declares {declared} bytes but {got} arrived")]
  BinlogSizeMismatch {
    /// Declared event size.
    declared: usize,
    /// Received byte count.
    got: usize,
  },
  /// A binlog event CRC32 trailer does not match the payload.
  #[error("binlog CRC32 expected {expected:#010x}, got {got:#010x}")]
  ChecksumMismatch {
    /// Declared checksum.
    expected: u32,
    /// Computed checksum.
    got: u32,
  },
  /// A format description event declared an unknown checksum algorithm.
  #[error("unknown binlog checksum algorithm {0}")]
  BadChecksumAlgorithm(u8),
  /// A binlog event type has no codec in this crate.
  #[error("unknown binlog event type {0}")]
  UnknownEvent(u8),
  /// A row event arrived before its table map.
  #[error("row event without a preceding table map event")]
  MissingTableMap,
  /// A command byte is reserved by MariaDB and cannot be decoded.
  #[error("command {0:#04x} is not implemented by MariaDB")]
  CommandUnimplemented(u8),
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
