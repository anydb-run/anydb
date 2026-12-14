use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

use crate::Gtid;

/// Number of bytes a v4 GTID event body carries before its payload.
pub const GTID_LEN: usize = 12;
/// Native MariaDB code reported when the upstream binlog stream fails.
pub const ER_MASTER_FATAL_ERROR_READING_BINLOG: u32 = 1236;

/// Binlog decoding and subscription failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// Wire codec failure while decoding or encoding a binlog frame.
  #[error(transparent)]
  Proto(#[from] anydb_mariadb_proto::Error),
  /// Socket or framing failure of the upstream connection.
  #[error(transparent)]
  Net(#[from] anydb_net::Error),
  /// The event body is shorter than a GTID position.
  #[error("MariaDB binlog GTID body is shorter than 12 bytes")]
  ShortGtid,
  /// The selected authentication plugin has no client implementation.
  #[error("unsupported MariaDB authentication plugin {0}")]
  UnsupportedAuthPlugin(String),
  /// The master rejected the connection or a session statement.
  #[error("MariaDB server error {code}: {message}")]
  Server {
    /// Native error code.
    code: u16,
    /// Server message.
    message: String,
  },
  /// The master failed while the subscriber set up or read the binlog.
  #[error("ER_MASTER_FATAL_ERROR_READING_BINLOG ({ER_MASTER_FATAL_ERROR_READING_BINLOG}): {0}")]
  MasterFatal(String),
  /// The master answered with a frame this client cannot interpret.
  #[error("unexpected MariaDB replication response: {0}")]
  Protocol(String),
  /// A mandatory master session variable returned no usable value.
  #[error("master did not report {0}")]
  MissingMasterValue(&'static str),
  /// A master session variable carried an unknown value.
  #[error("master reported unknown {name} value {value}")]
  BadMasterValue {
    /// Variable name.
    name: &'static str,
    /// Reported value.
    value: String,
  },
  /// The master asked for a full authentication exchange this client lacks.
  #[error("master requires a full authentication exchange")]
  FullAuthRequired,
  /// The master closed the stream before the requested position.
  #[error("master closed the binlog stream")]
  StreamClosed,
}

/// Decodes a GTID position from the little-endian event body.
///
/// # Errors
///
/// Returns [`Error::ShortGtid`] when fewer than [`GTID_LEN`] bytes exist.
pub fn gtid_of(buf: &[u8]) -> Result<Gtid> {
  gtid_of_with_server_id(buf, 0)
}

/// Decodes a GTID position and attaches the event header `server_id`.
///
/// # Errors
///
/// Returns [`Error::ShortGtid`] when fewer than [`GTID_LEN`] bytes exist.
pub fn gtid_of_with_server_id(buf: &[u8], server_id: u32) -> Result<Gtid> {
  let raw = buf.get(..GTID_LEN).ok_or(Error::ShortGtid)?;
  let mut seq = [0u8; 8];
  seq.copy_from_slice(&raw[..8]);
  let mut domain = [0u8; 4];
  domain.copy_from_slice(&raw[8..]);
  Ok(Gtid {
    domain: u32::from_le_bytes(domain),
    server_id,
    seq: u64::from_le_bytes(seq),
  })
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
