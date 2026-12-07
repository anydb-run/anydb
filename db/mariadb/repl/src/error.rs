use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

use crate::Gtid;

/// Number of bytes a v4 GTID event body carries before its payload.
pub const GTID_LEN: usize = 12;

/// Binlog decoding failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// The event body is shorter than a GTID position.
  #[error("MariaDB binlog GTID body is shorter than 12 bytes")]
  ShortGtid,
}

/// Decodes a GTID position from the little-endian event body.
///
/// # Errors
///
/// Returns [`Error::ShortGtid`] when fewer than [`GTID_LEN`] bytes exist.
pub fn gtid_of(buf: &[u8]) -> Result<Gtid> {
  let raw = buf.get(..GTID_LEN).ok_or(Error::ShortGtid)?;
  let mut seq = [0u8; 8];
  seq.copy_from_slice(&raw[..8]);
  let mut domain = [0u8; 4];
  domain.copy_from_slice(&raw[8..]);
  Ok(Gtid {
    domain: u32::from_le_bytes(domain),
    seq: u64::from_le_bytes(seq),
  })
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
