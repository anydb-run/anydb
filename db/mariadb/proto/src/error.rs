use core::result;

use anydb_mariadb_err::Error as MariaDbError;
use thiserror::Error;

/// Protocol framing failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Fewer than four header bytes are available.
  #[error("MariaDB packet is shorter than the four-byte header")]
  ShortHeader,
  /// A payload exceeds the 16 MiB physical packet limit.
  #[error("MariaDB packet payload of {0} bytes exceeds the 16 MiB limit")]
  PayloadTooLarge(usize),
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
