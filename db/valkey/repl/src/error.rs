//! Inbound protocol and snapshot failures.
use core::result::Result as CoreResult;

use anydb_valkey_proto::Error as RespError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
  #[error(transparent)]
  Resp(#[from] RespError),
  #[error("invalid replication identifier")]
  ReplId,
  #[error("replication offset overflow")]
  OffsetOverflow,
  #[error("corrupt Valkey replication payload")]
  Corrupt,
  #[error("RDB encoding failed: {0}")]
  Rdb(&'static str),
  #[error("replication cancelled")]
  Canceled,
  #[error("replication link failed: {0}")]
  Link(&'static str),
}

pub type Result<T> = CoreResult<T, Error>;
