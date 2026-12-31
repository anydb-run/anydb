use std::result;

use thiserror::Error;

/// Cron expression parsing and schedule calculation errors.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Error {
  /// Invalid cron expression syntax or out-of-range field.
  #[error("invalid cron expression: {0}")]
  InvalidExpr(Box<str>),
  /// Timezone offset outside `[-43200, 50400]` seconds.
  #[error("invalid timezone offset")]
  InvalidTz,
}

/// Convenience result alias for cron operations.
pub type Result<T> = result::Result<T, Error>;
