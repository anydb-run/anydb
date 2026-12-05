//! Virtual catalog diagnostics.

use core::result::Result as CoreResult;

/// SQLSTATE for an unknown object.
pub const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// SQLSTATE for an unknown table.
pub const SQLSTATE_UNDEFINED_TABLE: &str = "42P01";
/// SQLSTATE for an unknown database.
pub const SQLSTATE_UNDEFINED_DATABASE: &str = "3D000";
/// SQLSTATE for a privilege violation.
pub const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
/// SQLSTATE for a malformed function call.
pub const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// SQLSTATE for an advisory lock held by another session.
pub const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";

/// Virtual catalog failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
  /// The relation name is not a known system relation.
  #[error("relation {0} does not exist")]
  UnknownRelation(String),
  /// The requested object does not exist inside the caller's scope.
  #[error("object not found: {0}")]
  NotFound(String),
  /// The requested database does not exist.
  #[error("database {0} does not exist")]
  UndefinedDatabase(String),
  /// A caller tried to write a read-only virtual view.
  #[error("cannot modify {0}: virtual system relations are read-only")]
  ReadOnly(String),
  /// A function argument has the wrong count or type.
  #[error("invalid argument for function {function}: {reason}")]
  InvalidArgument {
    /// Function name.
    function: String,
    /// Why the argument list is invalid.
    reason: &'static str,
  },
  /// An advisory lock is already held by another session.
  #[error("advisory lock is not available: {0}")]
  LockNotAvailable(String),
  /// A shared `EXPLAIN` or writer failure.
  #[error(transparent)]
  Gen(#[from] anydb_gen::Error),
  /// A PostgreSQL deparser failure.
  #[error(transparent)]
  PgGen(#[from] anydb_pg_gen::Error),
  /// A catalog model failure.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::UnknownRelation(_) => SQLSTATE_UNDEFINED_TABLE,
      Self::NotFound(_) => SQLSTATE_UNDEFINED_OBJECT,
      Self::UndefinedDatabase(_) => SQLSTATE_UNDEFINED_DATABASE,
      Self::ReadOnly(_) => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::InvalidArgument { .. } => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::LockNotAvailable(_) => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::Gen(err) => err.sqlstate(),
      Self::PgGen(err) => err.sqlstate(),
      Self::Catalog(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
    }
  }
}

/// Virtual catalog result.
pub type Result<T> = CoreResult<T, Error>;
