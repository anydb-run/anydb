use core::result;
use std::io::Error as IoError;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_mariadb_err::{Error as MariaDbError, MariaDbDiag};
use anydb_mariadb_parser::ParseError;
use anydb_mariadb_proto::Error as ProtoError;
use anydb_tenant::Error as TenantError;
use thiserror::Error;

use crate::engine::SqlErr;

/// Native errno of `ER_PARSE_ERROR`.
const ER_PARSE_ERROR: u32 = 1064;
/// Native errno of `ER_ACCESS_DENIED_ERROR`.
const ER_ACCESS_DENIED_ERROR: u32 = 1045;
/// Native errno of `ER_TOO_MANY_USER_CONNECTIONS`.
const ER_TOO_MANY_USER_CONNECTIONS: u32 = 1203;
/// Native errno of `ER_CONNECTION_KILLED`.
const ER_CONNECTION_KILLED: u32 = 1927;
/// Native errno of `ER_UNSUPPORTED_EXTENSION`.
const ER_UNSUPPORTED_EXTENSION: u32 = 1112;
/// Native errno of `ER_SERVER_SHUTDOWN`.
const ER_SERVER_SHUTDOWN: u32 = 1053;
/// Native errno of `ER_UNKNOWN_ERROR`.
const ER_UNKNOWN_ERROR: u32 = 1105;

/// MariaDB server-side failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native MariaDB diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] MariaDbError),
  /// Wire codec failure.
  #[error(transparent)]
  Proto(#[from] ProtoError),
  /// SQL parser failure.
  #[error(transparent)]
  Parse(#[from] ParseError),
  /// Tenant control-plane failure.
  #[error(transparent)]
  Tenant(#[from] TenantError),
  /// Shared engine failure.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// Transport failure.
  #[error(transparent)]
  Io(#[from] IoError),
  /// Credential verification failed.
  #[error("authentication failed")]
  Auth,
  /// The peer violated the MariaDB wire contract.
  #[error("protocol: {0}")]
  Protocol(&'static str),
  /// The requested transport or feature is unavailable.
  #[error("unsupported: {0}")]
  Unsupported(&'static str),
  /// A transport still holds buffered input and cannot be parked idle.
  #[error("idle park would block on buffered input")]
  IdleWouldBlock,
  /// Engine-level SQL failure with a rendered diagnostic.
  #[error("{message}")]
  Sql {
    /// Native `errno`.
    code: u16,
    /// Five-character `SQLSTATE`.
    state: &'static str,
    /// Rendered message.
    message: String,
  },
  /// The operation observed a cancellation token.
  #[error("operation canceled")]
  Canceled,
  /// A session deadline elapsed.
  #[error("{0}")]
  Timeout(TimeoutKind),
}

impl Error {
  /// Native MariaDB diagnostic carried by this failure.
  #[must_use]
  pub fn diag(&self) -> MariaDbDiag {
    match self {
      Self::Db(err) => err.diag(),
      Self::Proto(_) | Self::Parse(_) => syntax_diag(),
      Self::Tenant(err) => tenant_diag(err),
      Self::Base(err) => MariaDbDiag::from_error(err),
      Self::Io(_) => MariaDbDiag::new(2013, "HY000", "Lost connection to server during query"),
      Self::Auth => MariaDbDiag::new(
        ER_ACCESS_DENIED_ERROR,
        "28000",
        "Access denied for user (using password: YES)",
      ),
      Self::Protocol(_) => syntax_diag(),
      Self::Unsupported(_) => MariaDbDiag::new(
        ER_UNSUPPORTED_EXTENSION,
        "42000",
        "This version doesn't yet support this feature",
      ),
      Self::IdleWouldBlock => MariaDbDiag::new(
        ER_UNKNOWN_ERROR,
        "HY000",
        "Connection still holds buffered input",
      ),
      Self::Sql {
        code,
        state,
        message,
      } => MariaDbDiag::new(u32::from(*code), state, message.clone()),
      Self::Canceled => MariaDbDiag::new(
        ER_CONNECTION_KILLED,
        "70100",
        "Query execution was interrupted",
      ),
      Self::Timeout(kind) => MariaDbDiag::from_error(&BaseError::Timeout(*kind)),
    }
  }
}

/// Maps one tenant failure onto the wire diagnostic class it belongs to.
fn tenant_diag(err: &TenantError) -> MariaDbDiag {
  match err {
    TenantError::ConnLimitExceeded { .. } => MariaDbDiag::new(
      ER_TOO_MANY_USER_CONNECTIONS,
      "42000",
      "User has already more than 'max_user_connections' active connections",
    ),
    TenantError::TlsRequired { .. } => MariaDbDiag::new(
      ER_ACCESS_DENIED_ERROR,
      "28000",
      "Access denied: TLS is required for this tenant",
    ),
    TenantError::Canceled => MariaDbDiag::new(
      ER_CONNECTION_KILLED,
      "70100",
      "Query execution was interrupted",
    ),
    TenantError::Timeout(kind) => MariaDbDiag::from_error(&BaseError::Timeout(*kind)),
    TenantError::UnknownTenant
    | TenantError::TenantNotResident
    | TenantError::EngineDisabled { .. }
    | TenantError::RoleNotAuthorized
    | TenantError::InvalidDatabaseId => {
      MariaDbDiag::new(ER_ACCESS_DENIED_ERROR, "28000", "Access denied for user")
    }
    _ => MariaDbDiag::new(ER_SERVER_SHUTDOWN, "08S01", "Server is shutting down"),
  }
}

/// Builds the generic syntax diagnostic used for parser and codec failures.
fn syntax_diag() -> MariaDbDiag {
  MariaDbDiag::new(
    ER_PARSE_ERROR,
    "42000",
    "You have an error in your SQL syntax",
  )
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Db(err) => match err {
        MariaDbError::Base(base) => base,
        MariaDbError::Native { .. } => BaseError::Protocol("mariadb native diagnostic"),
      },
      Error::Proto(_) => BaseError::Protocol("mariadb wire codec"),
      Error::Parse(_) => BaseError::Sql("mariadb parse"),
      Error::Tenant(err) => BaseError::from(err),
      Error::Base(err) => err,
      Error::Io(err) => BaseError::Io(err),
      Error::Auth => BaseError::Auth,
      Error::Protocol(text) => BaseError::Protocol(text),
      Error::Unsupported(text) => BaseError::Unsupported(text),
      Error::IdleWouldBlock => BaseError::Protocol("mariadb idle park would block"),
      Error::Sql { .. } => BaseError::Protocol("mariadb sql error"),
      Error::Canceled => BaseError::Canceled,
      Error::Timeout(kind) => BaseError::Timeout(kind),
    }
  }
}

impl From<SqlErr> for Error {
  fn from(err: SqlErr) -> Self {
    Self::Sql {
      code: err.code,
      state: err.state,
      message: err.message,
    }
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
