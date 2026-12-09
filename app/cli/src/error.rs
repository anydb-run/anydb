//! CLI failures.

use core::{fmt, result};
use std::io;

use anydb_net::Error as TransportError;
use anydb_pg_net::Error as NetError;
use anydb_pg_proto::{ProtoError, ScramError};
use hio::tls::TlsError;
use serde_nt::Error as NtError;

/// Result alias shared by the whole command-line tool.
pub type Result<T> = result::Result<T, Error>;

/// One failure crossing the command boundary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// Standard I/O failure.
  #[error(transparent)]
  Io(#[from] io::Error),
  /// Transport, framing or TLS failure.
  #[error(transparent)]
  Net(#[from] NetError),
  /// TLS connector or trust-store failure from the shared network layer.
  #[error(transparent)]
  TlsSetup(#[from] TransportError),
  /// The initial TCP or DNS connection could not be established.
  #[error("connect failed: {0}")]
  Connect(String),
  /// TLS handshake or record failure from the client connector.
  #[error(transparent)]
  Tls(#[from] TlsError),
  /// PostgreSQL wire protocol failure.
  #[error(transparent)]
  Proto(#[from] ProtoError),
  /// SCRAM-SHA-256 authentication failure.
  #[error(transparent)]
  Scram(#[from] ScramError),
  /// NestedText configuration failure.
  #[error(transparent)]
  Config(#[from] NtError),
  /// JSON encoding failure.
  #[error(transparent)]
  Json(#[from] sonic_rs::Error),
  /// Invalid command-line or configuration combination.
  #[error("invalid configuration: {0}")]
  Invalid(String),
  /// Malformed PostgreSQL wire-protocol data.
  #[error("wire protocol: {0}")]
  Wire(String),
  /// Malformed PD HTTP response.
  #[error("HTTP protocol: {0}")]
  HttpProtocol(String),
  /// A keyspace is missing or in an unexpected lifecycle state.
  #[error("keyspace state: {0}")]
  KeyspaceState(String),
  /// The cluster contains an unhealthy store or keyspace.
  #[error("unhealthy cluster: {0}")]
  UnhealthyCluster(String),
  /// Source and target replicas diverged.
  #[error("replication mismatch: {0}")]
  SyncMismatch(String),
  /// A PostgreSQL probe did not answer before its deadline.
  #[error("probe timed out: {0}")]
  ProbeTimeout(String),
  /// The peer closed the stream before `ReadyForQuery`.
  #[error("connection closed before ReadyForQuery")]
  Closed,
  /// The server declined a TLS upgrade that the selected mode requires.
  #[error("server declined the TLS upgrade")]
  TlsDeclined,
  /// A PD HTTP request exceeded its deadline.
  #[error("PD HTTP request timed out")]
  HttpTimeout,
  /// A PD HTTP request returned a non-success status.
  #[error("HTTP {status} from {url}: {body}")]
  Http {
    /// Requested URL.
    url: String,
    /// Numeric response status.
    status: u16,
    /// Response body, truncated by the caller when necessary.
    body: String,
  },
  /// The server rejected a statement.
  #[error("{0}")]
  Server(Box<ServerError>),
}

/// One `ErrorResponse` field set surfaced to the operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
  /// SQLSTATE code.
  pub sqlstate: String,
  /// Severity label.
  pub severity: String,
  /// Primary message.
  pub message: String,
  /// Optional detail line.
  pub detail: Option<String>,
  /// Optional hint line.
  pub hint: Option<String>,
}

impl fmt::Display for ServerError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{} {}: {}", self.severity, self.sqlstate, self.message)?;
    if let Some(detail) = &self.detail {
      write!(f, "\nDETAIL: {detail}")?;
    }
    if let Some(hint) = &self.hint {
      write!(f, "\nHINT: {hint}")?;
    }
    Ok(())
  }
}

impl Error {
  /// Whether the server rejected the request with `42501`.
  #[inline]
  pub fn is_privilege_denied(&self) -> bool {
    matches!(self, Self::Server(error) if error.sqlstate == "42501")
  }

  /// Whether the failure is a `42501` rejection the server left without a hint.
  #[inline]
  pub fn needs_privilege_hint(&self) -> bool {
    matches!(self, Self::Server(error) if error.sqlstate == "42501" && error.hint.is_none())
  }

  /// Builds a server rejection with only the mandatory fields.
  pub fn server(
    sqlstate: impl Into<String>,
    message: impl Into<String>,
    hint: Option<String>,
  ) -> Self {
    Self::Server(Box::new(ServerError {
      sqlstate: sqlstate.into(),
      severity: String::from("ERROR"),
      message: message.into(),
      detail: None,
      hint,
    }))
  }
}
