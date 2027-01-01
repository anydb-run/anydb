//! `EXPLAIN` diagnostics with PostgreSQL SQLSTATE codes.
//!
//! PostgreSQL reports an unrecognized option as `42601`, an invalid option
//! value as `22023`, and an unimplemented output format as `0A000`. The
//! constants come from `anydb_base` instead of being duplicated here.

use core::result::Result as CoreResult;

use anydb_base::{
  Error as BaseError, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SYNTAX_ERROR,
  SqlDiag,
};
use anydb_sql_dialect::{DialectDiag, SqlDialect};
use thiserror::Error;

/// `EXPLAIN` failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Error {
  /// An `EXPLAIN` option combination PostgreSQL rejects.
  #[error("EXPLAIN option {option} {reason}")]
  ExplainOption {
    /// Offending option.
    option: String,
    /// Why the option cannot be used.
    reason: &'static str,
  },
  /// An option name PostgreSQL does not recognize.
  #[error("unrecognized EXPLAIN option \"{0}\"")]
  UnknownOption(String),
  /// A `FORMAT` value outside `TEXT`, `JSON`, `XML` and `YAML`.
  #[error("unrecognized value for EXPLAIN option \"format\": \"{0}\"")]
  ExplainFormat(String),
  /// A recognized `FORMAT` this server cannot render yet.
  #[error("EXPLAIN FORMAT {0} is not supported")]
  UnsupportedFormat(String),
  /// A recognized option this build cannot honor.
  #[error("EXPLAIN option {0} is not supported by this build")]
  UnsupportedOption(String),
  /// A `SERIALIZE` mode other than `TEXT` or `BINARY`.
  #[error("unrecognized value for EXPLAIN option \"serialize\": \"{0}\"")]
  SerializeMode(String),
  /// The plan tree is deeper than the renderers may walk on the fixed stack.
  #[error("EXPLAIN plan tree exceeds the depth limit of {limit}")]
  PlanDepthLimit {
    /// Maximum renderer depth.
    limit: usize,
  },
  /// A plan node identifier is outside `PlanRef::node_li`.
  #[error("EXPLAIN plan references invalid node {id}")]
  InvalidPlanNode {
    /// Invalid node identifier.
    id: u32,
  },
  /// A plan reference slice range is outside `PlanRef::plan_ref_li` or inverted.
  #[error("EXPLAIN plan reference range {start}..{end} is invalid for length {len}")]
  InvalidPlanRefRange {
    /// Range start offset.
    start: u32,
    /// Range end offset.
    end: u32,
    /// Length of `plan_ref_li`.
    len: usize,
  },
}

impl Error {
  /// PostgreSQL SQLSTATE carried on the wire.
  pub const fn sqlstate(&self) -> &'static str {
    match self {
      Self::UnknownOption(_) => SQLSTATE_SYNTAX_ERROR,
      Self::ExplainOption { .. } | Self::ExplainFormat(_) | Self::SerializeMode(_) => {
        SQLSTATE_INVALID_PARAMETER_VALUE
      }
      Self::UnsupportedFormat(_) | Self::UnsupportedOption(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
      Self::PlanDepthLimit { .. } => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      Self::InvalidPlanNode { .. } | Self::InvalidPlanRefRange { .. } => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    SqlDiag::new(self.sqlstate(), self.to_string())
  }

  /// Dialect-native diagnostic mapped through `D`'s wire policy.
  pub fn to_diag_for<D: SqlDialect>(&self) -> DialectDiag {
    let base = match self {
      Self::UnsupportedFormat(_) => BaseError::Unsupported("EXPLAIN output format"),
      Self::UnsupportedOption(_) => BaseError::Unsupported("EXPLAIN option"),
      Self::PlanDepthLimit { .. } => BaseError::LimitExceeded("EXPLAIN plan depth"),
      Self::InvalidPlanNode { .. } | Self::InvalidPlanRefRange { .. } => {
        BaseError::Internal("invalid EXPLAIN plan")
      }
      Self::UnknownOption(_) => BaseError::Sql("unrecognized EXPLAIN option"),
      Self::ExplainOption { .. } | Self::ExplainFormat(_) | Self::SerializeMode(_) => {
        BaseError::InvalidParameter("EXPLAIN option")
      }
    };
    D::map_error(&base)
  }
}

/// `EXPLAIN` result.
pub type Result<T> = CoreResult<T, Error>;
