use core::result;

use anydb_oracle_err::Error as OracleError;
use anydb_sql_vm::Error as VmError;
use thiserror::Error;

/// Oracle PL/SQL front-end failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Native Oracle diagnostic propagated from a lower layer.
  #[error(transparent)]
  Db(#[from] OracleError),
  /// The shared routine VM rejected a lowered program.
  #[error(transparent)]
  Vm(#[from] VmError),
  /// Malformed PL/SQL source at a byte offset.
  #[error("PL/SQL syntax error at byte {offset}: {message}")]
  Parse {
    /// Byte offset of the offending token.
    offset: usize,
    /// Human-readable reason.
    message: String,
  },
  /// The source or token stream exceeds the configured bound.
  #[error("PL/SQL source exceeds the {kind} limit")]
  Limit {
    /// Which bound was exceeded.
    kind: &'static str,
  },
  /// The program nests deeper than [`crate::MAX_PARSE_DEPTH`].
  #[error("PL/SQL nesting exceeds the depth limit")]
  DepthLimit,
  /// The program contains a construct the shared VM cannot express yet.
  #[error("PL/SQL construct is not supported: {0}")]
  Unsupported(&'static str),
  /// One name is declared twice in the same lexical scope.
  #[error("duplicate PL/SQL name `{0}`")]
  DuplicateName(String),
  /// One referenced name has no declaration in scope.
  #[error("undefined PL/SQL name `{0}`")]
  UndefinedName(String),
  /// One referenced cursor has no declaration in scope.
  #[error("undefined PL/SQL cursor `{0}`")]
  UndefinedCursor(String),
  /// `RAISE_APPLICATION_ERROR` received a code outside -20999..=-20000.
  #[error("error number argument to raise_application_error is out of range")]
  InvalidErrorNumber,
  /// Serialized package state is truncated or internally inconsistent.
  #[error("corrupt package state: {0}")]
  StateCorrupt(&'static str),
  /// Serialized package state exceeds a decode bound.
  #[error("package state exceeds the {0} limit")]
  StateTooLarge(&'static str),
  /// A package state carries a datum kind the codec does not encode.
  #[error("package state does not encode this datum kind")]
  StateDatum,
  /// A caller supplied the wrong number of routine arguments.
  #[error("routine expects {want} arguments but received {got}")]
  ArgCount {
    /// Supplied argument count.
    got: usize,
    /// Declared input parameter count.
    want: usize,
  },
}

impl Error {
  /// Numeric `ORA` code a client would observe for this failure.
  #[must_use]
  pub fn ora_code(&self) -> &'static str {
    match self {
      Self::Db(err) => err.diag().code,
      Self::InvalidErrorNumber => "ORA-21000",
      Self::Parse { .. } | Self::Limit { .. } | Self::DepthLimit | Self::DuplicateName(_) => {
        "ORA-06550"
      }
      Self::Unsupported(_) => "ORA-00900",
      Self::UndefinedName(_) | Self::UndefinedCursor(_) => "ORA-00904",
      Self::Vm(_) | Self::StateCorrupt(_) | Self::StateTooLarge(_) | Self::StateDatum => {
        "ORA-06502"
      }
      Self::ArgCount { .. } => "ORA-06553",
    }
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
