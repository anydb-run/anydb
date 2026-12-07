use core::result;

use anydb_oracle_err::{Error as OracleError, format_ora_code};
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
  /// A native Oracle diagnostic raised by a built-in package.
  #[error("ORA-{code:05}: {message}")]
  Builtin {
    /// Numeric `ORA` code.
    code: u32,
    /// Diagnostic message without the code prefix.
    message: String,
  },
  /// A trigger tried to assign `:NEW` outside a `BEFORE ... FOR EACH ROW` body.
  #[error("cannot change NEW values for this trigger type")]
  TriggerNewImmutable,
  /// A trigger tried to assign an `:OLD` field.
  #[error("cannot change the value of an OLD reference")]
  TriggerOldImmutable,
  /// A statement-level trigger referenced `:NEW` or `:OLD`.
  #[error("NEW and OLD references are not valid in a statement-level trigger")]
  TriggerRowRefStatement,
  /// A trigger body used a `:NEW`/`:OLD` reference outside a trigger.
  #[error("NEW and OLD references are only valid inside a trigger")]
  TriggerRefOutside,
}

impl Error {
  /// Builds one built-in package diagnostic.
  pub(crate) fn builtin(code: u32, message: impl Into<String>) -> Self {
    Self::Builtin {
      code,
      message: message.into(),
    }
  }

  /// Numeric `ORA` code a client would observe for this failure.
  #[must_use]
  pub fn ora_code(&self) -> String {
    match self {
      Self::Db(err) => err.diag().code.to_owned(),
      Self::InvalidErrorNumber => String::from("ORA-21000"),
      Self::Parse { .. } | Self::Limit { .. } | Self::DepthLimit | Self::DuplicateName(_) => {
        String::from("ORA-06550")
      }
      Self::Unsupported(_) => String::from("ORA-00900"),
      Self::UndefinedName(_) | Self::UndefinedCursor(_) => String::from("ORA-00904"),
      Self::Vm(_) | Self::StateCorrupt(_) | Self::StateTooLarge(_) | Self::StateDatum => {
        String::from("ORA-06502")
      }
      Self::ArgCount { .. } => String::from("ORA-06553"),
      Self::Builtin { code, .. } => format_ora_code(*code),
      Self::TriggerNewImmutable => String::from("ORA-04084"),
      Self::TriggerOldImmutable => String::from("ORA-04085"),
      Self::TriggerRowRefStatement => String::from("ORA-04082"),
      Self::TriggerRefOutside => String::from("ORA-06550"),
    }
  }
}

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
