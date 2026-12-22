//! Deterministic in-memory `!Send` mock implementations for `anydb_spi_sql`.

#![forbid(unsafe_code)]

pub mod conformance;
mod dialect;
mod parser;
mod repl;
mod routine;
mod trigger;

pub use dialect::{
  FLAG_BACKTICK, FLAG_CONCAT_SKIP_NULL, FLAG_DDL_IMPLICIT_COMMIT, FLAG_DIV_NULL_WARN,
  FLAG_DML_SATURATE, FLAG_EMPTY_IS_NULL, FLAG_FOLD_PRESERVE, FLAG_FOLD_UPPER,
  FLAG_OVERFLOW_SATURATE, FLAG_TRIGGER_CREATION_ORDER, MockCfgDialect, MockDialect,
};
pub use parser::MockParser;
pub use repl::{MockFrame, MockReplSink, MockReplSource, MockReplTxn, OwnedDdl, OwnedMutation};
pub use routine::{ExecLogEntry, MockRoutineCursor, MockRoutineHost, MockRoutineKind};
pub use trigger::{MockTriggerHost, MockTriggerRule, StmtTriggerRecord};
