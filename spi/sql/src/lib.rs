//! SQL dialect policy, parser, routine host, trigger, and logical replication SPI contracts.
//!
//! All async traits are per-core `!Send` and use RPITIT futures so concrete
//! reactors never pay thread-safety or boxing overhead on the hot path.

#![forbid(unsafe_code)]

mod dialect;
mod error;
mod parser;
mod repl;
mod routine;
mod trigger;

pub use dialect::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, TriggerOrder, TxnDdlMode,
};
pub use error::{
  SQLSTATE_EXTERNAL_FAIL, SQLSTATE_INTERNAL, SQLSTATE_INVALID_CURSOR, SQLSTATE_INVALID_PARAM,
  SQLSTATE_SYNTAX, SQLSTATE_TRIGGER_LIMIT, SQLSTATE_UNDEFINED_FN, SQLSTATE_UNSUPPORTED, SqlDiag,
  SqlErr, SqlResult, SqlState,
};
pub use parser::{ParsedStmt, StmtKind};
pub use repl::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi,
  ReplicaTag,
};
pub use routine::{RoutineCall, RoutineOut};
pub use trigger::{
  DEFAULT_MAX_TRIGGER_DEPTH, TRIGGER_PHASE_CNT, TriggerAction, TriggerEvent, TriggerLevel,
  TriggerMask, TriggerReplRole, TriggerRowCtx, TriggerTiming,
};
