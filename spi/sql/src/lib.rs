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
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, SqlDialect, TriggerOrder, TxnDdlMode,
};
pub use error::{SqlDiag, SqlErr, SqlResult};
pub use parser::{ParsedStmt, SqlParserSpi, StmtKind};
pub use repl::{
  CdcOrigin, ChangeOp, DdlStatement, LogicalBatch, LogicalMutation, MutationChange, ReplDdlSpi,
  ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
pub use routine::{RoutineCall, RoutineCursorSpi, RoutineHostSpi, RoutineOut};
pub use trigger::{
  DEFAULT_MAX_TRIGGER_DEPTH, TRIGGER_PHASE_CNT, TriggerAction, TriggerEvent, TriggerHost,
  TriggerLevel, TriggerMask, TriggerReplRole, TriggerRowCtx, TriggerTiming,
};
