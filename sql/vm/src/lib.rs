//! Shared procedural control-flow and exception machinery for PL/pgSQL,
//! MariaDB PSM and Oracle PL/SQL.
//!
//! The crate owns the pieces that every procedural dialect needs but that do
//! not touch storage: lexical variable frames, forward-only cursors, labelled
//! loops, `EXIT` / `CONTINUE` / `RETURN` control flow, subtransaction
//! savepoints and `EXCEPTION` handler dispatch. SQL execution and transaction
//! side effects stay behind the `!Send` RPITIT [`RoutineHostSpi`], so this
//! crate has no dependency on `db/*` or `pg/*`.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod diagnostic;
mod error;
mod expr;
mod host;
mod scope;
mod stmt;
mod vm;

pub use diagnostic::{Diagnostic, ExceptionWhen, SqlClass, SqlState, is_fatal};
pub use error::{Error, Result};
pub use expr::{
  ArithOp, CaseWhen, CompareOp, EvalPolicy, HostExpr, HostOp, LogicalOp, RoutineExpr,
  TriggerEventKind, TruthValue,
};
pub use host::{RoutineCursorSpi, RoutineHostSpi};
pub use scope::{RecordValue, RoutinePlace, VarScope, VarSlot, VarValue};
pub use stmt::{
  AssignStmt, DeclareStmt, DiagField, ExceptionHandler, ExecuteStmt, FetchCursorStmt, ForStmt,
  GetDiagStmt, HandlerKind, HostOpStmt, IfBranch, IfStmt, LoopStmt, OpenCursorStmt, RaiseFormat,
  RaiseLevel, RaiseOption, RaiseStmt, RepeatStmt, ReturnNextStmt, ReturnQueryStmt,
  ReturnRecordStmt, RoutineBlock, RoutineStmt, SqlSource, TriggerImage, VarKind, WhileStmt,
};
pub use vm::{
  CallCfg, DEFAULT_INSTRUCTION_BUDGET, DEFAULT_MAX_CALL_DEPTH, DEFAULT_MAX_FRAME_DEPTH,
  DEFAULT_MAX_OUTPUT_ROW, RoutineOutput, RoutineVm,
};
