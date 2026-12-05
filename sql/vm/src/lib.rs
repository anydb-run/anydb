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
pub use expr::{ArithOp, CompareOp, EvalPolicy, LogicalOp, RoutineExpr};
pub use host::{RoutineCursorSpi, RoutineHostSpi};
pub use scope::{VarScope, VarSlot};
pub use stmt::{
  DeclareStmt, ExceptionHandler, ForStmt, HandlerKind, IfBranch, RoutineBlock, RoutineStmt,
};
pub use vm::RoutineVm;
