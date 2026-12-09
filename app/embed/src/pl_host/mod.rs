//! Live asynchronous PL/pgSQL, trigger and SQL-routine execution host.
//!
//! `EmbedRoutineHost` implements [`anydb_sql_vm::RoutineHostSpi`] directly over
//! the session's live `SqlTxn`, GIN staging, GUC state and transition tables.
//! Every statement binds through the real planner and executes through the
//! regular `sql/exec`, `sql/dml` and `sql/ddl` entry points, so routine, trigger
//! and extension code observes exactly the same access control and transaction
//! semantics as a top-level statement.

mod cursor;
mod eval;
mod host;
mod sp;
mod spi;
mod sql_udf;
mod util;

pub(crate) use cursor::EmbedCursor;
pub(crate) use eval::{EmbedRowEval, RowEvalHost};
pub(crate) use host::{EmbedRoutineHost, HostReq};
pub(crate) use spi::{SpiCache, SpiOutcome};
pub(crate) use sql_udf::{SqlUdfEval, build_udf_def};
pub(crate) use util::{ColumnDesc, SqlOutcome, notice_level, static_sqlstate};
