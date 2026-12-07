//! Oracle PL/SQL front end.
//!
//! The crate implements a bounded pure-Rust PL/SQL lexer and recursive-descent
//! compiler that lowers anonymous blocks, stored routines, cursors, exception
//! handlers and packages onto the shared async `!Send`
//! [`anydb_sql_vm::RoutineVm`]. Expression semantics come from
//! [`anydb_sql_dialect::OracleDialect`], while session-scoped package variables
//! live in an explicit dehydratable [`PackageState`].
//!
//! Oracle builtins, opaque collections and record fields that the shared VM
//! does not model are delegated through the documented
//! [`anydb_sql_vm::RoutineHostSpi::eval_expr`] seam; markers start with
//! [`EXPR_MARKER`].

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

pub mod builtin;
mod compile;
mod compiler;
mod error;
mod lex;
mod marker;
mod package;
mod plsql;
mod run;
mod state;
pub mod trigger;

pub use compile::{
  CompiledBlock, CompiledRoutine, PackageProgram, Param, ParamMode, Program, RoutineKind, compile,
  compile_block, compile_package, compile_package_body, compile_routine, compile_trigger,
};
pub use compiler::MAX_PARSE_DEPTH;
pub use error::{Error, Result};
pub use lex::{MAX_INPUT_BYTES, MAX_TOKEN_CNT};
pub use marker::{
  BULK_COLLECT_HEAD, BULK_FETCH_HEAD, CALL_MARKER_HEAD, COLLECTION_APPEND, COLLECTION_COUNT,
  COLLECTION_GET, COLLECTION_SET, EXPR_MARKER, FUNC_HEAD, LIKE_HEAD, RECORD_GET_HEAD,
  RECORD_SET_HEAD, bulk_collect_marker, bulk_fetch_marker, call_marker, func_marker, like_marker,
  record_get_marker, record_set_marker,
};
pub use package::{PackageBody, PackageRuntime, PackageSpec, PackageVar, RoutineSig};
pub use plsql::{
  ENGINE, OraclePlsql, OracleRoutineVm, TRIGGER_META_KIND, is_routine_sql, routine_vm,
  trigger_dispatch,
};
pub use run::{RunOutcome, invoke, run_block};
pub use state::{
  MAX_PACKAGE_NAME_BYTES, MAX_PACKAGE_STATE_BYTES, MAX_PACKAGE_TEXT_BYTES, MAX_PACKAGE_VAR_CNT,
  PackageState,
};
