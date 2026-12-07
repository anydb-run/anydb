//! Oracle PL/SQL front end.
//!
//! PL/SQL runs on the shared async `!Send` [`anydb_sql_vm::RoutineVm`] with
//! [`anydb_sql_dialect::OracleDialect`] expression semantics. This crate owns
//! the dialect specialisation and the trigger dispatch seam; grammar,
//! packages and compilation land with the stored-program wave.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod error;
mod plsql;

pub use error::{Error, Result};
pub use plsql::{
  ENGINE, OraclePlsql, OracleRoutineVm, TRIGGER_META_KIND, compile, is_routine_sql, routine_vm,
  trigger_dispatch,
};
