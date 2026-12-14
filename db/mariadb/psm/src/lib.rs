//! MariaDB 13 stored-program front end.
//!
//! MariaDB procedural language (`PSM`) runs on the shared async `!Send`
//! [`anydb_sql_vm::RoutineVm`] with [`anydb_sql_dialect::MariaDbDialect`]
//! expression semantics. This crate owns the dialect specialisation and the
//! trigger dispatch seam and lowers the shared PSM tree onto the routine VM.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod compile;
mod error;
mod psm;
mod sql;

pub use compile::{compile_routine, compile_trigger};
pub use error::{Error, Result};
pub use psm::{
  ENGINE, MariaDbPsm, MariaDbRoutineVm, compile, is_routine_sql, routine_vm, trigger_dispatch,
};
