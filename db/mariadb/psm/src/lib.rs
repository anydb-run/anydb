//! MariaDB 13 stored-program front end.
//!
//! MariaDB procedural language (`PSM`) runs on the shared async `!Send`
//! [`anydb_sql_vm::RoutineVm`] with [`anydb_sql_dialect::MariaDbDialect`]
//! expression semantics. This crate owns the dialect specialisation and the
//! trigger dispatch seam; grammar and compilation land with the PSM wave.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod psm;

pub use error::{Error, Result};
pub use psm::{
  ENGINE, MariaDbPsm, MariaDbRoutineVm, compile, is_routine_sql, routine_vm, trigger_dispatch,
};
