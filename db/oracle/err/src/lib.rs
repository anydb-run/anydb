//! Oracle (IvorySQL semantics + TNS Thin) native diagnostics.
//!
//! The crate maps shared engine failures onto the `ORA-xxxxx` diagnostic a TNS
//! client expects and owns the canonical error type reused by the Oracle
//! parser, protocol, system-view, PL/SQL, replication and server crates.
//!
//! [`Error::native`] renders an [`anydb_base::Error`] through
//! [`anydb_sql_dialect::OracleDialect`], while [`Error::diag`] exposes the exact
//! code, `ORA` number and message a TNS error packet carries.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod error;

pub use error::{Error, Result};
