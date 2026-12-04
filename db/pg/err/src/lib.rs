//! PostgreSQL 19 diagnostics, SQLSTATE catalogue and type OIDs.
//!
//! This crate owns every PostgreSQL-specific error asset so the shared
//! `core/*`, `engine/*`, `sql/*` and plugin layers stay protocol-neutral:
//!
//! - [`PgDiag`] is the PostgreSQL wire diagnostic, aliased onto the shared
//!   [`anydb_base::SqlDiag`] carrier.
//! - [`OidMap`] holds the `pg_type` OID table and forwards array-element
//!   lookups to [`anydb_base::SqlType`].
//! - [`PgErr`] builds PostgreSQL's canonical error messages.
//! - The generated SQLSTATE catalogue and message-template rules are
//!   re-exported from the `pg_err_gen` module.

mod oid;
mod pg_err;
mod pg_err_gen;

pub use oid::OidMap;
pub use pg_err::PgErr;
pub use pg_err_gen::*;

/// One PostgreSQL `ErrorResponse` payload.
pub type PgDiag = anydb_base::SqlDiag;
