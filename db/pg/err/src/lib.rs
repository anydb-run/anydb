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
//! - The generated SQLSTATE catalogue exposes `SQLSTATE_*` constants plus
//!   [`lookup_sqlstate`], [`lookup_condition`] and [`lookup_errmsg_sqlstate`].
//!
//! The raw message-template tables stay private; only the lookup helpers and
//! the [`PG_ERR_TABLE`] row type are part of the public surface.

#![forbid(unsafe_code)]

mod oid;
mod pg_err;
mod pg_err_gen;

pub use oid::OidMap;
pub use pg_err::PgErr;

// Explicit `pub use` list generated alongside the catalogue.
include!("pg_err_gen_api.rs");

/// One PostgreSQL `ErrorResponse` payload.
pub type PgDiag = anydb_base::SqlDiag;
