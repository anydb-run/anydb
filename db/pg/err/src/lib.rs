//! PostgreSQL 19 diagnostics, SQLSTATE catalogue and type OIDs.
//!
//! This crate owns every PostgreSQL-specific error asset so the shared
//! `core/*`, `engine/*`, `sql/*` and plugin layers stay protocol-neutral:
//!
//! - [`PgDiag`] is the PostgreSQL wire diagnostic, aliased onto the shared
//!   [`anydb_base::SqlDiag`] carrier.
//! - [`OidMap`] owns the `pg_type` OID table, so no shared crate carries a
//!   PostgreSQL wire number.
//! - [`PgErr`] builds PostgreSQL's canonical error messages.
//! - The generated SQLSTATE catalogue exposes `SQLSTATE_*` constants plus
//!   [`lookup_sqlstate`], [`lookup_condition`] and [`lookup_errmsg_sqlstate`].
//!
//! The raw message-template tables stay private; only the lookup helpers and
//! the [`PG_ERR_TABLE`] row type are part of the public surface.

#![forbid(unsafe_code)]

mod builtin;
mod oid;
mod pg_err;
mod pg_err_gen;
mod pg_type;

pub use builtin::{BUILTIN_FUNC_LI, builtin_func_name, is_builtin_func};
pub use oid::OidMap;
pub use pg_err::PgErr;
pub use pg_type::{PgTypeMeta, extension_array_element, extension_type};

// Explicit `pub use` list generated alongside the catalogue.
include!("pg_err_gen_api.rs");

/// One PostgreSQL `ErrorResponse` payload.
pub type PgDiag = anydb_base::SqlDiag;
