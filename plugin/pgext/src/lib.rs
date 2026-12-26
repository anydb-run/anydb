//! PostgreSQL 19 fixed-width integer types and the `vector` type.
//!
//! Seven SQL types are registered: `i8`, `u8`, `u16`, `u32`, `u64`, `i128`
//! and `u128`. Arithmetic, decimal text and binary codecs delegate to
//! `anydb_int`, while the PostgreSQL hash folds live in this crate.
//!
//! The `vector` type adds pgvector-compatible text and binary representations
//! matching pgvector semantics and `anydb_tuple::VectorFloat32` (`vec_dist` SIMD kernels).

mod aggregate;
mod error;
mod io;
mod matrix;
mod op;
mod scalar;
mod vector;

pub use scalar::{I8, I128, U8, U16, U32, U64, U128};
pub use vector::Vector;

pgrx::pg_module_magic!();

pgrx::extension_sql_file!("../sql/anydb_pgext.sql", name = "anydb_pgext_sql", finalize);

/// Runtime hooks required by `cargo pgrx test`.
///
/// Gated on the explicit `pg_test` feature so a production `cdylib` never
/// embeds the pgrx test harness.
#[cfg(feature = "pg_test")]
#[doc(hidden)]
pub mod pg_test {
  /// Performs one-off initialization before the test framework starts.
  pub fn setup(_option_li: Vec<&str>) {}

  /// Returns any `postgresql.conf` settings required by the tests.
  #[must_use]
  pub fn postgresql_conf_options() -> Vec<&'static str> {
    vec![]
  }
}

#[cfg(feature = "pg_test")]
#[pgrx::pg_schema]
mod tests {
  include!("../tests/pg/pgext_sql.rs");
}
