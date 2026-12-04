//! PostgreSQL 19 fixed-width integer types and the `vector` type.
//!
//! Seven SQL types are registered: `i8`, `u8`, `u16`, `u32`, `u64`, `i128`
//! and `u128`. Every operation delegates to `anydb_int`, so the extension and
//! the anydb engine share one checked arithmetic, text and binary core.
//!
//! The `vector` type adds pgvector-compatible text and binary representations
//! over the TiKV `VectorFloat32` distance kernels.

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

pgrx::extension_sql_file!(
  "../sql/anydb_pgext.sql",
  name = "anydb_pgext_sql",
  finalize
);

/// Runtime hooks required by `cargo pgrx test`.
#[cfg(test)]
pub mod pg_test {
  /// Performs one-off initialization before the test framework starts.
  pub fn setup(_option_li: Vec<&str>) {}

  /// Returns any `postgresql.conf` settings required by the tests.
  #[must_use]
  pub fn postgresql_conf_options() -> Vec<&'static str> {
    vec![]
  }
}

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
  include!("tests.rs");
}
