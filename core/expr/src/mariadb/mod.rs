//! MariaDB scalar semantics kept separate from the PostgreSQL expression kernel.
//!
//! The modules here implement the MariaDB-specific rules that the evaluator
//! needs but that must not change the default PostgreSQL behaviour: `VECTOR(N)`
//! helpers, JSON scalar functions and the `MATCH AGAINST` full-text operator.

pub(crate) mod fts;
pub(crate) mod json;
pub(crate) mod vector;

/// Largest dimension MariaDB accepts for a `VECTOR(N)` column.
///
/// The parser enforces the same bound; keeping the evaluator's copy here lets
/// the first layer stay free of any dependency on the dialect crate.
pub(crate) const MAX_VECTOR_DIM: u32 = 16_383;
