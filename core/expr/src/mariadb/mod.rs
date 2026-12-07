//! MariaDB scalar semantics kept separate from the PostgreSQL expression kernel.
//!
//! The modules here implement the MariaDB-specific rules that the dialect
//! front end needs but that must not change the default PostgreSQL behaviour:
//! unsigned arithmetic, `ENUM`/`SET` conversion, fractional seconds precision,
//! `YEAR` normalization, `VECTOR(N)` literals, JSON helpers and the `MATCH
//! AGAINST` full-text operator.

pub mod arith;
pub mod enum_set;
pub mod fsp;
pub mod fts;
pub mod json;
pub mod vector;
pub mod year;
