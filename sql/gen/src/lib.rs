//! Shared SQL generation: dialect-aware writer and `EXPLAIN` rendering.
//!
//! The writer quotes identifiers through [`anydb_sql_dialect::SqlDialect`] and
//! renders string literals without depending on any engine front end.
//! [`explain`] produces both the text tree and the PostgreSQL-compatible JSON
//! tree that pgAdmin 4's visual Explain panel consumes; the `SCAN` option adds
//! the scan runtime counters.
//! PostgreSQL AST deparsing and the `pg_get_*` renderers live in
//! `anydb_pg_sysview::deparse`.

mod error;
mod explain;
mod writer;

pub use anydb_base::{escape_sql_literal, quote_ident_always};
pub use error::{Error, Result};
pub use explain::{
  ExplainFormat, ExplainName, ExplainOption, ExplainStat, NamedExplain, NodeStat, RelationName,
  RuntimeExplain, ScanExplain, SerializeMode, explain,
};
pub use writer::{SqlWriter, quote_ident, quote_literal, write_ident, write_literal};
