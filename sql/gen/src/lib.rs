//! Shared SQL generation: dialect-aware writer and `EXPLAIN` rendering.
//!
//! The writer quotes identifiers through [`anydb_sql_dialect::SqlDialect`] and
//! renders string literals without depending on any engine front end.
//! [`explain`] produces both the text tree and the PostgreSQL-compatible JSON
//! tree that pgAdmin 4's visual Explain panel consumes; the `SCAN` option adds
//! the scan pushdown chain, clamped key ranges and execution counters.
//! PostgreSQL AST deparsing and the `pg_get_*` renderers live in
//! `anydb_pg_sysview::deparse`.

mod error;
mod explain;
mod writer;

pub use error::{Error, Result};
pub use explain::{
  ExecStat, ExplainFormat, ExplainName, ExplainOption, ExplainStat, KeyRangeDetail, LockResolver,
  NamedExplain, NodeStat, Paging, RelationName, ReplicaRead, ReplicaReadMode, RuntimeExplain,
  ScanCache, ScanDetail, ScanExplain, ScanOperator, SerializeMode, explain,
};
pub use writer::{SqlWriter, quote_ident, quote_literal, write_ident, write_literal};
