//! Shared SQL generation: dialect-aware writer and `EXPLAIN` rendering.
//!
//! The writer quotes identifiers through [`anydb_sql_dialect::SqlDialect`] and
//! renders string literals without depending on any engine front end.
//! [`explain`] produces both the text tree and the PostgreSQL-compatible JSON
//! tree that pgAdmin 4's visual Explain panel consumes; the `TIKV` option adds
//! the coprocessor DAG, clamped key ranges and `ExecDetailsV2` statistics.
//! PostgreSQL AST deparsing and the `pg_get_*` renderers live in
//! `anydb_pg_gen`.

mod error;
mod explain;
mod writer;

pub use error::{
  Error, Result, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_EXPRESSION,
  SQLSTATE_INVALID_OPTION, SQLSTATE_UNDEFINED_OBJECT,
};
pub use explain::{
  CopCache, ExplainFormat, ExplainName, ExplainOption, ExplainStat, KeyRangeDetail, LockResolver,
  NamedExplain, NodeStat, Paging, RelationName, ReplicaRead, ReplicaReadMode, RpcStat,
  RuntimeExplain, ScanDetail, SerializeMode, TiKvDag, TiKvOperator, explain, qualified_name,
  stmt_label, write_json_string,
};
pub use writer::{SqlWriter, quote_ident, quote_literal, write_ident, write_literal};
