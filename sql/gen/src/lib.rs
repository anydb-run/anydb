//! PostgreSQL 19 SQL generation: AST/plan deparsing and `EXPLAIN`.
//!
//! [`deparse`] turns a bound or freshly parsed `anydb_parser` arena into
//! schema-qualified, fully parenthesized PostgreSQL 19 text. [`defs`] renders
//! the `pg_get_*` definitions from catalog descriptors, and [`explain`]
//! produces both the text tree and the PostgreSQL-compatible JSON tree that
//! pgAdmin 4's visual Explain panel consumes. The `TIKV` option adds the
//! coprocessor DAG, clamped key ranges and `ExecDetailsV2` statistics.

mod defs;
mod deparse;
mod error;
mod explain;
mod writer;

pub use defs::{
  ArgMode, FunctionArgMeta, FunctionMeta, PartitionBound, PartitionStrategy, RuleAction, RuleMeta,
  TriggerEvent, TriggerMeta, TriggerTiming, pg_get_constraintdef, pg_get_expr,
  pg_get_function_arguments, pg_get_function_identity_arguments, pg_get_function_result,
  pg_get_functiondef, pg_get_indexdef, pg_get_partbounddef, pg_get_partkeydef, pg_get_ruledef,
  pg_get_triggerdef, pg_get_viewdef, regclass_literal, render_column_list, write_stored_expr,
};
pub use deparse::{
  column_ident, deparse_expr, deparse_expr_sql, deparse_select, deparse_sql, deparse_stmt,
  write_expr, write_stmt, write_type,
};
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
pub use writer::{
  SqlWriter, format_type, quote_ident, quote_literal, write_format_type, write_ident, write_literal,
};
