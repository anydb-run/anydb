//! PostgreSQL 19 AST deparsing and `pg_get_*` definition rendering.
//!
//! [`deparse`] turns a bound or freshly parsed [`anydb_parser`] arena into
//! schema-qualified, fully parenthesized PostgreSQL 19 text. [`defs`] renders
//! the `pg_get_*` definitions from catalog descriptors. Both reuse the
//! dialect-aware writer and `EXPLAIN` diagnostics of [`anydb_gen`], while the
//! PostgreSQL-only failure kinds stay in this crate.

mod defs;
mod deparse;
mod error;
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
pub use error::{Error, Result};
pub use writer::{
  SqlWriter, format_type, quote_ident, quote_literal, write_catalog_name, write_format_type,
  write_ident, write_literal,
};
