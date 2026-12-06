//! PostgreSQL 19 AST semantic binder and offline `schema.sql` builder.
//!
//! The binder resolves the four-level namespace
//! (`TenantId -> DatabaseId -> SchemaId -> TableId`), applies `search_path`,
//! rejects cross-database reads with SQLSTATE `0A000`, and lowers the
//! PostgreSQL AST into the shared [`anydb_plan`] plan IR. Keeping it here lets
//! `anydb_plan` parameterize its shared binder and optimizer over
//! `SqlDialect` without depending on a PostgreSQL front end.

mod binder;
mod ddl;
pub mod rls;
mod type_name;

pub use binder::{
  Binder, bind_sql, canonical_index_elem, canonical_index_expr, encode_index_expr_raw,
  index_elem_attr, is_sys_func_name,
};
pub use ddl::SchemaSnapshotExt;
pub use type_name::{resolve_type_and_elem, resolve_type_text};
