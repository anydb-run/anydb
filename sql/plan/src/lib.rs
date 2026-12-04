//! PostgreSQL 19 semantic binder and TiKV 9 cost-based optimizer.
//!
//! The binder resolves the four-level namespace
//! (`TenantId -> DatabaseId -> SchemaId -> TableId`), applies `search_path`,
//! rejects cross-database reads with SQLSTATE `0A000`, and pins the Mode A
//! `scope_id` on every read and write path. The optimizer prunes key ranges,
//! clamps them inside the Mode A scope, and splits a logical pipeline into a
//! TiKV coprocessor DAG plus the operators that must stay on the coordinator.

mod binder;
mod catalog;
mod error;
pub mod ir;
pub mod opt;

pub use binder::{
  BindContext, Binder, RoleContext, bind_sql, canonical_index_elem, canonical_index_expr,
  encode_index_expr_raw, index_elem_attr,
};
pub use catalog::{
  BILLING_CURRENT_OID, BILLING_DATABASE_USAGE_OID, BILLING_TENANT_USAGE_OID,
  BILLING_USAGE_DAILY_OID, BILLING_USAGE_HOURLY_OID, CatalogSnapshotView, CatalogView,
  DefaultValue, ForeignKey, INFORMATION_SCHEMA, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_TENANT_ID,
  PG_CATALOG_SCHEMA, PUBLIC_SCHEMA, PolicyMeta, SchemaMeta, SchemaSnapshot, SequenceMeta,
  SharedTableSpec, TableSnapshot, ViewColumn, ViewMeta, is_billing_view_oid, is_system_schema,
  is_tenant_scope_view_oid, resolve_role_member, shared_table, virtual_relation,
};
pub use error::{
  Error, Result, SQLSTATE_AMBIGUOUS_COLUMN, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_GROUPING_ERROR, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_COLUMN_REFERENCE, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION,
  SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_SCHEMA, SQLSTATE_UNDEFINED_TABLE,
};
pub use ir::{
  AggFunc, AggItem, AggregateNode, Assignment, BoundValue, ConflictAction, CopyNode, DdlKind,
  DdlNode, DeferredAutoIdCol, DeleteNode, ExplainNode, ExprTy, FkScan, FrameBoundKind,
  IndexScanNode, InsertNode, JoinNode, LockSpec, MergeActionPlan, MergeNode, MergeWhenPlan, Name,
  OnConflictPlan, OuterRef, OutputCol, ParamInfo, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem,
  ReturningOldNew, ScanNode, ScanRoute, SetOpKind, Slot, SortKey, SourceRef, StmtKind,
  SubqueryKind, SubqueryRef, SysViewScanNode, SystemColumn, TableFunc, TableFuncNode, UpdateNode,
  ValuesNode, ViewScanNode, WindowFrame, WindowFunc, WindowItem, WindowNode,
};
