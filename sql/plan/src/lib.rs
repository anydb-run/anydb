//! Dialect-generic SQL binder and TiKV 9 cost-based optimizer.
//!
//! [`IrBinder<D>`] lowers [`anydb_sql_ir::IrStmt`] into the flat plan IR and
//! resolves names through the four-level namespace
//! (`TenantId -> DatabaseId -> SchemaId -> TableId`), applying `D::fold_ident`,
//! the dialect namespace model and its default null ordering. The PostgreSQL
//! AST binder lives in `anydb_pg_binder`. The optimizer prunes key ranges,
//! clamps them inside the Mode A scope, and splits a logical pipeline into a
//! TiKV coprocessor DAG plus the operators that must stay on the coordinator.

pub mod catalog;
mod context;
mod error;
pub mod ir;
mod ir_binder;
pub mod opt;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use catalog::{
  CatalogSnapshotView, CatalogView, DefaultValue, ForeignKey, NoSysCatalog, OFFLINE_DB_ID,
  OFFLINE_DB_NAME, OFFLINE_TENANT_ID, PUBLIC_SCHEMA, PolicyMeta, SchemaMeta, SchemaSnapshot,
  SchemaSnapshotContent, SequenceMeta, SysCatalogProvider, TableSnapshot, ViewColumn, ViewMeta,
  resolve_role_member,
};
pub use context::{BindContext, RoleContext};
pub use error::{Error, Result};
pub use ir::{
  AggFunc, AggItem, AggregateNode, Assignment, BoundValue, ConflictAction, CopyNode, DdlKind,
  DdlNode, DeferredAutoIdCol, DeleteNode, ExplainNode, ExprTy, FkScan, FrameBoundKind,
  HierarchyPath, HierarchyPlan, IndexScanNode, InsertNode, JoinNode, LockSpec, MergeActionPlan,
  MergeNode, MergeWhenPlan, Name, OnConflictPlan, OuterRef, OutputCol, ParamInfo, PlanId, PlanIr,
  PlanNode, PlanRef, ProjectItem, ReturningOldNew, ScanNode, ScanRoute, SequenceCall,
  SequenceCallKind, SequencePlan, Slot, SortKey, SourceRef, StmtKind, SubqueryKind, SubqueryRef,
  SysViewScanNode, SystemColumn, TableFunc, TableFuncNode, UpdateNode, ValuesNode, ViewScanNode,
  WindowFrame, WindowFunc, WindowItem, WindowNode,
};
pub use ir_binder::IrBinder;
