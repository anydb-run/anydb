//! Dialect-generic SQL binder and cost-based optimizer.
//!
//! [`IrBinder<D>`] lowers [`anydb_sql_ir::IrStmt`] into the flat plan IR and
//! resolves names through the four-level namespace
//! (`OrgId -> DatabaseId -> SchemaId -> TableId`), applying `D::fold_ident`,
//! the dialect namespace model and its default null ordering. The PostgreSQL
//! AST binder lives in `anydb_pg_binder`. The optimizer prunes key ranges,
//! clamps them inside the Mode A scope, and optimizes plans for the local
//! vectorized operators.

pub mod catalog;
mod context;
mod error;
pub mod ir;
mod ir_binder;
pub mod opt;
pub mod payload;
pub mod plan_cache;
pub mod rls;
pub mod stats;

pub use catalog::{
  CatalogSnapshotView, CatalogView, DefaultValue, ForeignKey, NoStatsCatalog, OFFLINE_DB_ID,
  OFFLINE_DB_NAME, OFFLINE_ORG_ID, PUBLIC_SCHEMA, PolicyMeta, SchemaMeta, SchemaSnapshot,
  SchemaSnapshotContent, SequenceMeta, StatsCatalog, StatsCatalogSpi, SysCatalogProvider,
  TableSnapshot, ViewColumn, ViewMeta, numeric_bounds, resolve_role_member,
};
pub use context::{BindContext, RoleContext};
pub use error::{
  ConstraintNotFoundError, CorruptIndexMetaError, Error, InsufficientPrivilegeError, Result,
  TypeMismatchError, UndefinedFunctionError,
};
pub use ir::{
  AggFunc, AggItem, AggregateNode, Assignment, BoundValue, ConflictAction, CopyNode, DdlKind,
  DdlNode, DeferredAutoIdCol, DeleteNode, DmlSequencePlan, ExplainNode, ExprTy, FrameBoundKind,
  HierarchyPath, HierarchyPlan, IndexMergeBranch, IndexMergePlan, IndexScanNode, InsertNode,
  JoinNode, LockSpec, MergeActionPlan, MergeNode, MergeWhenPlan, Name, OnConflictPlan, OuterRef,
  OutputCol, ParamInfo, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem, ReturningOldNew, ScanNode,
  ScanRoute, SequenceCall, SequenceCallKind, SequencePlan, Slot, SortKey, SourceRef, StmtKind,
  SubqueryKind, SubqueryRef, SysViewScanNode, SystemColumn, TableFunc, TableFuncNode, UpdateNode,
  ValuesNode, ViewScanNode, WindowFrame, WindowFunc, WindowItem, WindowNode,
};
pub use ir_binder::{
  IrBinder, shared,
  shared::{
    agg_result_type, common_numeric_type, common_type, conflict_constraint, window_func,
    window_result_type,
  },
};
pub use plan_cache::{
  NormalizedSql, PlanCache, PlanKey, PlanKeyRef, PlanScope, PlanScopeRef, SchemaPath,
  SchemaPathRef, SharedPlanCache, guc_bits, normalize_sql, normalize_sql_key,
  normalize_sql_key_with_guc, normalize_sql_with_guc, shared_plan_cache,
};
pub use rls::{
  PolicyRequest, PolicySelection, PolicySet, PolicyState, SecurityMode, evaluate_policy,
  policy_applies, select_check_policy, select_policy, select_using_policy,
};
