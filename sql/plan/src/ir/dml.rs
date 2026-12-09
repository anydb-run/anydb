//! Data-modifying plan nodes: INSERT, UPDATE, DELETE, MERGE, COPY and DDL.

use core::ops::Range;

use anydb_base::{ColId, IndexId, LockStrength, LockWait, PrivFlag, ScopeId, TableId};
use anydb_expr::ExprId;
use hipstr::LocalHipStr;

use super::{node::SystemColumn, slot::PlanId};

/// One `SET column = value` assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Assignment {
  /// Assigned column.
  pub col_id: ColId,
  /// Bound value.
  pub value: ExprId,
}

/// Conflict action of `ON CONFLICT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictAction {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Index into [`PlanRef::assignment_li`].
    set_li: Range<u32>,
    /// Optional conflict `WHERE`.
    where_clause: Option<ExprId>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Row-locking strength taken on the conflicting row.
    lock_mode: Option<LockStrength>,
    /// Optional conflict `WHERE`.
    where_clause: Option<ExprId>,
  },
}

/// Bound `ON CONFLICT` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnConflictPlan {
  /// Index into [`PlanRef::col_ref_li`].
  pub target_li: Range<u32>,
  /// Unique indexes that can enforce an expression arbiter.
  ///
  /// A plain column arbiter is described by `target_li`; an expression arbiter
  /// has no columns, so the binder records the exact indexes it inferred here.
  pub arbiter_index_li: Vec<IndexId>,
  /// Conflict target predicate.
  pub where_clause: Option<ExprId>,
  /// Row-security filter applied to the existing conflicting row.
  pub using_filter: Option<ExprId>,
  /// Row-security `WITH CHECK` predicate applied to the replacement row.
  pub check: Option<ExprId>,
  /// Conflict action.
  pub action: ConflictAction,
  /// Target-table privileges the executor must require.
  pub required_priv: PrivFlag,
}

/// One generated column whose allocation can wait for the arbiter probe.
///
/// PostgreSQL `GENERATED ... AS IDENTITY` and `SERIAL` columns allocate a
/// value before the insert reaches the table. When every such column is
/// absent from the explicit insert list and from the arbiter key, the executor
/// can probe the arbiter index first and allocate only on the insert path,
/// keeping `ON CONFLICT` conflict paths free of ID gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeferredAutoIdCol {
  /// Generated column left to the executor.
  pub col_id: ColId,
}

/// Row-locking request attached to one base-table scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockSpec {
  /// Scanned plan node.
  pub plan: PlanId,
  /// Lock strength.
  pub strength: LockStrength,
  /// Wait policy.
  pub wait: LockWait,
}

/// Resolved aliases of the `RETURNING WITH (OLD AS ..., NEW AS ...)` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturningOldNew {
  /// Alias exposing the pre-statement row.
  pub old_alias: LocalHipStr<'static>,
  /// Alias exposing the post-statement row.
  pub new_alias: LocalHipStr<'static>,
  /// Whether the `WITH (OLD AS ..., NEW AS ...)` form made both sides
  /// addressable; otherwise both aliases read the new row.
  pub explicit: bool,
}

/// `INSERT` node.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Target columns in [`PlanRef::col_ref_li`].
  pub col_li: Range<u32>,
  /// Source plan for `INSERT ... SELECT`.
  pub source_plan: Option<PlanId>,
  /// Source expressions in [`PlanRef::expr_ref_li`] for `VALUES`.
  pub source_li: Range<u32>,
  /// Columns per source row.
  pub row_len: u32,
  /// Row-security validation predicate.
  pub check: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Generated columns whose allocation waits for the arbiter probe.
  pub deferred_auto_id_li: Vec<DeferredAutoIdCol>,
  /// Bound conflict clause.
  pub on_conflict: Option<OnConflictPlan>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

/// `UPDATE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Assignments.
  pub assignment_li: Range<u32>,
  /// `FROM` plans.
  pub from_plan_li: Range<u32>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// Row-security validation predicate.
  pub check: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

/// `DELETE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct DeleteNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// `USING` plans.
  pub using_plan_li: Range<u32>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

/// One `MERGE` action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeActionPlan {
  /// `DO NOTHING`.
  Nothing,
  /// `UPDATE SET ...`.
  Update {
    /// Index into [`PlanRef::assignment_li`].
    assignment_li: Range<u32>,
  },
  /// `INSERT (...) VALUES (...)`.
  Insert {
    /// Target columns in [`PlanRef::col_ref_li`].
    col_li: Range<u32>,
    /// Values in [`PlanRef::expr_ref_li`].
    value_li: Range<u32>,
  },
  /// `DELETE`.
  Delete,
}

/// One bound `MERGE` `WHEN` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeWhenPlan {
  /// Match side.
  pub matched: anydb_sql_ir::MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<ExprId>,
  /// Per-action row-security `USING` predicate for matched `UPDATE`/`DELETE`.
  pub using_filter: Option<ExprId>,
  /// Row-security `WITH CHECK` predicate for this action.
  pub check: Option<ExprId>,
  /// Action taken.
  pub action: MergeActionPlan,
}

/// `MERGE` node.
#[derive(Debug, Clone, PartialEq)]
pub struct MergeNode {
  /// Target table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Source rows.
  pub source: PlanId,
  /// `ON` join condition.
  pub on: ExprId,
  /// Row-security `USING` predicate over target rows.
  pub using_filter: Option<ExprId>,
  /// Index into [`PlanRef::merge_when_li`].
  pub when_li: Range<u32>,
  /// `RETURNING` items.
  pub returning_li: Range<u32>,
  /// Resolved `OLD`/`NEW` aliases of `RETURNING WITH`.
  pub returning_old_new: Option<ReturningOldNew>,
  /// Requested implicit system columns for `RETURNING`.
  pub sys_col_li: Vec<SystemColumn>,
  /// Foreign-key validation scans.
  pub fk_li: Range<u32>,
}

/// `COPY` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyNode {
  /// Copied relation, or `None` for `COPY (query) TO`.
  pub table_id: Option<TableId>,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Copied columns in [`PlanRef::col_ref_li`].
  pub col_li: Range<u32>,
  /// Copied query.
  pub query: Option<PlanId>,
  /// Whether data flows into the relation.
  pub from_stdin: bool,
}

/// DDL family validated by the binder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlKind {
  /// `CREATE TENANT`.
  CreateTenant,
  /// `ALTER TENANT`.
  AlterTenant,
  /// `DROP TENANT`.
  DropTenant,
  /// `CREATE PUBLICATION`.
  CreatePublication,
  /// `ALTER PUBLICATION`.
  AlterPublication,
  /// `DROP PUBLICATION`.
  DropPublication,
  /// `CREATE SUBSCRIPTION`.
  CreateSubscription,
  /// `ALTER SUBSCRIPTION`.
  AlterSubscription,
  /// `DROP SUBSCRIPTION`.
  DropSubscription,
  /// `CREATE EXTENSION`.
  CreateExtension,
  /// `ALTER EXTENSION`.
  AlterExtension,
  /// `DROP EXTENSION`.
  DropExtension,
}

/// Validated DDL node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlNode {
  /// DDL family.
  pub kind: DdlKind,
  /// Object name.
  pub name: Box<str>,
  /// Referenced relation names.
  pub relation_name_li: Vec<Box<str>>,
}

/// One `EXPLAIN` option key and value.
pub type ExplainOption = (Box<str>, Box<str>);

/// `EXPLAIN` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainNode {
  /// Explained plan.
  pub input: PlanId,
  /// Requested options such as `analyze`, `format`.
  pub option_li: Vec<ExplainOption>,
}
