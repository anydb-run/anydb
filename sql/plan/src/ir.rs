//! Flat logical plan IR and its borrowed static-capable view.
//!
//! Every node sits in one [`PlanIr::node_li`] slice and is addressed by a
//! [`PlanId`]. Expressions use [`anydb_expr::ExprIr`] over the same flat
//! representation, so a generated plan needs no `Box<dyn ...>` tree.

use core::ops::Range;

use anydb_base::{
  ColId, DatabaseId, IndexId, LockStrength, LockWait, PrivFlag, RoleScope, ScopeId, SqlType,
  TableId, TierPolicy, Tso,
};
use anydb_expr::{ExprId, ExprIr, ExprNode};
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};
use hipstr::LocalHipStr;

use crate::{Error, Result};

/// Index of one plan node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct PlanId(pub u32);

impl PlanId {
  /// Index as a `usize`.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

/// Owned text used for names embedded in a plan.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Name {
  /// A `'static` slice owned by generated code.
  Static(&'static str),
  /// Runtime text owned by [`PlanIr`].
  Owned(Box<str>),
}

impl Name {
  /// Borrows the text.
  #[inline]
  pub fn as_str(&self) -> &str {
    match self {
      Self::Static(text) => text,
      Self::Owned(text) => text,
    }
  }
}

impl From<&str> for Name {
  fn from(text: &str) -> Self {
    Self::Owned(Box::from(text))
  }
}

/// One bound literal kept outside the expression node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundValue {
  /// `text`, `varchar`, `char`, `name`, `regclass` and `regtype` literal.
  Text(String),
  /// `bytea` literal.
  Bytea(Vec<u8>),
  /// `numeric` literal kept in source notation.
  Numeric(String),
  /// Timestamp, date or interval literal kept in source notation.
  Temporal(String),
}

impl BoundValue {
  /// Renders the literal as the text the TiKV codec compares.
  pub fn text(&self) -> String {
    match self {
      Self::Text(text) | Self::Numeric(text) | Self::Temporal(text) => text.clone(),
      Self::Bytea(raw) => String::from_utf8_lossy(raw).into_owned(),
    }
  }
}

/// Reference to a column in an enclosing query scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OuterRef {
  /// One for the directly enclosing query, two for the next one out.
  pub depth: u16,
  /// Slot of the column in that scope's row.
  pub col_slot: u32,
}

/// Kind of subquery referenced by an expression leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryKind {
  /// Scalar subquery result.
  Scalar,
  /// `[NOT] EXISTS`.
  Exists,
  /// `expr [NOT] IN (...)`.
  In,
  /// `ARRAY(SELECT ...)` collecting the first output column.
  Array,
}

/// Reference to a subquery plan used as an expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubqueryRef {
  /// Plan node producing the subquery rows.
  pub plan: PlanId,
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operand of an `IN` test.
  pub left: Option<ExprId>,
  /// Element type collected by [`SubqueryKind::Array`]; [`SqlType::Unknown`]
  /// for every other kind.
  pub elem_ty: SqlType,
}

/// Runtime-resolved expression leaf.
#[derive(Debug, Clone, PartialEq)]
pub enum Slot {
  /// Bound literal value.
  Literal(BoundValue),
  /// Positional or named query parameter.
  Param(u32),
  /// Column from an enclosing scope.
  OuterRef(OuterRef),
  /// Aggregate result produced by [`PlanRef::agg_item_li`].
  Aggregate(u32),
  /// Window result produced by [`PlanRef::window_item_li`].
  Window(u32),
  /// Subquery result.
  Subquery(SubqueryRef),
}

/// Static type and nullability of one bound expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExprTy {
  /// Result type; [`SqlType::Unknown`] until inference completes.
  pub sql_type: SqlType,
  /// Whether the value may be `NULL`.
  pub nullable: bool,
}

impl ExprTy {
  /// Unknown and nullable.
  pub const UNKNOWN: Self = Self {
    sql_type: SqlType::Unknown,
    nullable: true,
  };
}

/// Inferred type of one query parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParamInfo {
  /// Zero-based parameter slot.
  pub id: u32,
  /// Name table index for a named parameter, `None` for positional.
  pub name_id: Option<u32>,
  /// Inferred type.
  pub sql_type: SqlType,
  /// Whether `NULL` is accepted.
  pub nullable: bool,
}

/// One output column of the bound statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputCol {
  /// Name table index.
  pub name_id: u32,
  /// Result type.
  pub sql_type: SqlType,
  /// Whether the column may be `NULL`.
  pub nullable: bool,
  /// Whether the column is hidden from `*` expansion.
  pub hidden: bool,
}

/// Table version pinned by the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SourceRef {
  /// Referenced table.
  pub table_id: TableId,
  /// Schema signature observed while binding.
  pub schema_sig: u64,
  /// Mode A scope bound onto every access.
  pub scope_id: Option<ScopeId>,
}

/// Statement family of a plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StmtKind {
  /// `SELECT`, `VALUES` or a set operation.
  #[default]
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `MERGE`.
  Merge,
  /// `COPY`.
  Copy,
  /// DDL such as tenant, publication or subscription management.
  Ddl,
  /// `EXPLAIN`.
  Explain,
}

/// Set operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// Aggregate function identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
  /// `count`.
  Count,
  /// `sum`.
  Sum,
  /// `avg`.
  Avg,
  /// `min`.
  Min,
  /// `max`.
  Max,
  /// `bool_and`.
  BoolAnd,
  /// `bool_or`.
  BoolOr,
  /// `bit_and`.
  BitAnd,
  /// `bit_or`.
  BitOr,
  /// `every`.
  Every,
  /// `string_agg`.
  StringAgg,
  /// `array_agg`.
  ArrayAgg,
  /// `var_pop`.
  VarPop,
  /// `var_samp`.
  VarSamp,
  /// `jsonb_agg`.
  JsonbAgg,
  /// `jsonb_object_agg`.
  JsonbObjectAgg,
}

impl AggFunc {
  /// Resolves an aggregate name, ignoring ASCII case.
  pub fn from_name(name: &str) -> Option<Self> {
    Some(match name.to_ascii_lowercase().as_str() {
      "count" => Self::Count,
      "sum" => Self::Sum,
      "avg" => Self::Avg,
      "min" => Self::Min,
      "max" => Self::Max,
      "bool_and" => Self::BoolAnd,
      "bool_or" => Self::BoolOr,
      "bit_and" => Self::BitAnd,
      "bit_or" => Self::BitOr,
      "every" => Self::Every,
      "string_agg" => Self::StringAgg,
      "array_agg" => Self::ArrayAgg,
      "var_pop" => Self::VarPop,
      "var_samp" | "variance" => Self::VarSamp,
      "jsonb_agg" => Self::JsonbAgg,
      "jsonb_object_agg" => Self::JsonbObjectAgg,
      _ => return None,
    })
  }

  /// Canonical `pg_catalog` name.
  pub const fn name(self) -> &'static str {
    match self {
      Self::Count => "count",
      Self::Sum => "sum",
      Self::Avg => "avg",
      Self::Min => "min",
      Self::Max => "max",
      Self::BoolAnd => "bool_and",
      Self::BoolOr => "bool_or",
      Self::BitAnd => "bit_and",
      Self::BitOr => "bit_or",
      Self::Every => "every",
      Self::StringAgg => "string_agg",
      Self::ArrayAgg => "array_agg",
      Self::VarPop => "var_pop",
      Self::VarSamp => "var_samp",
      Self::JsonbAgg => "jsonb_agg",
      Self::JsonbObjectAgg => "jsonb_object_agg",
    }
  }
}

/// One aggregate invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AggItem {
  /// Aggregate identity.
  pub func: AggFunc,
  /// Argument expression, `None` for `count(*)`.
  pub arg: Option<ExprId>,
  /// Separator of `string_agg` or value argument of `jsonb_object_agg`.
  pub delim: Option<ExprId>,
  /// Whether `DISTINCT` was present.
  pub distinct: bool,
  /// `FILTER (WHERE ...)` predicate.
  pub filter: Option<ExprId>,
  /// Whether an aggregate-local `ORDER BY` was present.
  pub order_by: bool,
}

/// One window function invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowItem {
  /// Window function identity.
  pub func: WindowFunc,
  /// Argument expression, `None` for ranking functions.
  pub arg: Option<ExprId>,
  /// Optional offset expression for `LAG` / `LEAD`.
  pub offset: Option<ExprId>,
  /// Optional fallback default expression for `LAG` / `LEAD`.
  pub default: Option<ExprId>,
  /// Index into [`PlanRef::expr_ref_li`].
  pub partition_li: Range<u32>,
  /// Index into [`PlanRef::sort_key_li`].
  pub order_li: Range<u32>,
  /// Explicit frame, or `None` for the default frame.
  pub frame: Option<WindowFrame>,
}

/// Window function identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunc {
  /// `row_number()`.
  RowNumber,
  /// `rank()`.
  Rank,
  /// `dense_rank()`.
  DenseRank,
  /// `percent_rank()`.
  PercentRank,
  /// `cume_dist()`.
  CumeDist,
  /// `ntile(n)`.
  Ntile,
  /// `lag(expr [, offset])`.
  Lag,
  /// `lead(expr [, offset])`.
  Lead,
  /// An aggregate evaluated over the window frame.
  Aggregate(AggFunc),
}

/// One window frame bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBoundKind {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `n PRECEDING`.
  Preceding(Option<ExprId>),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `n FOLLOWING`.
  Following(Option<ExprId>),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// One resolved window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
  /// `ROWS`, `RANGE` or `GROUPS`.
  pub unit: anydb_sql_ir::FrameUnit,
  /// Frame start.
  pub start: FrameBoundKind,
  /// Frame end.
  pub end: Option<FrameBoundKind>,
  /// Frame exclusion.
  pub exclusion: anydb_sql_ir::FrameExclusion,
}

/// One projection item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectItem {
  /// Projected expression.
  pub expr: ExprId,
  /// Name table index.
  pub name_id: u32,
}

/// One sort key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
  /// Sort expression.
  pub expr: ExprId,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
}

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
  pub old_alias: String,
  /// Alias exposing the post-statement row.
  pub new_alias: String,
  /// Whether the `WITH (OLD AS ..., NEW AS ...)` form made both sides
  /// addressable; otherwise both aliases read the new row.
  pub explicit: bool,
}

/// One implicit system column exposed by every table relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemColumn {
  /// `tableoid`: the PostgreSQL OID of the table.
  TableOid,
  /// `xmin`: the inserting transaction id.
  Xmin,
  /// `ctid`: the row handle.
  Ctid,
}

impl SystemColumn {
  /// Column name.
  pub const fn name(self) -> &'static str {
    match self {
      Self::TableOid => "tableoid",
      Self::Xmin => "xmin",
      Self::Ctid => "ctid",
    }
  }

  /// Column type.
  pub const fn sql_type(self) -> SqlType {
    match self {
      Self::TableOid => SqlType::Oid,
      Self::Xmin => SqlType::Xid,
      Self::Ctid => SqlType::Tid,
    }
  }
}

/// One foreign-key validation scan injected into a DML plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FkScan {
  /// Referenced relation.
  pub table_id: TableId,
  /// Mode A scope of the referenced relation.
  pub scope_id: Option<ScopeId>,
  /// Constrained columns of the written row.
  pub col_li: Range<u32>,
}

/// Base-table scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanNode {
  /// Scanned table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope; always copied from the catalog descriptor.
  pub scope_id: Option<ScopeId>,
  /// Index into [`PlanRef::col_ref_li`].
  pub col_li: Range<u32>,
  /// Row slot of the leading primary-key column.
  pub key_slot: u32,
  /// Requested implicit system columns.
  pub sys_col_li: Vec<SystemColumn>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// Physical placement copied from the catalog descriptor.
  pub tier_policy: TierPolicy,
}

/// Index scan chosen by the optimizer.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexScanNode {
  /// Scanned table.
  pub table_id: TableId,
  /// Chosen index.
  pub index_id: IndexId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
  /// Index into [`PlanRef::col_ref_li`], key columns first.
  pub col_li: Range<u32>,
  /// Row slot of the leading index key column.
  pub key_slot: u32,
  /// Whether the index covers every projected column.
  pub index_only: bool,
  /// Row filter kept above the index scan.
  pub filter: Option<ExprId>,
  /// Physical placement copied from the catalog descriptor.
  pub tier_policy: TierPolicy,
}

/// Bound view scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewScanNode {
  /// View identifier inside the catalog view.
  pub view_id: u32,
  /// Row filter.
  pub filter: Option<ExprId>,
}

/// Scan of one synthesized system or billing view.
///
/// The executor synthesizes rows from catalog metadata and usage counters
/// instead of reading TiKV, so the node carries the filters the synthesizer
/// needs: the view OID, the caller's administrative scope, the database the
/// session may read and an optional bucket time range.
#[derive(Debug, Clone, PartialEq)]
pub struct SysViewScanNode {
  /// Fixed view OID registered in `pg_catalog`.
  pub view_oid: u32,
  /// Administrative breadth of the caller.
  pub scope: RoleScope,
  /// Database the synthesizer must clamp to; `None` means every database.
  pub db_filter: Option<DatabaseId>,
  /// Inclusive start and exclusive end of an hourly or daily bucket, in
  /// seconds since the Unix epoch.
  pub bucket_time_range: Option<Range<i64>>,
  /// Row filter.
  pub filter: Option<ExprId>,
}

/// Which storage source a scan reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScanRoute {
  /// Read only hot rows from TiKV.
  #[default]
  HotTiKv,
  /// Read only archived cold segments.
  ColdSegment,
  /// Merge hot TiKV rows with cold segments.
  HybridUnion {
    /// Timestamp separating hot from archived rows.
    cold_watermark_ts: Tso,
  },
}

/// Literal row source.
#[derive(Debug, Clone, PartialEq)]
pub struct ValuesNode {
  /// Index into [`PlanRef::expr_ref_li`] in row-major order.
  pub item_li: Range<u32>,
  /// Number of columns per row.
  pub col_len: u32,
}

/// Join node.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinNode {
  /// Join kind.
  pub kind: JoinKind,
  /// Left input.
  pub left: PlanId,
  /// Right input.
  pub right: PlanId,
  /// Join predicate.
  pub on: Option<ExprId>,
}

/// Aggregation node.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateNode {
  /// Input rows.
  pub input: PlanId,
  /// Index into [`PlanRef::expr_ref_li`].
  pub group_li: Range<u32>,
  /// Index into [`PlanRef::agg_ref_li`].
  pub agg_li: Range<u32>,
  /// Group filter.
  pub having: Option<ExprId>,
  /// `GROUPING SETS` alternatives, each listing positions in `group_li`.
  ///
  /// Empty means one implicit set containing every grouping expression.
  pub grouping_set_li: Vec<Vec<u32>>,
}

/// Window node.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowNode {
  /// Input rows.
  pub input: PlanId,
  /// Index into [`PlanRef::window_ref_li`].
  pub window_li: Range<u32>,
  /// Number of input columns before the window results are appended.
  pub input_col_len: u32,
  /// Optional `QUALIFY` row filter applied after window evaluation.
  pub qualify: Option<ExprId>,
}

/// One bound table function such as `unnest(...) WITH ORDINALITY`.
#[derive(Debug, Clone, PartialEq)]
pub struct TableFuncNode {
  /// Table function family.
  pub func: TableFunc,
  /// Registered extension SRF name when `func == TableFunc::ExtSrf`.
  pub ext_func_name: Option<LocalHipStr<'static>>,
  /// Index into [`PlanRef::expr_ref_li`].
  pub arg_li: Range<u32>,
  /// Whether `WITH ORDINALITY` was present.
  pub ordinality: bool,
  /// Number of output columns including the ordinality column.
  pub col_len: u32,
}

/// Table function family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFunc {
  /// `unnest(arg [, ...])`.
  Unnest,
  /// `ROWS FROM (...)`.
  RowsFrom,
  /// `generate_series(start, stop [, step])`.
  GenerateSeries,
  /// `jsonb_each(jsonb)`.
  JsonbEach,
  /// `jsonb_each_text(jsonb)`.
  JsonbEachText,
  /// `jsonb_array_elements(jsonb)`.
  JsonbArrayElements,
  /// `jsonb_array_elements_text(jsonb)`.
  JsonbArrayElementsText,
  /// `jsonb_object_keys(jsonb)`.
  JsonbObjectKeys,
  /// Registered extension set-returning function.
  ExtSrf,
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

/// One flat plan node.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanNode {
  /// One row with no columns, used by `SELECT` without `FROM`.
  SingleRow,
  /// Base-table scan.
  Scan(ScanNode),
  /// Index scan.
  IndexScan(IndexScanNode),
  /// View scan.
  ViewScan(ViewScanNode),
  /// Synthesized system or billing view scan.
  SysViewScan(SysViewScanNode),
  /// Literal rows.
  Values(ValuesNode),
  /// Table function.
  TableFunc(TableFuncNode),
  /// Row filter.
  Filter {
    /// Input rows.
    input: PlanId,
    /// Predicate.
    pred: ExprId,
  },
  /// Projection.
  Project {
    /// Input rows.
    input: PlanId,
    /// Index into [`PlanRef::project_item_li`].
    item_li: Range<u32>,
  },
  /// Join.
  Join(JoinNode),
  /// Aggregation.
  Aggregate(AggregateNode),
  /// Window evaluation.
  Window(WindowNode),
  /// Sort.
  Sort {
    /// Input rows.
    input: PlanId,
    /// Index into [`PlanRef::sort_key_li`].
    key_li: Range<u32>,
  },
  /// Row limit and offset.
  Limit {
    /// Input rows.
    input: PlanId,
    /// Row count.
    limit: Option<ExprId>,
    /// Skipped rows.
    offset: Option<ExprId>,
  },
  /// Duplicate removal.
  Distinct {
    /// Input rows.
    input: PlanId,
    /// `DISTINCT ON` expressions in [`PlanRef::expr_ref_li`].
    on_li: Range<u32>,
  },
  /// Set operation.
  SetOp {
    /// Operator.
    op: SetOpKind,
    /// Whether duplicates are kept.
    all: bool,
    /// Left input.
    left: PlanId,
    /// Right input.
    right: PlanId,
  },
  /// `INSERT`.
  Insert(InsertNode),
  /// `UPDATE`.
  Update(UpdateNode),
  /// `DELETE`.
  Delete(DeleteNode),
  /// `MERGE`.
  Merge(MergeNode),
  /// `COPY`.
  Copy(CopyNode),
  /// Validated DDL.
  Ddl(DdlNode),
  /// `EXPLAIN`.
  Explain(ExplainNode),
  /// `LATERAL` subquery marker.
  Lateral {
    /// Subquery plan, whose expression slots may reference the left input.
    input: PlanId,
    /// Number of enclosing scopes the subquery reads.
    depth: u16,
  },
  /// Placeholder for a recursive CTE reference, patched after binding.
  CteRef(PlanId),
}

impl PlanNode {
  /// Mode A scope bound onto this node, if any.
  pub fn scope_id(&self) -> Option<ScopeId> {
    match self {
      Self::Scan(scan) => scan.scope_id,
      Self::IndexScan(scan) => scan.scope_id,
      Self::Insert(insert) => insert.scope_id,
      Self::Update(update) => update.scope_id,
      Self::Delete(delete) => delete.scope_id,
      Self::Merge(merge) => merge.scope_id,
      Self::Copy(copy) => copy.scope_id,
      _ => None,
    }
  }
}

/// Owned flat plan produced by the binder.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlanIr {
  pub node_li: Vec<PlanNode>,
  pub expr_node_li: Vec<ExprNode>,
  pub expr_arg_li: Vec<ExprId>,
  pub expr_ty_li: Vec<ExprTy>,
  pub expr_ref_li: Vec<ExprId>,
  pub plan_ref_li: Vec<PlanId>,
  pub project_item_li: Vec<ProjectItem>,
  pub sort_key_li: Vec<SortKey>,
  pub agg_item_li: Vec<AggItem>,
  pub agg_ref_li: Vec<u32>,
  pub window_item_li: Vec<WindowItem>,
  pub window_ref_li: Vec<u32>,
  pub assignment_li: Vec<Assignment>,
  pub col_ref_li: Vec<ColId>,
  pub fk_scan_li: Vec<FkScan>,
  pub merge_when_li: Vec<MergeWhenPlan>,
  pub slot_li: Vec<Slot>,
  pub param_li: Vec<ParamInfo>,
  pub output_li: Vec<OutputCol>,
  pub source_li: Vec<SourceRef>,
  /// Plan nodes whose filter is a row-security `USING` predicate.
  pub rls_scan_li: Vec<PlanId>,
  /// Row-locking requests of the statement.
  pub lock_li: Vec<LockSpec>,
  /// `(UNION set operation, recursive CTE reference)` pairs.
  pub recursive_cte_li: Vec<(PlanId, PlanId)>,
  /// Data-modifying CTE roots executed once before the main query.
  pub dml_cte_li: Vec<(PlanId, Vec<SqlType>)>,
  pub name_li: Vec<Name>,
  pub func_name_li: Vec<Name>,
  pub func_name_index: Vec<Option<u32>>,
  pub root: PlanId,
  pub stmt_kind: StmtKind,
}

impl PlanIr {
  /// Empty plan.
  pub fn new() -> Self {
    Self::default()
  }

  /// Root node.
  #[inline]
  pub const fn root(&self) -> PlanId {
    self.root
  }

  /// Sets the root node.
  #[inline]
  pub fn with_root(mut self, root: PlanId) -> Self {
    self.root = root;
    self
  }

  /// Final output columns.
  #[inline]
  pub fn output_li(&self) -> &[OutputCol] {
    &self.output_li
  }

  /// Tables whose schema signature the plan pins.
  #[inline]
  pub fn source_li(&self) -> &[SourceRef] {
    &self.source_li
  }

  /// Inferred query parameters.
  #[inline]
  pub fn param_li(&self) -> &[ParamInfo] {
    &self.param_li
  }

  /// Runtime-resolved expression leaves.
  #[inline]
  pub fn slot_li(&self) -> &[Slot] {
    &self.slot_li
  }

  /// Names referenced by output and project items.
  #[inline]
  pub fn name_li(&self) -> &[Name] {
    &self.name_li
  }

  /// Canonical `pg_catalog` names of bound function calls.
  #[inline]
  pub fn func_name_li(&self) -> &[Name] {
    &self.func_name_li
  }

  /// Statement family.
  #[inline]
  pub const fn stmt_kind(&self) -> StmtKind {
    self.stmt_kind
  }

  /// Borrows a plan node.
  #[inline]
  pub fn node(&self, id: PlanId) -> Option<&PlanNode> {
    self.node_li.get(id.index())
  }

  /// Mutably borrows a plan node.
  #[inline]
  pub fn node_mut(&mut self, id: PlanId) -> Option<&mut PlanNode> {
    self.node_li.get_mut(id.index())
  }

  /// Static type recorded for an expression.
  #[inline]
  pub fn expr_ty(&self, id: ExprId) -> ExprTy {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .unwrap_or(ExprTy::UNKNOWN)
  }

  /// Builds the borrowed expression IR.
  #[inline]
  pub fn expr_ir(&self) -> ExprIr<'_> {
    ExprIr::new(&self.expr_node_li, &self.expr_arg_li)
  }

  /// Canonical name recorded for a function call expression.
  #[inline]
  pub fn func_name(&self, id: ExprId) -> Option<&str> {
    let index = (*self.func_name_index.get(id.index())?)?;
    self.func_name_li.get(index as usize).map(Name::as_str)
  }

  /// Borrows the complete plan as a static-capable view.
  #[inline]
  pub fn as_ref(&self) -> PlanRef<'_> {
    PlanRef {
      node_li: &self.node_li,
      expr: self.expr_ir(),
      expr_ty_li: &self.expr_ty_li,
      expr_ref_li: &self.expr_ref_li,
      plan_ref_li: &self.plan_ref_li,
      project_item_li: &self.project_item_li,
      sort_key_li: &self.sort_key_li,
      agg_item_li: &self.agg_item_li,
      agg_ref_li: &self.agg_ref_li,
      window_item_li: &self.window_item_li,
      window_ref_li: &self.window_ref_li,
      assignment_li: &self.assignment_li,
      col_ref_li: &self.col_ref_li,
      fk_scan_li: &self.fk_scan_li,
      merge_when_li: &self.merge_when_li,
      slot_li: &self.slot_li,
      param_li: &self.param_li,
      output_li: &self.output_li,
      source_li: &self.source_li,
      rls_scan_li: &self.rls_scan_li,
      lock_li: &self.lock_li,
      recursive_cte_li: &self.recursive_cte_li,
      dml_cte_li: &self.dml_cte_li,
      name_li: &self.name_li,
      func_name_index: &self.func_name_index,
      func_name_li: &self.func_name_li,
      root: self.root,
      stmt_kind: self.stmt_kind,
    }
  }
}

/// Borrowed plan view; all slices may come from read-only data.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanRef<'a> {
  /// Flat plan nodes.
  pub node_li: &'a [PlanNode],
  /// Flat expression nodes and arguments.
  pub expr: ExprIr<'a>,
  /// Expression types indexed by [`ExprId`].
  pub expr_ty_li: &'a [ExprTy],
  /// Explicit expression references used by plan nodes.
  pub expr_ref_li: &'a [ExprId],
  /// Plan references used by DML nodes.
  pub plan_ref_li: &'a [PlanId],
  /// Projection items.
  pub project_item_li: &'a [ProjectItem],
  /// Sort keys.
  pub sort_key_li: &'a [SortKey],
  /// Aggregate items.
  pub agg_item_li: &'a [AggItem],
  /// Aggregate references.
  pub agg_ref_li: &'a [u32],
  /// Window items.
  pub window_item_li: &'a [WindowItem],
  /// Window references.
  pub window_ref_li: &'a [u32],
  /// Assignments.
  pub assignment_li: &'a [Assignment],
  /// Column references.
  pub col_ref_li: &'a [ColId],
  /// Foreign-key validation scans.
  pub fk_scan_li: &'a [FkScan],
  /// `MERGE` clauses.
  pub merge_when_li: &'a [MergeWhenPlan],
  /// Runtime-resolved expression leaves.
  pub slot_li: &'a [Slot],
  /// Inferred parameters.
  pub param_li: &'a [ParamInfo],
  /// Final output columns.
  pub output_li: &'a [OutputCol],
  /// Pinned table versions.
  pub source_li: &'a [SourceRef],
  /// Plan nodes protected by a row-security `USING` barrier.
  pub rls_scan_li: &'a [PlanId],
  /// Row-locking requests attached to base-table scans.
  pub lock_li: &'a [LockSpec],
  /// `(UNION set operation, recursive CTE reference)` pairs.
  pub recursive_cte_li: &'a [(PlanId, PlanId)],
  /// Data-modifying CTE roots executed once before the main query.
  pub dml_cte_li: &'a [(PlanId, Vec<SqlType>)],
  /// Name table.
  pub name_li: &'a [Name],
  /// Mapping from [`ExprId`] to canonical function name slot.
  pub func_name_index: &'a [Option<u32>],
  /// Canonical function name table.
  pub func_name_li: &'a [Name],
  /// Root node.
  pub root: PlanId,
  /// Statement family.
  pub stmt_kind: StmtKind,
}

impl<'a> PlanRef<'a> {
  /// Borrows a plan node.
  #[inline]
  pub fn node(&self, id: PlanId) -> Option<&'a PlanNode> {
    self.node_li.get(id.index())
  }

  /// Whether `id` is a scan whose filter is a row-security predicate.
  #[inline]
  pub fn is_rls_scan(&self, id: PlanId) -> bool {
    self.rls_scan_li.contains(&id)
  }

  /// Whether residual GIN predicates may be elided for `scan_id`.
  ///
  /// Callers test the scan that consumes the candidate handles, never the
  /// outer `Filter` that owns the conjunct: a row-security scan must keep its
  /// predicate so elision cannot cross the security barrier.
  #[inline]
  pub fn gin_elision_allowed(&self, scan_id: PlanId) -> bool {
    !self.is_rls_scan(scan_id)
  }

  /// Recursive CTE reference of a `UNION` set operation, if any.
  #[inline]
  pub fn recursive_cte_ref(&self, id: PlanId) -> Option<PlanId> {
    self
      .recursive_cte_li
      .iter()
      .find_map(|(setop, reference)| (*setop == id).then_some(*reference))
  }

  /// Static type recorded for an expression.
  #[inline]
  pub fn expr_ty(&self, id: ExprId) -> ExprTy {
    self
      .expr_ty_li
      .get(id.index())
      .copied()
      .unwrap_or(ExprTy::UNKNOWN)
  }

  /// Resolves an output column name.
  #[inline]
  pub fn output_name(&self, index: usize) -> Option<&'a str> {
    let col = self.output_li.get(index)?;
    self.name_li.get(col.name_id as usize).map(Name::as_str)
  }

  /// Resolves a name table entry.
  #[inline]
  pub fn name(&self, name_id: u32) -> &'a str {
    self
      .name_li
      .get(name_id as usize)
      .map(Name::as_str)
      .unwrap_or("")
  }

  /// Canonical name recorded for a function call expression.
  #[inline]
  pub fn func_name(&self, id: ExprId) -> Option<&'a str> {
    let index = (*self.func_name_index.get(id.index())?)?;
    self.func_name_li.get(index as usize).map(Name::as_str)
  }

  /// Reads one aggregate reference.
  #[inline]
  pub fn agg_item(&self, agg_ref_index: u32) -> Option<&'a AggItem> {
    let index = self.agg_ref_li.get(agg_ref_index as usize)?;
    self.agg_item_li.get(*index as usize)
  }

  /// Reads one window reference.
  #[inline]
  pub fn window_item(&self, window_ref_index: u32) -> Option<&'a WindowItem> {
    let index = self.window_ref_li.get(window_ref_index as usize)?;
    self.window_item_li.get(*index as usize)
  }
}

// --- builder helpers -------------------------------------------------------

impl PlanIr {
  /// Records that `setop` is the `UNION` of recursive CTE `reference`.
  pub fn mark_recursive_cte(&mut self, setop: PlanId, reference: PlanId) {
    if !self.recursive_cte_li.contains(&(setop, reference)) {
      self.recursive_cte_li.push((setop, reference));
    }
  }

  /// Records one row-locking request.
  pub fn push_lock(&mut self, lock: LockSpec) {
    if !self.lock_li.contains(&lock) {
      self.lock_li.push(lock);
    }
  }

  /// Records that `id` carries a row-security `USING` predicate in its filter.
  pub fn mark_rls_scan(&mut self, id: PlanId) {
    if !self.rls_scan_li.contains(&id) {
      self.rls_scan_li.push(id);
    }
  }

  /// Appends one plan node.
  pub fn push_node(&mut self, node: PlanNode) -> Result<PlanId> {
    let id = PlanId(
      u32::try_from(self.node_li.len())
        .map_err(|_| Error::Internal("plan node count exceeds u32"))?,
    );
    self.node_li.push(node);
    Ok(id)
  }

  /// Appends one expression node and its type.
  pub fn push_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId> {
    let id = ExprId(
      u32::try_from(self.expr_node_li.len())
        .map_err(|_| Error::Internal("expression count exceeds u32"))?,
    );
    self.expr_node_li.push(node);
    self.expr_ty_li.push(ty);
    self.func_name_index.push(None);
    Ok(id)
  }

  /// Records the canonical `pg_catalog` name of a function call.
  pub fn set_func_name(&mut self, expr: ExprId, name: &str) -> Result<()> {
    let name_id = u32::try_from(self.func_name_li.len())
      .map_err(|_| Error::Internal("function name count exceeds u32"))?;
    self.func_name_li.push(Name::from(name));
    let slot = self
      .func_name_index
      .get_mut(expr.index())
      .ok_or(Error::Internal("function expression vanished"))?;
    *slot = Some(name_id);
    Ok(())
  }

  /// Appends one runtime-resolved leaf.
  pub fn push_slot(&mut self, slot: Slot) -> Result<u32> {
    let id =
      u32::try_from(self.slot_li.len()).map_err(|_| Error::Internal("slot count exceeds u32"))?;
    self.slot_li.push(slot);
    Ok(id)
  }

  /// Appends one name.
  pub fn push_name(&mut self, text: &str) -> Result<u32> {
    let id =
      u32::try_from(self.name_li.len()).map_err(|_| Error::Internal("name count exceeds u32"))?;
    self.name_li.push(Name::from(text));
    Ok(id)
  }

  /// Appends one explicit expression reference.
  pub fn push_expr_ref(&mut self, expr: ExprId) -> Result<u32> {
    let id = u32::try_from(self.expr_ref_li.len())
      .map_err(|_| Error::Internal("expression reference count exceeds u32"))?;
    self.expr_ref_li.push(expr);
    Ok(id)
  }

  /// Appends one plan reference.
  pub fn push_plan_ref(&mut self, plan: PlanId) -> Result<u32> {
    let id = u32::try_from(self.plan_ref_li.len())
      .map_err(|_| Error::Internal("plan reference count exceeds u32"))?;
    self.plan_ref_li.push(plan);
    Ok(id)
  }

  /// Appends one column reference.
  pub fn push_col_ref(&mut self, col: ColId) -> Result<u32> {
    let id = u32::try_from(self.col_ref_li.len())
      .map_err(|_| Error::Internal("column reference count exceeds u32"))?;
    self.col_ref_li.push(col);
    Ok(id)
  }

  /// Appends one projection item.
  pub fn push_project_item(&mut self, item: ProjectItem) -> Result<u32> {
    let id = u32::try_from(self.project_item_li.len())
      .map_err(|_| Error::Internal("project item count exceeds u32"))?;
    self.project_item_li.push(item);
    Ok(id)
  }

  /// Appends one sort key.
  pub fn push_sort_key(&mut self, key: SortKey) -> Result<u32> {
    let id = u32::try_from(self.sort_key_li.len())
      .map_err(|_| Error::Internal("sort key count exceeds u32"))?;
    self.sort_key_li.push(key);
    Ok(id)
  }

  /// Appends one aggregate item and returns its index.
  pub fn push_agg_item(&mut self, item: AggItem) -> Result<u32> {
    let id = u32::try_from(self.agg_item_li.len())
      .map_err(|_| Error::Internal("aggregate count exceeds u32"))?;
    self.agg_item_li.push(item);
    Ok(id)
  }

  /// Appends one aggregate reference.
  pub fn push_agg_ref(&mut self, index: u32) -> Result<u32> {
    let id = u32::try_from(self.agg_ref_li.len())
      .map_err(|_| Error::Internal("aggregate reference count exceeds u32"))?;
    self.agg_ref_li.push(index);
    Ok(id)
  }

  /// Appends one window item and returns its index.
  pub fn push_window_item(&mut self, item: WindowItem) -> Result<u32> {
    let id = u32::try_from(self.window_item_li.len())
      .map_err(|_| Error::Internal("window item count exceeds u32"))?;
    self.window_item_li.push(item);
    Ok(id)
  }

  /// Appends one window reference.
  pub fn push_window_ref(&mut self, index: u32) -> Result<u32> {
    let id = u32::try_from(self.window_ref_li.len())
      .map_err(|_| Error::Internal("window reference count exceeds u32"))?;
    self.window_ref_li.push(index);
    Ok(id)
  }

  /// Appends one assignment.
  pub fn push_assignment(&mut self, assignment: Assignment) -> Result<u32> {
    let id = u32::try_from(self.assignment_li.len())
      .map_err(|_| Error::Internal("assignment count exceeds u32"))?;
    self.assignment_li.push(assignment);
    Ok(id)
  }

  /// Appends one foreign-key validation scan.
  pub fn push_fk_scan(&mut self, scan: FkScan) -> Result<u32> {
    let id = u32::try_from(self.fk_scan_li.len())
      .map_err(|_| Error::Internal("foreign-key scan count exceeds u32"))?;
    self.fk_scan_li.push(scan);
    Ok(id)
  }

  /// Appends one `MERGE` clause.
  pub fn push_merge_when(&mut self, when: MergeWhenPlan) -> Result<u32> {
    let id = u32::try_from(self.merge_when_li.len())
      .map_err(|_| Error::Internal("MERGE clause count exceeds u32"))?;
    self.merge_when_li.push(when);
    Ok(id)
  }

  /// Appends one output column.
  pub fn push_output(&mut self, col: OutputCol) {
    self.output_li.push(col);
  }

  /// Appends one pinned source, skipping an identical entry.
  pub fn push_source(&mut self, source: SourceRef) {
    if !self.source_li.contains(&source) {
      self.source_li.push(source);
    }
  }

  /// Marks the current length of the expression reference list.
  #[inline]
  pub fn mark_expr_ref(&self) -> usize {
    self.expr_ref_li.len()
  }

  /// Marks the current length of the plan reference list.
  #[inline]
  pub fn mark_plan_ref(&self) -> usize {
    self.plan_ref_li.len()
  }

  /// Marks the current length of the column reference list.
  #[inline]
  pub fn mark_col_ref(&self) -> usize {
    self.col_ref_li.len()
  }

  /// Marks the current length of the sort key list.
  #[inline]
  pub fn mark_sort_key(&self) -> usize {
    self.sort_key_li.len()
  }

  /// Marks the current length of the aggregate reference list.
  #[inline]
  pub fn mark_agg_ref(&self) -> usize {
    self.agg_ref_li.len()
  }

  /// Marks the current length of the window reference list.
  #[inline]
  pub fn mark_window_ref(&self) -> usize {
    self.window_ref_li.len()
  }

  /// Marks the current length of the project item list.
  #[inline]
  pub fn mark_project_item(&self) -> usize {
    self.project_item_li.len()
  }

  /// Marks the current length of the assignment list.
  #[inline]
  pub fn mark_assignment(&self) -> usize {
    self.assignment_li.len()
  }

  /// Marks the current length of the foreign-key scan list.
  #[inline]
  pub fn mark_fk_scan(&self) -> usize {
    self.fk_scan_li.len()
  }

  /// Marks the current length of the `MERGE` clause list.
  #[inline]
  pub fn mark_merge_when(&self) -> usize {
    self.merge_when_li.len()
  }

  /// Converts a marked start index into a `u32` range ending at `end`.
  pub fn range_to(&self, start: usize, end: usize) -> Result<Range<u32>> {
    Ok(
      u32::try_from(start).map_err(|_| Error::Internal("range start exceeds u32"))?
        ..u32::try_from(end).map_err(|_| Error::Internal("range end exceeds u32"))?,
    )
  }

  /// Converts a marked start index into a range ending at the expression tail.
  pub fn range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.expr_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the plan reference tail.
  pub fn plan_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.plan_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the column reference tail.
  pub fn col_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.col_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the sort key tail.
  pub fn sort_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.sort_key_li.len())
  }

  /// Converts a marked start index into a range ending at the aggregate reference tail.
  pub fn agg_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.agg_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the window reference tail.
  pub fn window_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.window_ref_li.len())
  }

  /// Converts a marked start index into a range ending at the project item tail.
  pub fn project_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.project_item_li.len())
  }

  /// Converts a marked start index into a range ending at the assignment tail.
  pub fn assignment_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.assignment_li.len())
  }

  /// Converts a marked start index into a range ending at the foreign-key scan tail.
  pub fn fk_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.fk_scan_li.len())
  }

  /// Converts a marked start index into a range ending at the `MERGE` clause tail.
  pub fn merge_range_tail(&self, start: usize) -> Result<Range<u32>> {
    self.range_to(start, self.merge_when_li.len())
  }
}
