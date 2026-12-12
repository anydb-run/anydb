//! Plan node variants and the joins, scans and projections they carry.

use core::ops::Range;

use anydb_base::{DatabaseId, IndexId, RoleScope, ScopeId, SqlType, TableId, TierPolicy, Tso};
use anydb_expr::ExprId;
use anydb_sql_ir::{JoinKind, NullOrder, SetOpKind, SortDir};
use hipstr::LocalHipStr;

use super::{
  dml::{CopyNode, DdlNode, DeleteNode, ExplainNode, InsertNode, MergeNode, UpdateNode},
  slot::PlanId,
};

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

/// One implicit system column exposed by every table relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemColumn {
  /// `tableoid`: the PostgreSQL OID of the table.
  TableOid,
  /// `xmin`: the inserting transaction id.
  Xmin,
  /// `xmax`: the deleting or updating transaction id.
  Xmax,
  /// `cmin`: the inserting command id.
  Cmin,
  /// `cmax`: the deleting or updating command id.
  Cmax,
  /// `ctid`: the row handle.
  Ctid,
}

impl SystemColumn {
  /// Every implicit system column in the order a DML `RETURNING` row appends
  /// them after the user columns.
  pub const ALL: [Self; 6] = [
    Self::TableOid,
    Self::Xmin,
    Self::Xmax,
    Self::Cmin,
    Self::Cmax,
    Self::Ctid,
  ];

  /// Column name.
  pub const fn name(self) -> &'static str {
    match self {
      Self::TableOid => "tableoid",
      Self::Xmin => "xmin",
      Self::Xmax => "xmax",
      Self::Cmin => "cmin",
      Self::Cmax => "cmax",
      Self::Ctid => "ctid",
    }
  }

  /// Column type.
  pub const fn sql_type(self) -> SqlType {
    match self {
      Self::TableOid => SqlType::Oid,
      Self::Xmin | Self::Xmax | Self::Cmin | Self::Cmax => SqlType::Xid,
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
  /// Row slot of the leading primary-key column; `None` without a primary key.
  pub key_slot: Option<u32>,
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
  /// Row slot of the leading index key column; `None` when the index has no key.
  pub key_slot: Option<u32>,
  /// Requested implicit system columns.
  pub sys_col_li: Vec<SystemColumn>,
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
  /// Registered virtual relation identifier.
  pub view_id: u32,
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
  /// Column definitions for a `json[b]_to_record[set]` call.
  pub col_def_li: Vec<(LocalHipStr<'static>, SqlType)>,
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
  /// `generate_subscripts(array, dimension)`.
  GenerateSubscripts,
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
  /// `json_each(json)` preserving the original key order and literal text.
  JsonEach,
  /// `json_to_record(json)`.
  JsonToRecord,
  /// `json_to_recordset(json)`.
  JsonToRecordset,
  /// `jsonb_to_record(jsonb)`.
  JsonbToRecord,
  /// `jsonb_to_recordset(jsonb)`.
  JsonbToRecordset,
  /// Registered extension set-returning function.
  ExtSrf,
}

/// One flat plan node.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanNode {
  /// One row with no columns, used by `SELECT` without `FROM`.
  SingleRow,
  /// Base-table scan.
  Scan(Box<ScanNode>),
  /// Index scan.
  IndexScan(Box<IndexScanNode>),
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
  Insert(Box<InsertNode>),
  /// `UPDATE`.
  Update(Box<UpdateNode>),
  /// `DELETE`.
  Delete(Box<DeleteNode>),
  /// `MERGE`.
  Merge(Box<MergeNode>),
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
