//! Plan node variants and the joins, scans and projections they carry.

use core::{mem::size_of, ops::Range};

use anydb_base::{ColId, DatabaseId, IndexId, OwnedDatum, TableId, TierPolicy, Tso};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::ExprId;
use anydb_spi_tenant::CapMask;
use anydb_spi_type::SqlType;
use anydb_sql_ir::{JoinKind, NullOrder, SetOpKind, SortDir};
use hipstr::LocalHipStr;

use super::{
  dml::{CopyNode, DdlNode, DeleteNode, ExplainNode, InsertNode, MergeNode, UpdateNode},
  slot::PlanId,
  vec_heap_bytes,
};
use crate::opt::index::{CoveringCheck, build_covering_scan_plan};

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
  /// DDL such as org, publication or subscription management.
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

/// One key of an ordering a scan can produce physically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanOrderKey {
  /// Column identifier.
  pub col_id: ColId,
  /// Sort direction of the physical scan.
  pub dir: SortDir,
  /// Null placement of the physical scan.
  pub null_order: NullOrder,
  /// Whether the column may contain `NULL`.
  pub nullable: bool,
}

/// One complete ordering a scan can emit without a blocking sort.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanOrder {
  /// Key sequence in scan output order.
  pub key_li: Vec<ScanOrderKey>,
}

fn order_heap_bytes(order_li: &[ScanOrder]) -> usize {
  size_of_val(order_li)
    + order_li
      .iter()
      .map(|order| order.key_li.capacity() * size_of::<ScanOrderKey>())
      .sum::<usize>()
}

/// Built-in `TABLESAMPLE` method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableSampleMethod {
  /// Row-level Bernoulli sampling.
  Bernoulli,
  /// Range-level system sampling.
  System,
  /// One sampled row per physical key range.
  Regions,
}

/// `TABLESAMPLE` plan attached to a base-table scan node.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSamplePlan {
  /// Sampling method.
  pub method: TableSampleMethod,
  /// Percentage expression in `0..=100` for `BERNOULLI` / `SYSTEM`.
  pub rate: Option<ExprId>,
  /// Optional `REPEATABLE` seed expression.
  pub repeatable: Option<ExprId>,
}

/// Converts one evaluated sampling argument datum into its `f64` value.
///
/// `None` marks datums without a sampling conversion, including `NULL`, text,
/// and the wide 128-bit integers. Integer and float branches borrow the datum
/// without allocating; the `Numeric` branch delegates to `to_f64_lossy`, which
/// may allocate heap memory for fractional or wide decimals.
pub fn sample_datum_f64(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float8(value) => Some(*value),
    OwnedDatum::Float4(value) => Some(f64::from(*value)),
    OwnedDatum::Int1(value) => Some(f64::from(*value)),
    OwnedDatum::Int2(value) => Some(f64::from(*value)),
    OwnedDatum::Int4(value) => Some(f64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value as f64),
    OwnedDatum::Uint1(value) => Some(f64::from(*value)),
    OwnedDatum::Uint2(value) => Some(f64::from(*value)),
    OwnedDatum::Uint4(value) => Some(f64::from(*value)),
    OwnedDatum::Uint8(value) => Some(*value as f64),
    OwnedDatum::Numeric(value) => value.to_f64_lossy(),
    _ => None,
  }
}

/// Base-table scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanNode {
  /// Scanned table.
  pub table_id: TableId,
  /// Pinned schema signature.
  pub schema_sig: u64,
  /// Index into `PlanRef::col_ref_li`.
  pub col_li: Range<u32>,
  /// Row slot of the leading primary-key column; `None` without a primary key.
  pub key_slot: Option<u32>,
  /// Requested implicit system columns.
  pub sys_col_li: Vec<SystemColumn>,
  /// Row filter, including row security.
  pub filter: Option<ExprId>,
  /// Physical placement copied from the catalog descriptor.
  pub tier_policy: TierPolicy,
  /// Orderings this scan can emit without a blocking sort.
  pub order_li: Vec<ScanOrder>,
}

impl ScanNode {
  /// Heap bytes behind the boxed scan payload.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>() + vec_heap_bytes(&self.sys_col_li) + order_heap_bytes(&self.order_li)
  }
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
  /// Index into `PlanRef::col_ref_li`, key columns first.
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
  /// Orderings this scan can emit without a blocking sort.
  pub order_li: Vec<ScanOrder>,
}

/// Where a covering index scan obtains one projected column value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoveringSource {
  /// Reconstructed from an index key column.
  Key {
    /// Zero-based position in `IndexMeta::key_col_li`.
    key_pos: usize,
    /// Zero-based position in `CoveringScanPlan::need_key_pos_li`.
    buf_pos: usize,
  },
  /// Reconstructed from an index `INCLUDE` column.
  Include {
    /// Zero-based position in `IndexMeta::include_col_li`.
    include_pos: usize,
    /// Zero-based position in `CoveringScanPlan::need_include_pos_li`.
    buf_pos: usize,
  },
}

/// One projected slot described for a covering index scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoveringColSpec {
  /// Column identifier in the base table.
  pub col_id: ColId,
  /// Declared SQL type in the base table.
  pub sql_type: SqlType,
  /// Declared numeric scale for `numeric(p, s)` columns.
  pub numeric_scale: Option<u16>,
  /// Source inside the index entry, or `None` when the slot is unreferenced.
  pub source: Option<CoveringSource>,
}

/// Shared covering-scan projection descriptor used by planning and execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoveringScanPlan {
  /// Output columns in scan projection order.
  pub col_li: Vec<CoveringColSpec>,
  /// Sorted, deduplicated key positions decoded from each index key.
  pub need_key_pos_li: Vec<usize>,
  /// Sorted, deduplicated `INCLUDE` positions decoded from each index value.
  pub need_include_pos_li: Vec<usize>,
  /// Whether any `INCLUDE` column is needed.
  pub needs_include: bool,
}

impl IndexScanNode {
  /// Heap bytes behind the boxed index-scan payload.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>() + vec_heap_bytes(&self.sys_col_li) + order_heap_bytes(&self.order_li)
  }

  /// Builds the shared covering-scan projection when this node can read the
  /// index without touching the base table.
  pub fn covering_scan_plan(
    &self,
    table: &TableMeta,
    index: &IndexMeta,
    projection_li: &[ColId],
    used_slot_li: Option<&[usize]>,
    has_lock: bool,
  ) -> Option<CoveringScanPlan> {
    if !self.index_only {
      return None;
    }
    build_covering_scan_plan(&CoveringCheck {
      table,
      index,
      projection_li,
      used_slot_li,
      sys_col_li: &self.sys_col_li,
      has_lock,
    })
  }
}

/// Bound view scan.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewScanNode {
  /// View identifier inside the catalog view.
  pub view_id: u32,
  /// Width of the view's output row.
  pub col_len: u32,
  /// Row filter.
  pub filter: Option<ExprId>,
}

/// Scan of one synthesized system or billing view.
///
/// The executor synthesizes rows from catalog metadata and usage counters
/// instead of reading storage, so the node carries the filters the synthesizer
/// needs: the view OID, the caller's administrative scope, the database the
/// session may read and an optional bucket time range.
#[derive(Debug, Clone, PartialEq)]
pub struct SysViewScanNode {
  /// Registered virtual relation identifier.
  pub view_id: u32,
  /// Width of the synthesized output row.
  pub col_len: u32,
  /// Capability mask of the caller.
  pub cap_mask: CapMask,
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
  /// Read only hot rows from KV storage.
  #[default]
  HotKv,
  /// Read only archived cold segments.
  ColdSegment,
  /// Merge hot KV rows with cold segments.
  HybridUnion {
    /// Timestamp separating hot from archived rows.
    cold_watermark_ts: Tso,
  },
}

/// Literal row source.
#[derive(Debug, Clone, PartialEq)]
pub struct ValuesNode {
  /// Index into `PlanRef::expr_ref_li` in row-major order.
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
  /// Index into `PlanRef::expr_ref_li`.
  pub group_li: Range<u32>,
  /// Index into `PlanRef::agg_ref_li`.
  pub agg_li: Range<u32>,
  /// Group filter.
  pub having: Option<ExprId>,
  /// `GROUPING SETS` alternatives, each listing positions in `group_li`.
  ///
  /// Empty means one implicit set containing every grouping expression.
  pub grouping_set_li: Vec<Vec<u32>>,
}

impl AggregateNode {
  /// Heap bytes behind the boxed aggregation payload.
  ///
  /// `CUBE` and `ROLLUP` grow one inner vector per column, so every inner
  /// buffer is charged beside the outer one.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.grouping_set_li)
      + self
        .grouping_set_li
        .iter()
        .map(vec_heap_bytes)
        .sum::<usize>()
  }
}

/// Window node.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowNode {
  /// Input rows.
  pub input: PlanId,
  /// Index into `PlanRef::window_ref_li`.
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
  /// Index into `PlanRef::expr_ref_li`.
  pub arg_li: Range<u32>,
  /// Whether `WITH ORDINALITY` was present.
  pub ordinality: bool,
  /// Number of output columns including the ordinality column.
  pub col_len: u32,
  /// Column definitions for a `json[b]_to_record[set]` call.
  pub col_def_li: Vec<(LocalHipStr<'static>, SqlType)>,
}

impl TableFuncNode {
  /// Heap bytes behind the boxed table-function payload.
  ///
  /// A name charges its backend capacity, which bills the inline buffer of a
  /// short name too; the bound errs high on purpose.
  pub fn heap_bytes(&self) -> usize {
    size_of::<Self>()
      + vec_heap_bytes(&self.col_def_li)
      + self
        .col_def_li
        .iter()
        .map(|(name, _)| name.capacity())
        .sum::<usize>()
      + self
        .ext_func_name
        .as_ref()
        .map_or(0, |name| name.capacity())
  }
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
  SysViewScan(Box<SysViewScanNode>),
  /// Literal rows.
  Values(ValuesNode),
  /// Table function.
  TableFunc(Box<TableFuncNode>),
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
    /// Index into `PlanRef::project_item_li`.
    item_li: Range<u32>,
  },
  /// Join.
  Join(JoinNode),
  /// Aggregation.
  Aggregate(Box<AggregateNode>),
  /// Window evaluation.
  Window(WindowNode),
  /// Sort.
  Sort {
    /// Input rows.
    input: PlanId,
    /// Index into `PlanRef::sort_key_li`.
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
    /// Sort keys identifying peer rows for `FETCH FIRST ... WITH TIES`.
    ties: Option<Range<u32>>,
  },
  /// Duplicate removal.
  Distinct {
    /// Input rows.
    input: PlanId,
    /// `DISTINCT ON` expressions in `PlanRef::expr_ref_li`.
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
  Copy(Box<CopyNode>),
  /// Validated DDL.
  Ddl(Box<DdlNode>),
  /// `EXPLAIN`.
  Explain(Box<ExplainNode>),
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

const _: () = assert!(size_of::<PlanNode>() <= 32);

impl PlanNode {
  /// Heap bytes behind the node payload.
  ///
  /// The node table charges one pointer per boxed variant and covers every
  /// inline variant through the enum slot, so a byte-bound cache adds the
  /// boxed struct together with the vectors and owned text it holds.
  pub fn heap_bytes(&self) -> usize {
    match self {
      Self::Scan(node) => node.heap_bytes(),
      Self::IndexScan(node) => node.heap_bytes(),
      Self::SysViewScan(_) => size_of::<SysViewScanNode>(),
      Self::TableFunc(node) => node.heap_bytes(),
      Self::Aggregate(node) => node.heap_bytes(),
      Self::Insert(node) => node.heap_bytes(),
      Self::Update(node) => node.heap_bytes(),
      Self::Delete(node) => node.heap_bytes(),
      Self::Merge(node) => node.heap_bytes(),
      Self::Copy(_) => size_of::<CopyNode>(),
      Self::Ddl(node) => node.heap_bytes(),
      Self::Explain(node) => node.heap_bytes(),
      // Inline variants already cost their full size inside the node slot.
      _ => 0,
    }
  }
}
