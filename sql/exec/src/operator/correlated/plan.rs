use super::*;
use super::exists::{ExistsKey, ExistsRowMap};
use super::exists_int::{ExistsIntKey, ExistsIntTable};

/// Outer-row key extractor used by hash-decorrelated correlated subqueries.
#[derive(Clone)]
pub enum OuterKeyExpr {
  /// Direct read of enclosing row column `col_slot`.
  Col(usize),
  /// General expression evaluated while `outer` holds the enclosing row.
  Expr(ScalarExpr),
}

/// Layout of a pre-aggregated inner stream feeding a `HashExists` table.
///
/// Each input row is already grouped by inner correlation key:
/// - `Dedupe` mode (`min_col` / `max_col` are `None`): correlation keys only.
/// - `MinMax` mode (`min_col` / `max_col` are `Some`): correlation keys plus
///   `MIN(inner_col)` and `MAX(inner_col)` for exact `<>` 3VL probing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistsPartialAgg {
  /// Output column indices holding the inner correlation keys.
  pub key_col_li: Vec<usize>,
  /// Output column index holding `MIN(inner_col)` in `MinMax` mode.
  pub min_col: Option<usize>,
  /// Output column index holding `MAX(inner_col)` in `MinMax` mode.
  pub max_col: Option<usize>,
}

/// Single-pass hash set state for a decorrelated `EXISTS` subquery.
pub struct DecorrelatedExists<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Populated on the first outer batch from `inner` when there is no residual.
  pub set: Option<HashSet<ExistsKey>>,
  /// Inner column projections stored per key when a residual predicate exists.
  pub payload_li: Vec<ScalarExpr>,
  /// Residual predicate evaluated over compact inner payloads and outer refs.
  pub residual: Option<Predicate>,
  /// Deduplicated compact inner rows keyed by encoded correlation key.
  pub row_map: Option<ExistsRowMap>,
  /// Pre-aggregated inner stream layout when `PartialAgg` was pushed into the inner scan.
  pub partial_agg: Option<ExistsPartialAgg>,
  /// Outer-driven primary-key prefix probe when the inner scan is a base table
  /// whose correlation keys cover a leading primary-key prefix.
  pub(crate) prefix_probe: Option<Box<PkExistsProbe<B>>>,
  /// Exact single-column integer key domain when both correlation sides share
  /// a lossless `i64` domain (`Int1/Int2/Int4/Int8` or `Date`).
  pub(crate) int_key_kind: Option<ExistsIntKey>,
  /// Compact `i64`-keyed table populated instead of `set` / `row_map` when the
  /// key (and optional `<>` residual) qualify for the integer fast path.
  pub(crate) int_table: Option<ExistsIntTable>,
  /// Cumulative distinct outer keys seen by a non-point `prefix_probe`, kept
  /// independent of cache eviction to trigger the adaptive hash switch.
  pub(crate) seen_prefix_key_cnt: usize,
  /// Set after an adaptive `prefix_probe -> HashExists` switch triggers
  /// `Error::WorkMemExceeded`, keeping probing on `prefix_probe`.
  pub(crate) hash_fallback_disabled: bool,
}

/// Inline storage for encoded scalar correlation keys.
///
/// Most scalar subqueries correlate on one or two fixed-width columns, so the
/// whole key fits inline without a per-group heap allocation.
pub type ScalarAggKey = SmallVec<[u8; 64]>;

/// Cached finalized `[group..., agg...]` rows keyed by non-null correlation key.
pub type ResultAggMap = HashMap<ScalarAggKey, Option<Vec<OwnedDatum>>>;
pub(super) type GroupAggStateMap = HashMap<ScalarAggKey, (Vec<OwnedDatum>, GroupState)>;

/// Single-pass hash-grouped aggregate state for a decorrelated scalar subquery.
pub struct DecorrelatedScalarAgg<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Optional `GROUP BY` expressions aligned with correlation keys.
  pub group_expr_li: Vec<ScalarExpr>,
  /// Aggregate specifications inside the subquery.
  pub agg_li: Vec<AggSpec>,
  /// Declared output types of `agg_li`.
  pub agg_out_ty: Vec<SqlType>,
  /// Optional `HAVING` predicate evaluated over finalized `[group..., agg...]` slots.
  pub having: Option<Predicate>,
  /// Optional scalar projection applied to finalized aggregate columns.
  pub top_project: Option<ScalarExpr>,
  /// Whether `top_project` references an enclosing `OuterRef`.
  pub top_project_uses_outer: bool,
  /// Cached scalar results keyed by encoded non-null correlation tuple.
  pub result_map: Option<HashMap<ScalarAggKey, OwnedDatum>>,
  /// Cached finalized `[group..., agg...]` rows when `top_project` uses an outer ref.
  pub result_agg_map: Option<ResultAggMap>,
  /// Result when no inner row matches or any outer key is `NULL`.
  pub empty_value: OwnedDatum,
  /// Empty-group finalized row when `top_project` uses an outer ref.
  pub empty_agg_row: Option<Vec<OwnedDatum>>,
  /// Whether probing only compares direct outer key columns and never reads
  /// the enclosing-row stack, so it can run without async key evaluation.
  pub fast_probe: bool,
  /// Region-side partial aggregate layout returned by the inner scan leaf.
  pub partial_layout: Option<PartialAggLayout>,
}

/// Group summary for ordered `ANY` / `ALL` comparisons (`<`, `<=`, `>`, `>=`).
#[derive(Clone, Default)]
pub(super) struct ExtremeGroup {
  pub(super) min: Option<OwnedDatum>,
  pub(super) max: Option<OwnedDatum>,
  pub(super) has_null: bool,
}

/// Group summary for `<> ANY` and `= ALL` comparisons (`O(1)` distinct tracking).
#[derive(Clone, Default)]
pub(super) struct DistinctTwoGroup {
  pub(super) first: Option<OwnedDatum>,
  pub(super) second: Option<OwnedDatum>,
  pub(super) has_null: bool,
}

/// Group element list for pattern `ANY` / `ALL` comparisons (`LIKE`, `~`, etc.).
#[derive(Clone, Default)]
pub(super) struct PatternGroup {
  pub(super) val_li: Vec<OwnedDatum>,
  pub(super) has_null: bool,
}

pub(super) enum QuantifiedStrategy {
  /// `<`, `<=`, `>`, `>=` (`op_code` 2..=5).
  Extreme(HashMap<Vec<u8>, ExtremeGroup>),
  /// `<> ANY` / `= ALL` (`op_code` 0..=1).
  TwoDistinct(HashMap<Vec<u8>, DistinctTwoGroup>),
  /// `LIKE`, `ILIKE`, `~`, `~*` (`op_code` 6..=13).
  Pattern(HashMap<Vec<u8>, PatternGroup>),
}

/// Initialized runtime state for [`DecorrelatedQuantified`].
pub struct DecorrelatedQuantifiedState {
  pub(super) strategy: QuantifiedStrategy,
}

/// Single-pass hash-grouped state for a decorrelated `ANY` / `ALL` subquery.
pub struct DecorrelatedQuantified<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions (empty for uncorrelated `ANY`/`ALL`).
  pub inner_corr_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_corr_key_li`.
  pub outer_corr_key_li: Vec<OuterKeyExpr>,
  /// Inner candidate value expression.
  pub inner_val: ScalarExpr,
  /// Target comparison element type (`SqlType::Unknown` skips casting).
  pub elem_ty: SqlType,
  /// Wire operator code (`0..=13`).
  pub op_code: i32,
  /// `true` for `ALL`, `false` for `ANY`.
  pub all: bool,
  /// Memory budget for materialized groups.
  pub work_mem: usize,
  /// Populated on the first outer row.
  pub state: Option<Box<DecorrelatedQuantifiedState>>,
}

/// Hash partition count for spilled `IN` / `ROW IN` probe indexes.
pub(super) const IN_PART_CNT: u16 = 16;
/// Dedicated partition for partial-null tuples in uncorrelated `ROW IN` spills.
pub(super) const IN_PARTIAL_NULL_PART: u16 = IN_PART_CNT;
/// Rows buffered per partition before sealing one spill run.
pub(super) const IN_SPILL_BATCH_ROW_CNT: usize = 256;

/// One correlation group tracked by [`InProbeIndex`].
pub(super) struct InGroup {
  pub(super) corr_key: SmallVec<[OwnedDatum; 2]>,
  pub(super) has_any_row: bool,
  pub(super) has_all_null_val: bool,
  pub(super) full_entry_li: Vec<u32>,
  pub(super) partial_masks: SmallVec<[u64; 2]>,
  pub(super) partial_entry_li: Vec<u32>,
}

/// One deduplicated non-null candidate tuple in [`InProbeIndex`].
pub(super) struct InFullEntry {
  pub(super) group_id: u32,
  pub(super) val_li: SmallVec<[OwnedDatum; 2]>,
}

/// One deduplicated partial-null candidate tuple in [`InProbeIndex`].
pub(super) struct InPartialEntry {
  pub(super) group_id: u32,
  pub(super) mask: u64,
  pub(super) val_li: SmallVec<[OwnedDatum; 2]>,
}

pub(super) type BucketMap = HashMap<u64, SmallVec<[u32; 1]>>;

/// Resident hash index for one partition (or the entire inner set) of `IN` / `ROW IN`.
pub(super) struct InProbeIndex {
  pub(super) val_width: usize,
  pub(super) groups: Vec<InGroup>,
  pub(super) group_buckets: BucketMap,
  pub(super) full_entries: Vec<InFullEntry>,
  pub(super) full_buckets: BucketMap,
  pub(super) partial_entries: Vec<InPartialEntry>,
  pub(super) partial_buckets: BucketMap,
  pub(super) lazy_full_proj: HashMap<u64, BucketMap>,
  pub(super) used_byte: usize,
}

/// Spilled hash-partitioned state when the inner `IN` / `ROW IN` set exceeds `work_mem`.
pub(super) struct DecorrelatedInSpill {
  pub(super) val_width: usize,
  pub(super) corr_width: usize,
  pub(super) schema: Vec<SqlType>,
  pub(super) spill: SpillManager<SpillBackend>,
  /// Uncorrelated metadata tracked globally across partitions.
  pub(super) global_has_any_row: bool,
  pub(super) global_has_all_null_val: bool,
  pub(super) global_has_partial_null: bool,
  /// Single-partition resident cache bounded by `work_mem`.
  pub(super) cached_part: Option<(u16, Box<InProbeIndex>)>,
}

/// Compact sorted integer set for uncorrelated single-column `IN`.
pub(super) struct IntInSet {
  /// Sorted unique inner values.
  pub(super) values: Vec<i64>,
  /// Whether the inner query produced at least one row.
  pub(super) has_any_row: bool,
  /// Whether the inner query produced a `NULL` value.
  pub(super) has_null: bool,
}

/// Initialized runtime state for [`DecorrelatedIn`].
pub struct DecorrelatedInState(pub(super) DecorrelatedInStateInner);

pub(super) enum DecorrelatedInStateInner {
  /// Entire inner set fit within `work_mem`.
  Resident(Box<InProbeIndex>),
  /// Uncorrelated single-column integer set fit within `work_mem`.
  IntSet(Box<IntInSet>),
  /// Inner set exceeded `work_mem` and was partitioned into `SpillManager`.
  Spilled(Box<DecorrelatedInSpill>),
}

/// Single-pass hash probe state for a decorrelated `IN` or `ROW IN` subquery.
pub struct DecorrelatedIn<B: KvClient = TiKvClient> {
  /// Uncorrelated inner pipeline (or local-filtered correlated base) scanned once.
  pub inner: Option<Box<PhysExec<B>>>,
  /// Inner correlation key expressions (empty for uncorrelated `IN` / `ROW IN`).
  pub inner_corr_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_corr_key_li`.
  pub outer_corr_key_li: Vec<OuterKeyExpr>,
  /// Inner candidate value expressions (`1` for `IN`, `K` for `ROW IN`).
  pub inner_val_li: Vec<ScalarExpr>,
  /// Spill chunk schema (`inner_corr_key_li` types followed by `inner_val_li` types).
  pub spill_schema: Vec<SqlType>,
  /// Memory budget for the resident probe index before spilling.
  pub work_mem: usize,
  /// Optional file-backed spill device used when the inner set exceeds `work_mem`.
  pub spill: Option<SpillManager<SpillBackend>>,
  /// Populated on the first outer row.
  pub state: Option<Box<DecorrelatedInState>>,
}

/// Execution strategy for one correlated subquery.
pub enum CorrelatedExecMode<B: KvClient = TiKvClient> {
  /// Re-runs one precompiled subquery pipeline for every outer row.
  PerRow(Box<PhysExec<B>>),
  /// Evaluates a correlated `EXISTS` subquery in a single pass over the inner table.
  HashExists(Box<DecorrelatedExists<B>>),
  /// Evaluates a correlated scalar aggregate subquery in a single hash-grouped pass.
  HashScalarAgg(Box<DecorrelatedScalarAgg<B>>),
  /// Evaluates a correlated (or column-LHS) `IN` / `ROW IN` subquery in a single pass.
  HashIn(Box<DecorrelatedIn<B>>),
  /// Evaluates a correlated (or column-LHS) `ANY` / `ALL` subquery in a single pass.
  HashQuantified(Box<DecorrelatedQuantified<B>>),
}

/// One correlated subquery attached to an outer operator.
pub struct CorrelatedSubqueryPlan<B: KvClient = TiKvClient> {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operands of an `IN` / row-`IN` test.
  pub left_li: Vec<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Execution strategy (`PerRow` or single-pass hash decorrelation).
  pub mode: CorrelatedExecMode<B>,
  /// Index into [`SlotValue::subquery_li`].
  pub index: usize,
  /// Whether a per-row plan has no outer references and can run once per execution.
  pub cacheable: bool,
  /// Cached result of a cacheable per-row plan; cleared on operator reset.
  pub cached: Option<OwnedDatum>,
}

/// Action performed per outer row once correlated subquery slots are populated.
pub enum CorrelatedMode {
  /// Retain rows matching the predicate.
  Filter(Box<Predicate>),
  /// Project each outer row into a new tuple.
  Project(Vec<ScalarExpr>),
}

/// Configuration for building [`CorrelatedSubqueryExec`].
pub struct CorrelatedSubquerySpec<B: KvClient = TiKvClient> {
  /// Output column types.
  pub out_ty: Vec<SqlType>,
  /// Upstream input operator.
  pub input: Box<PhysExec<B>>,
  /// Filter or projection evaluated per row.
  pub mode: CorrelatedMode,
  /// Correlated subqueries evaluated before `mode`.
  pub plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  /// Enclosing-row stack cell read by inner [`Slot::OuterRef`] slots.
  pub outer: OuterRowCell,
  /// Enclosing-scope outer stack, if nested inside another correlated operator.
  pub parent_outer: Option<OuterRowCell>,
  /// Shared cell populated for [`Slot::Subquery`] slots.
  pub subquery: SubqueryCell,
}
