/// Outer-row key extractor used by hash-decorrelated correlated subqueries.
#[derive(Clone)]
pub enum OuterKeyExpr {
  /// Direct read of enclosing row column `col_slot`.
  Col(usize),
  /// General expression evaluated while `outer` holds the enclosing row.
  Expr(ScalarExpr),
}

/// Deduplicated compact inner payload rows keyed by encoded correlation key.
pub(super) type ExistsRowMap = ExistsTable;

/// Inline encoded correlation key for an existence probe.
///
/// One fixed-width key segment is 13 bytes, so the common single-column key
/// stays inline while wider keys spill to the heap like a `Vec`.
type ExistsKey = SmallVec<[u8; 16]>;

/// Deduplicated payload rows grouped by correlation key.
pub struct ExistsGeneric {
  width: usize,
  group_map: HashMap<ExistsKey, ExistsGroup>,
  payload: Vec<OwnedDatum>,
}

/// Payload row indices owned by one group inside the flat arena.
struct ExistsGroup {
  row_li: SmallVec<[usize; 1]>,
}

/// Value summary that suffices for one single-column comparison residual.
#[derive(Clone, Copy)]
enum ExistsSummaryKind {
  Min,
  Max,
  TwoDistinct,
}

/// Compact per-key summary for one single-column comparison residual.
pub struct ExistsSummary {
  group_map: HashMap<ExistsKey, ExistsSummaryGroup>,
}

/// Up to two candidate payload values kept for one key.
struct ExistsSummaryGroup {
  first: OwnedDatum,
  second: Option<OwnedDatum>,
}

/// Payload table for a residual `EXISTS` subquery.
pub enum ExistsTable {
  /// Arbitrary residual predicates keep all distinct payload rows.
  Generic(ExistsGeneric),
  /// Single-column comparison residuals keep only a value summary.
  Summary(ExistsSummary),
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
  /// Outer-driven primary-key prefix probe when the inner scan is a base table
  /// whose correlation keys cover a leading primary-key prefix.
  pub(crate) prefix_probe: Option<Box<PkExistsProbe<B>>>,
}

/// Direct column slot read by an expression, if any.
pub(crate) fn direct_col_slot(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => {
      if bound.slot.col_map.is_some() {
        return None;
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      match plan_ref.expr.node(bound.expr)? {
        ExprNode::Column(col) => Some(*col as usize),
        _ => None,
      }
    }
    _ => None,
  }
}

/// Inline storage for encoded scalar correlation keys.
///
/// Most scalar subqueries correlate on one or two fixed-width columns, so the
/// whole key fits inline without a per-group heap allocation.
pub type ScalarAggKey = SmallVec<[u8; 64]>;

/// Cached finalized `[group..., agg...]` rows keyed by non-null correlation key.
pub type ResultAggMap = HashMap<ScalarAggKey, Option<Vec<OwnedDatum>>>;
type GroupAggStateMap = HashMap<ScalarAggKey, (Vec<OwnedDatum>, GroupState)>;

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
}

/// Group summary for ordered `ANY` / `ALL` comparisons (`<`, `<=`, `>`, `>=`).
#[derive(Clone, Default)]
struct ExtremeGroup {
  min: Option<OwnedDatum>,
  max: Option<OwnedDatum>,
  has_null: bool,
}

/// Group summary for `<> ANY` and `= ALL` comparisons (`O(1)` distinct tracking).
#[derive(Clone, Default)]
struct DistinctTwoGroup {
  first: Option<OwnedDatum>,
  second: Option<OwnedDatum>,
  has_null: bool,
}

/// Group element list for pattern `ANY` / `ALL` comparisons (`LIKE`, `~`, etc.).
#[derive(Clone, Default)]
struct PatternGroup {
  val_li: Vec<OwnedDatum>,
  has_null: bool,
}

enum QuantifiedStrategy {
  /// `<`, `<=`, `>`, `>=` (`op_code` 2..=5).
  Extreme(HashMap<Vec<u8>, ExtremeGroup>),
  /// `<> ANY` / `= ALL` (`op_code` 0..=1).
  TwoDistinct(HashMap<Vec<u8>, DistinctTwoGroup>),
  /// `LIKE`, `ILIKE`, `~`, `~*` (`op_code` 6..=13).
  Pattern(HashMap<Vec<u8>, PatternGroup>),
}

/// Initialized runtime state for [`DecorrelatedQuantified`].
pub struct DecorrelatedQuantifiedState {
  strategy: QuantifiedStrategy,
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
const IN_PART_CNT: u16 = 16;
/// Dedicated partition for partial-null tuples in uncorrelated `ROW IN` spills.
const IN_PARTIAL_NULL_PART: u16 = IN_PART_CNT;
/// Rows buffered per partition before sealing one spill run.
const IN_SPILL_BATCH_ROW_CNT: usize = 256;

/// One correlation group tracked by [`InProbeIndex`].
struct InGroup {
  corr_key: SmallVec<[OwnedDatum; 2]>,
  has_any_row: bool,
  has_all_null_val: bool,
  full_entry_li: Vec<u32>,
  partial_masks: SmallVec<[u64; 2]>,
  partial_entry_li: Vec<u32>,
}

/// One deduplicated non-null candidate tuple in [`InProbeIndex`].
struct InFullEntry {
  group_id: u32,
  val_li: SmallVec<[OwnedDatum; 2]>,
}

/// One deduplicated partial-null candidate tuple in [`InProbeIndex`].
struct InPartialEntry {
  group_id: u32,
  mask: u64,
  val_li: SmallVec<[OwnedDatum; 2]>,
}

type BucketMap = HashMap<u64, SmallVec<[u32; 1]>>;

/// Resident hash index for one partition (or the entire inner set) of `IN` / `ROW IN`.
struct InProbeIndex {
  val_width: usize,
  groups: Vec<InGroup>,
  group_buckets: BucketMap,
  full_entries: Vec<InFullEntry>,
  full_buckets: BucketMap,
  partial_entries: Vec<InPartialEntry>,
  partial_buckets: BucketMap,
  lazy_full_proj: HashMap<u64, BucketMap>,
  used_byte: usize,
}

/// Spilled hash-partitioned state when the inner `IN` / `ROW IN` set exceeds `work_mem`.
struct DecorrelatedInSpill {
  val_width: usize,
  corr_width: usize,
  schema: Vec<SqlType>,
  spill: SpillManager<SpillBackend>,
  /// Uncorrelated metadata tracked globally across partitions.
  global_has_any_row: bool,
  global_has_all_null_val: bool,
  global_has_partial_null: bool,
  /// Single-partition resident cache bounded by `work_mem`.
  cached_part: Option<(u16, Box<InProbeIndex>)>,
}

/// Compact sorted integer set for uncorrelated single-column `IN`.
struct IntInSet {
  /// Sorted unique inner values.
  values: Vec<i64>,
  /// Whether the inner query produced at least one row.
  has_any_row: bool,
  /// Whether the inner query produced a `NULL` value.
  has_null: bool,
}

/// Initialized runtime state for [`DecorrelatedIn`].
pub struct DecorrelatedInState(DecorrelatedInStateInner);

enum DecorrelatedInStateInner {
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

/// Evaluates correlated scalar, `EXISTS`, and `IN` subqueries per outer row or in one pass.
pub struct CorrelatedSubqueryExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  mode: CorrelatedMode,
  plan_li: Vec<CorrelatedSubqueryPlan<B>>,
  outer: OuterRowCell,
  parent_outer: Option<OuterRowCell>,
  subquery: SubqueryCell,
  /// Outer chunks pulled ahead while a filtered scalar aggregate collects the
  /// complete set of outer keys for one inner scan.
  prefetch_li: VecDeque<DataChunk>,
  /// Chunk bytes currently held in `prefetch_li`.
  prefetch_byte: usize,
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

#[path = "correlated/in_plan.rs"]
mod in_plan;
#[path = "correlated/in_probe.rs"]
mod in_probe;
#[path = "correlated/init.rs"]
mod init;
#[path = "correlated/prefix.rs"]
mod prefix;
#[path = "correlated/util.rs"]
mod util;

use in_probe::{
  in_probe_async, init_decorrelated_in, probe_decorrelated_in, probe_decorrelated_in_sync,
  row_in_probe_async,
};
use init::{
  encode_outer_col_key_into, encode_outer_key_into, ensure_decorrelated_scalar_agg_keys,
  eval_agg_scalar, exists_residual_match, init_decorrelated_exists, init_decorrelated_quantified,
  predicate_may_signal, probe_decorrelated_quantified, quantified_probe_async,
  scalar_agg_filtered, scalar_agg_full_done, scalar_expr_may_signal,
};
pub use prefix::PREFIX_EXISTS_KEY_LIMIT;
pub(crate) use prefix::PkExistsProbe;
use prefix::fill_outer_stack;

/// Evaluates every correlated subquery plan over one outer row and publishes
/// the results into `subquery`, keyed by each plan's slot index.
///
/// The enclosing-row stack is rebuilt only when a plan actually reads an
/// outer cell, so hash-decorrelated plans never clone the row.
pub(crate) async fn eval_correlated_plan_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  plan_li: &mut [CorrelatedSubqueryPlan<B>],
  outer: &OuterRowCell,
  parent_outer: Option<&OuterRowCell>,
  subquery: &SubqueryCell,
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  eval_correlated_plan_li_opt(plan_li, Some(outer), parent_outer, subquery, row, ctx).await
}

/// Evaluates every plan against one row, optionally skipping the enclosing
/// row stack when no plan can read it.
async fn eval_correlated_plan_li_opt<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  plan_li: &mut [CorrelatedSubqueryPlan<B>],
  outer: Option<&OuterRowCell>,
  parent_outer: Option<&OuterRowCell>,
  subquery: &SubqueryCell,
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let mut key_buf = Vec::new();
  let mut scalar_key_buf = ScalarAggKey::new();
  // A decorrelated scalar aggregate that probes through direct columns and
  // never reads an enclosing row does not touch the outer stack; every other
  // plan keeps the full stack because a nested derived table can read an
  // enclosing row through an operator with no direct outer reference.
  if let Some(outer) = outer {
    let parent_len = parent_outer.map_or(0, |item| item.borrow().len());
    let mut stack = Vec::with_capacity(1usize.saturating_add(parent_len));
    stack.push(row.to_vec());
    if let Some(parent) = parent_outer {
      stack.extend(parent.borrow().iter().cloned());
    }
    *outer.borrow_mut() = stack;
  }
  for plan in plan_li.iter_mut() {
    ctx.checkpoint().await?;
    if plan.cacheable
      && let Some(value) = plan.cached.clone()
    {
      publish_subquery(subquery, plan.index, value);
      continue;
    }
    let value = match &mut plan.mode {
      CorrelatedExecMode::PerRow(child) => {
        child.reset()?;
        match plan.kind {
          SubqueryKind::Scalar => {
            let row_li = collect_bounded_async(child.as_mut(), ctx, 2).await?;
            if row_li.len() > 1 {
              return Err(Error::CardinalityViolation(
                "more than one row returned by a subquery used as an expression",
              ));
            }
            row_li
              .first()
              .and_then(|values| values.first())
              .cloned()
              .unwrap_or(OwnedDatum::Null)
          }
          SubqueryKind::Exists => {
            let row_li = collect_bounded_async(child.as_mut(), ctx, 1).await?;
            OwnedDatum::Bool(!row_li.is_empty())
          }
          SubqueryKind::In => match plan.left_li.first() {
            Some(left) => {
              let left_value = left.eval_in(row, ctx)?;
              in_probe_async(&left_value, child.as_mut(), ctx).await?
            }
            None => OwnedDatum::Null,
          },
          SubqueryKind::RowIn => {
            row_in_probe_async(&plan.left_li, row, child.as_mut(), ctx).await?
          }
          SubqueryKind::Array => {
            // The array payload must materialize; charge every row so an
            // oversized set fails fast under `work_mem`.
            let row_li = collect_work_mem_async(child.as_mut(), ctx, ctx.work_mem).await?;
            array_value(plan.elem_ty, &row_li, ctx)?
          }
          SubqueryKind::Quantified { op_code, all } => match plan.left_li.first() {
            Some(left) => {
              let left_value = eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?;
              quantified_probe_async(&left_value, op_code, all, plan.elem_ty, child.as_mut(), ctx)
                .await?
            }
            None => OwnedDatum::Null,
          },
        }
      }
      CorrelatedExecMode::HashExists(exists) => {
        init_decorrelated_exists(exists, ctx).await?;
        let outer_direct = exists
          .outer_key_li
          .iter()
          .all(|key| matches!(key, OuterKeyExpr::Col(_)));
        let key_ready = if outer_direct {
          encode_outer_col_key_into(&exists.outer_key_li, row, &mut scalar_key_buf)
        } else {
          encode_outer_key_into(&exists.outer_key_li, row, &mut key_buf, ctx).await?
        };
        let hit = if key_ready {
          let key = if outer_direct {
            scalar_key_buf.as_slice()
          } else {
            key_buf.as_slice()
          };
          match (&exists.residual, &exists.row_map) {
            (Some(residual), Some(row_map)) => exists_residual_match(row_map, key, residual, ctx)?,
            _ => exists.set.as_ref().is_some_and(|set| set.contains(key)),
          }
        } else {
          false
        };
        OwnedDatum::Bool(hit)
      }
      CorrelatedExecMode::HashScalarAgg(agg) => {
        if agg.fast_probe {
          if encode_outer_col_key_into(&agg.outer_key_li, row, &mut scalar_key_buf) {
            ensure_decorrelated_scalar_agg_keys(agg, &[scalar_key_buf.as_slice()], ctx).await?;
            agg
              .result_map
              .as_ref()
              .and_then(|map| map.get(scalar_key_buf.as_slice()))
              .cloned()
              .unwrap_or_else(|| agg.empty_value.clone())
          } else {
            ensure_decorrelated_scalar_agg_keys(agg, &[], ctx).await?;
            agg.empty_value.clone()
          }
        } else if agg.top_project_uses_outer {
          let key_ready = encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx).await?;
          if key_ready {
            ensure_decorrelated_scalar_agg_keys(agg, &[key_buf.as_slice()], ctx).await?;
          } else {
            ensure_decorrelated_scalar_agg_keys(agg, &[], ctx).await?;
          }
          let row_opt = if key_ready {
            match agg
              .result_agg_map
              .as_ref()
              .and_then(|map| map.get(key_buf.as_slice()))
            {
              Some(entry) => entry.as_deref(),
              None => agg.empty_agg_row.as_deref(),
            }
          } else {
            agg.empty_agg_row.as_deref()
          };
          match row_opt {
            Some(agg_row) => {
              eval_row_async(ctx, |ctx| {
                eval_agg_scalar(agg_row, agg.top_project.as_ref(), ctx)
              })
              .await?
            }
            None => OwnedDatum::Null,
          }
        } else {
          let key_ready = encode_outer_key_into(&agg.outer_key_li, row, &mut key_buf, ctx).await?;
          if key_ready {
            ensure_decorrelated_scalar_agg_keys(agg, &[key_buf.as_slice()], ctx).await?;
            agg
              .result_map
              .as_ref()
              .and_then(|map| map.get(key_buf.as_slice()))
              .cloned()
              .unwrap_or_else(|| agg.empty_value.clone())
          } else {
            ensure_decorrelated_scalar_agg_keys(agg, &[], ctx).await?;
            agg.empty_value.clone()
          }
        }
      }
      CorrelatedExecMode::HashIn(in_state) => {
        init_decorrelated_in(in_state, ctx).await?;
        let mut left_val_li: SmallVec<[OwnedDatum; 4]> =
          SmallVec::with_capacity(plan.left_li.len());
        for left in &plan.left_li {
          left_val_li.push(eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?);
        }
        let mut corr_val_li: SmallVec<[OwnedDatum; 2]> =
          SmallVec::with_capacity(in_state.outer_corr_key_li.len());
        let mut corr_null = false;
        for key in &in_state.outer_corr_key_li {
          let val = match key {
            OuterKeyExpr::Col(idx) => row.get(*idx).cloned().unwrap_or(OwnedDatum::Null),
            OuterKeyExpr::Expr(expr) => eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?,
          };
          if val.is_null() {
            corr_null = true;
            break;
          }
          corr_val_li.push(val);
        }
        let verdict = if corr_null {
          OwnedDatum::Bool(false)
        } else {
          probe_decorrelated_in(in_state, &corr_val_li, &left_val_li, ctx).await?
        };
        if matches!(
          plan.kind,
          SubqueryKind::Quantified {
            op_code: 1,
            all: true
          }
        ) {
          match verdict {
            OwnedDatum::Bool(b) => OwnedDatum::Bool(!b),
            other => other,
          }
        } else {
          verdict
        }
      }
      CorrelatedExecMode::HashQuantified(q) => {
        init_decorrelated_quantified(q, ctx).await?;
        let left_val = match plan.left_li.first() {
          Some(left) => eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?,
          None => OwnedDatum::Null,
        };
        if q.outer_corr_key_li.is_empty() {
          key_buf.clear();
          probe_decorrelated_quantified(q, key_buf.as_slice(), &left_val, ctx)?
        } else if encode_outer_key_into(&q.outer_corr_key_li, row, &mut key_buf, ctx).await? {
          probe_decorrelated_quantified(q, key_buf.as_slice(), &left_val, ctx)?
        } else {
          OwnedDatum::Bool(q.all)
        }
      }
    };
    if plan.cacheable {
      plan.cached = Some(value.clone());
    }
    publish_subquery(subquery, plan.index, value);
  }
  Ok(())
}

/// Stores one correlated subquery result in its slot.
fn publish_subquery(subquery: &SubqueryCell, index: usize, value: OwnedDatum) {
  let mut guard = subquery.borrow_mut();
  if guard.len() <= index {
    guard.resize(index.saturating_add(1), OwnedDatum::Null);
  }
  if let Some(slot) = guard.get_mut(index) {
    *slot = value;
  }
}

/// Evaluates one IN left operand, reading a bare column straight from the row.
fn eval_sync_left_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &ScalarExpr,
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match left {
    ScalarExpr::Const(value) => Ok(value.clone()),
    ScalarExpr::Col(col) => row.get(*col).cloned().ok_or(Error::RowWidth),
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      if let Some(ExprNode::Column(col)) = plan_ref.expr.node(bound.expr) {
        return row.get(*col as usize).cloned().ok_or(Error::RowWidth);
      }
      left.eval_in(row, ctx)
    }
    _ => left.eval_in(row, ctx),
  }
}

struct SyncInBatch<'a, B: KvClient> {
  plan_li: &'a mut [CorrelatedSubqueryPlan<B>],
  subquery: &'a SubqueryCell,
  mode: &'a CorrelatedMode,
  direct_in: bool,
}

impl<B: KvClient> SyncInBatch<'_, B> {
  /// Evaluates every plan and the filter or projection for one row without
  /// awaiting, inside the batch ambient scope.
  fn eval_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    row: &DataRow,
    ctx: &ExecContext<D, P, B>,
    out_li: &mut Vec<DataRow>,
  ) -> Result<()> {
    if self.direct_in {
      let plan = &mut self.plan_li[0];
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Err(Error::Invalid("synchronous IN plan is not hash IN"));
      };
      let mut left_val_li: SmallVec<[OwnedDatum; 4]> = SmallVec::with_capacity(plan.left_li.len());
      for left in &plan.left_li {
        left_val_li.push(eval_sync_left_value(left, row, ctx)?);
      }
      let budget = in_state.work_mem.min(ctx.spill_budget()).max(1);
      let verdict = probe_decorrelated_in_sync(in_state, &[], &left_val_li, budget, ctx)?
        .ok_or(Error::Invalid("synchronous IN plan spilled after init"))?;
      if matches!(verdict, OwnedDatum::Bool(true)) {
        out_li.push(row.clone());
      }
      return Ok(());
    }
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Err(Error::Invalid("synchronous IN plan is not hash IN"));
      };
      let mut left_val_li: SmallVec<[OwnedDatum; 4]> = SmallVec::with_capacity(plan.left_li.len());
      for left in &plan.left_li {
        left_val_li.push(eval_sync_left_value(left, row, ctx)?);
      }
      let budget = in_state.work_mem.min(ctx.spill_budget()).max(1);
      let verdict = probe_decorrelated_in_sync(in_state, &[], &left_val_li, budget, ctx)?
        .ok_or(Error::Invalid("synchronous IN plan spilled after init"))?;
      publish_subquery(self.subquery, plan.index, verdict);
    }
    match self.mode {
      CorrelatedMode::Filter(pred) => {
        if pred.matches_in(row, ctx)? {
          out_li.push(row.clone());
        }
      }
      CorrelatedMode::Project(expr_li) => {
        eval_correlated_project(expr_li, row, ctx, out_li)?;
      }
    }
    Ok(())
  }
}

enum CorrelatedProjectColumn {
  /// Scalar value repeated for every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning projection expression.
  Spread(Vec<OwnedDatum>),
}

/// Evaluates one correlated projection row, expanding set-returning items.
fn eval_correlated_project<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  expr_li: &[ScalarExpr],
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
  out_li: &mut Vec<DataRow>,
) -> Result<()> {
  if !expr_li.iter().any(|expr| expr.unnest_arg().is_some()) {
    let mut proj = Vec::with_capacity(expr_li.len());
    for expr in expr_li {
      proj.push(expr.eval_in(row, ctx)?);
    }
    out_li.push(proj);
    return Ok(());
  }
  let mut column_li = Vec::with_capacity(expr_li.len());
  let mut spread_cnt = 0usize;
  for expr in expr_li {
    if let Some(target) = expr.unnest_arg() {
      let item_li = unnest_item_li(target.eval_in(row, ctx)?);
      spread_cnt = spread_cnt.max(item_li.len());
      column_li.push(CorrelatedProjectColumn::Spread(item_li));
    } else {
      column_li.push(CorrelatedProjectColumn::Scalar(expr.eval_in(row, ctx)?));
    }
  }
  for index in 0..spread_cnt {
    let mut proj = Vec::with_capacity(column_li.len());
    for column in &column_li {
      proj.push(match column {
        CorrelatedProjectColumn::Scalar(value) => value.clone(),
        CorrelatedProjectColumn::Spread(item_li) => {
          item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
        }
      });
    }
    out_li.push(proj);
  }
  Ok(())
}

impl<B: KvClient> CorrelatedSubqueryExec<B> {
  /// Creates the operator.
  pub fn new(spec: CorrelatedSubquerySpec<B>) -> Self {
    Self {
      out_ty: spec.out_ty,
      input: spec.input,
      mode: spec.mode,
      plan_li: spec.plan_li,
      outer: spec.outer,
      parent_outer: spec.parent_outer,
      subquery: spec.subquery,
      prefetch_li: VecDeque::new(),
      prefetch_byte: 0,
    }
  }

  /// Restarts the input and every precompiled correlated subplan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.prefetch_li.clear();
    self.prefetch_byte = 0;
    for plan in &mut self.plan_li {
      plan.cached = None;
      match &mut plan.mode {
        CorrelatedExecMode::PerRow(child) => child.reset()?,
        CorrelatedExecMode::HashExists(exists) => {
          if let Some(inner) = exists.inner.as_mut() {
            inner.reset()?;
          }
          exists.set = None;
          exists.row_map = None;
          if let Some(probe) = exists.prefix_probe.as_mut() {
            probe.reset();
          }
        }
        CorrelatedExecMode::HashScalarAgg(agg) => {
          if let Some(inner) = agg.inner.as_mut() {
            inner.reset()?;
          }
          agg.result_map = None;
          agg.result_agg_map = None;
        }
        CorrelatedExecMode::HashIn(in_state) => {
          if let Some(inner) = in_state.inner.as_mut() {
            inner.reset()?;
          }
          if let Some(state) = in_state.state.take()
            && let DecorrelatedInStateInner::Spilled(mut spilled) = state.0
          {
            spilled.spill.clear();
            in_state.spill = Some(spilled.spill);
          }
          if let Some(spill) = in_state.spill.as_mut() {
            spill.clear();
          }
        }
        CorrelatedExecMode::HashQuantified(q) => {
          if let Some(inner) = q.inner.as_mut() {
            inner.reset()?;
          }
          q.state = None;
        }
      }
    }
    self.subquery.borrow_mut().clear();
    Ok(())
  }

  /// Initializes uncorrelated hash-IN plans and reports whether every plan
  /// can probe an in-memory set synchronously.
  ///
  /// When this holds, one input batch runs inside a single ambient evaluation
  /// scope instead of paying a per-row async entry and outer-stack rebuild.
  /// Spilled, correlated or non-`IN` plans keep the generic path.
  async fn init_sync_in_plans<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if self.parent_outer.is_some() || self.plan_li.is_empty() {
      return Ok(false);
    }
    for plan in &mut self.plan_li {
      let CorrelatedExecMode::HashIn(in_state) = &mut plan.mode else {
        return Ok(false);
      };
      if !in_state.inner_corr_key_li.is_empty() || !in_state.outer_corr_key_li.is_empty() {
        return Ok(false);
      }
      init_decorrelated_in(in_state, ctx).await?;
    }
    Ok(self.plan_li.iter().all(|plan| match &plan.mode {
      CorrelatedExecMode::HashIn(in_state) => in_state.state.as_deref().is_some_and(|state| {
        matches!(
          state.0,
          DecorrelatedInStateInner::IntSet(_) | DecorrelatedInStateInner::Resident(_)
        )
      }),
      _ => false,
    }))
  }

  /// Whether the filter is one direct `IN (subquery)` predicate whose only
  /// input is our single plan, so the verdict needs no slot round-trip.
  fn direct_in_filter(mode: &CorrelatedMode, plan_li: &[CorrelatedSubqueryPlan<B>]) -> bool {
    if plan_li.len() != 1 {
      return false;
    }
    let CorrelatedMode::Filter(pred) = mode else {
      return false;
    };
    let Predicate::Bound(ScalarExpr::Bound(bound)) = &**pred else {
      return false;
    };
    let plan_ref = PlanIr::as_ref(&bound.plan);
    let Some(ExprNode::Param(slot)) = plan_ref.expr.node(bound.expr) else {
      return false;
    };
    let Some(Slot::Subquery(reference)) = plan_ref.slot_li.get(*slot as usize) else {
      return false;
    };
    matches!(reference.kind, SubqueryKind::In) && reference.plan.index() == plan_li[0].index
  }

  /// Whether every plan is an active primary-key prefix EXISTS probe.
  fn prefix_batch_ready(&self) -> bool {
    !self.plan_li.is_empty()
      && self.plan_li.iter().all(|plan| {
        matches!(
          &plan.mode,
          CorrelatedExecMode::HashExists(exists) if exists.prefix_active()
        )
      })
  }

  /// Evaluates one outer batch through primary-key prefix probes.
  ///
  /// Returns `None` when the batch cannot use the prefix path, for example
  /// when another plan shape is present and the caller must use the generic
  /// correlated-subquery path.
  async fn eval_prefix_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Vec<DataRow>>> {
    if !self.prefix_batch_ready() {
      return Ok(None);
    }
    let rows: Vec<DataRow> = chunk.row_iter().collect();
    let mut plan_hit_li: Vec<(usize, Vec<bool>)> = Vec::with_capacity(self.plan_li.len());
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashExists(exists) = &mut plan.mode else {
        return Ok(None);
      };
      let Some(hits) = exists
        .probe_prefix_batch(&rows, Some(&self.outer), self.parent_outer.as_ref(), ctx)
        .await?
      else {
        return Ok(None);
      };
      plan_hit_li.push((plan.index, hits));
    }
    let mode_sync = match &self.mode {
      CorrelatedMode::Filter(pred) => !predicate_may_signal(pred),
      CorrelatedMode::Project(expr_li) => expr_li.iter().all(|expr| !scalar_expr_may_signal(expr)),
    };
    let mut out_li = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().enumerate() {
      ctx.tick(row_index)?;
      fill_outer_stack(Some(&self.outer), self.parent_outer.as_ref(), row);
      for (index, hits) in &plan_hit_li {
        publish_subquery(&self.subquery, *index, OwnedDatum::Bool(hits[row_index]));
      }
      if mode_sync {
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if pred.matches_in(row, ctx)? {
              out_li.push(row.clone());
            }
          }
          CorrelatedMode::Project(expr_li) => {
            eval_correlated_project(expr_li, row, ctx, &mut out_li)?;
          }
        }
      } else {
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if eval_row_async(ctx, |ctx| pred.matches_in(row, ctx)).await? {
              out_li.push(row.clone());
            }
          }
          CorrelatedMode::Project(expr_li) => {
            eval_row_async(ctx, |ctx| {
              eval_correlated_project(expr_li, row, ctx, &mut out_li)
            })
            .await?;
          }
        }
      }
    }
    Ok(Some(out_li))
  }

  /// Ensures scalar aggregate results for every distinct outer key in one
  /// input batch before per-row probing, so filtered aggregation scans the
  /// inner pipeline at batch granularity instead of once per outer row.
  async fn prepare_scalar_agg_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut row_buf = DataRow::new();
    let mut key_buf = ScalarAggKey::new();
    let mut expr_key_buf = Vec::new();
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashScalarAgg(agg) = &mut plan.mode else {
        continue;
      };
      if scalar_agg_full_done(agg) {
        continue;
      }
      let direct_outer = agg
        .outer_key_li
        .iter()
        .all(|key| matches!(key, OuterKeyExpr::Col(_)));
      let mut needed_set: HashSet<ScalarAggKey> = HashSet::default();
      for row_index in 0..chunk.row_len() {
        chunk.fill_row(row_index, &mut row_buf);
        if direct_outer {
          if encode_outer_col_key_into(&agg.outer_key_li, &row_buf, &mut key_buf) {
            needed_set.insert(key_buf.clone());
          }
        } else {
          fill_outer_stack(Some(&self.outer), self.parent_outer.as_ref(), &row_buf);
          if encode_outer_key_into(&agg.outer_key_li, &row_buf, &mut expr_key_buf, ctx).await? {
            needed_set.insert(ScalarAggKey::from_slice(&expr_key_buf));
          }
        }
      }
      let needed_li: Vec<ScalarAggKey> = needed_set.into_iter().collect();
      let needed_ref_li: Vec<&[u8]> = needed_li.iter().map(|key| key.as_slice()).collect();
      ensure_decorrelated_scalar_agg_keys(agg, &needed_ref_li, ctx).await?;
    }
    Ok(())
  }

  /// Pulls outer chunks ahead while filtered scalar aggregates collect the
  /// complete outer key set, so one inner scan answers the whole prefetched
  /// batch instead of rescanning for every input chunk.
  async fn prefetch_filtered_scalar_agg<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if !self.prefetch_li.is_empty()
      || !self.plan_li.iter().any(|plan| {
        matches!(&plan.mode, CorrelatedExecMode::HashScalarAgg(agg) if scalar_agg_filtered(agg))
      })
    {
      return Ok(());
    }
    let budget = ctx.work_mem.min(ctx.spill_budget()).max(1) / 2;
    let mut chunk_li = Vec::new();
    let mut buffered_byte = 0usize;
    while buffered_byte < budget {
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        break;
      };
      ctx.checkpoint().await?;
      let chunk_byte = chunk.byte_len();
      buffered_byte = buffered_byte.saturating_add(chunk_byte);
      chunk_li.push(chunk);
    }
    if chunk_li.is_empty() {
      return Ok(());
    }
    let mut row_buf = DataRow::new();
    let mut key_buf = ScalarAggKey::new();
    let mut expr_key_buf = Vec::new();
    for plan in self.plan_li.iter_mut() {
      let CorrelatedExecMode::HashScalarAgg(agg) = &mut plan.mode else {
        continue;
      };
      if !scalar_agg_filtered(agg) {
        continue;
      }
      let direct_outer = agg
        .outer_key_li
        .iter()
        .all(|key| matches!(key, OuterKeyExpr::Col(_)));
      let mut needed_set: HashSet<ScalarAggKey> = HashSet::default();
      for chunk in &chunk_li {
        for row_index in 0..chunk.row_len() {
          chunk.fill_row(row_index, &mut row_buf);
          if direct_outer {
            if encode_outer_col_key_into(&agg.outer_key_li, &row_buf, &mut key_buf) {
              needed_set.insert(key_buf.clone());
            }
          } else {
            fill_outer_stack(Some(&self.outer), self.parent_outer.as_ref(), &row_buf);
            if encode_outer_key_into(&agg.outer_key_li, &row_buf, &mut expr_key_buf, ctx).await? {
              needed_set.insert(ScalarAggKey::from_slice(&expr_key_buf));
            }
          }
        }
      }
      let needed_li: Vec<ScalarAggKey> = needed_set.into_iter().collect();
      let needed_ref_li: Vec<&[u8]> = needed_li.iter().map(|key| key.as_slice()).collect();
      ensure_decorrelated_scalar_agg_keys(agg, &needed_ref_li, ctx).await?;
    }
    for chunk in chunk_li {
      self.prefetch_byte = self.prefetch_byte.saturating_add(chunk.byte_len());
      self.prefetch_li.push_back(chunk);
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let mut sync_in = None;
    let mode_sync = match &self.mode {
      CorrelatedMode::Filter(pred) => !predicate_may_signal(pred),
      CorrelatedMode::Project(expr_li) => expr_li.iter().all(|expr| !scalar_expr_may_signal(expr)),
    };
    loop {
      let chunk = match self.prefetch_li.pop_front() {
        Some(chunk) => {
          self.prefetch_byte = self.prefetch_byte.saturating_sub(chunk.byte_len());
          chunk
        }
        None => match next_boxed(&mut self.input, ctx).await? {
          Some(chunk) => chunk,
          None => break,
        },
      };
      ctx.checkpoint().await?;
      let row_cnt = chunk.row_len();
      let mut out_li = Vec::with_capacity(row_cnt);
      let fast = match sync_in {
        Some(value) => value,
        None => {
          let ready = self.init_sync_in_plans(ctx).await?;
          sync_in = Some(ready);
          ready
        }
      };
      if fast {
        let direct_in = Self::direct_in_filter(&self.mode, &self.plan_li);
        let mut batch = SyncInBatch {
          plan_li: &mut self.plan_li,
          subquery: &self.subquery,
          mode: &self.mode,
          direct_in,
        };
        let mut row_buf = DataRow::new();
        eval_batch_async(ctx, row_cnt, |ctx, row_index| {
          if row_index >= chunk.row_len() {
            return Err(Error::RowWidth);
          }
          chunk.fill_row(row_index, &mut row_buf);
          batch.eval_row(&row_buf, ctx, &mut out_li)
        })
        .await?;
      } else {
        if let Some(prefix_out) = self.eval_prefix_batch(&chunk, ctx).await? {
          out_li = prefix_out;
          if !out_li.is_empty() {
            return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out_li)?));
          }
          continue;
        }
        self.prepare_scalar_agg_batch(&chunk, ctx).await?;
        self.prefetch_filtered_scalar_agg(ctx).await?;
        let needs_outer_stack = !self.plan_li.iter().all(
          |plan| matches!(&plan.mode, CorrelatedExecMode::HashScalarAgg(agg) if agg.fast_probe),
        );
        let mut row_buf = DataRow::new();
        for row_index in 0..row_cnt {
          ctx.tick(row_index)?;
          chunk.fill_row(row_index, &mut row_buf);
          eval_correlated_plan_li_opt(
            &mut self.plan_li,
            needs_outer_stack.then_some(&self.outer),
            self.parent_outer.as_ref(),
            &self.subquery,
            &row_buf,
            ctx,
          )
          .await?;
          if mode_sync {
            match &self.mode {
              CorrelatedMode::Filter(pred) => {
                if pred.matches_in(&row_buf, ctx)? {
                  out_li.push(row_buf.clone());
                }
              }
              CorrelatedMode::Project(expr_li) => {
                eval_correlated_project(expr_li, &row_buf, ctx, &mut out_li)?;
              }
            }
          } else {
            match &self.mode {
              CorrelatedMode::Filter(pred) => {
                if eval_row_async(ctx, |ctx| pred.matches_in(&row_buf, ctx)).await? {
                  out_li.push(row_buf.clone());
                }
              }
              CorrelatedMode::Project(expr_li) => {
                eval_row_async(ctx, |ctx| {
                  eval_correlated_project(expr_li, &row_buf, ctx, &mut out_li)
                })
                .await?;
              }
            }
          }
        }
      }
      if !out_li.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out_li)?));
      }
    }
    Ok(None)
  }
}

impl<B: KvClient> ExecutorMeta for CorrelatedSubqueryExec<B> {
  fn name(&self) -> &'static str {
    "CorrelatedSubquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
