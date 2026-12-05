//! Greedy legality splitter between TiKV coprocessor and the local executor.

use core::{marker::PhantomData, ops::Range, slice};

use anydb_base::{ColId, IndexId, KeyRange, ScopeId, SqlType, StorageTier, TierPolicy};
use anydb_catalog::IndexMeta;
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, EvalPolicy, ExprId, ExprNode, FuncId, PushdownGuard,
  SchemaHint, TiKvPushdownPolicy, UnaryOp, is_tikv_pushable,
};
use anydb_index::supports_tikv_index_pushdown;
use anydb_sql_dialect::{DivByZeroMode, OverflowMode, PgDialect, PushdownFeature, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use xor_filter::FastLocalBloom;

use crate::{
  Error, Result,
  context::resolve_null_order,
  ir::{
    AggFunc, AggItem, AggregateNode, BoundValue, IndexScanNode, PlanId, PlanNode, PlanRef,
    ScanNode, ScanRoute, Slot, SortKey, StmtKind, WindowFunc, WindowItem, WindowNode,
  },
  opt::{
    analyze::{REQ_TYPE_DAG, output_offset_li},
    keyrange::{intersect_list, literal_key_bytes, prune_scan, register_scope_col, scope_range},
    read::{ReadStrategy, ReplicaRead, StaleRead},
  },
};

/// One operator executed inside the TiKV coprocessor.
#[derive(Debug, Clone, PartialEq)]
pub enum TiKvExec {
  /// `TableScan` over the primary key.
  TableScan {
    /// Reverse scan.
    desc: bool,
    /// Handle columns; the virtual scope column is first in Mode A.
    primary_col_id_li: Vec<ColId>,
    /// Mode A scope.
    scope_id: Option<ScopeId>,
  },
  /// `IndexScan` over a secondary index.
  IndexScan {
    /// Reverse scan.
    desc: bool,
    /// Chosen index.
    index_id: IndexId,
    /// Number of handle columns after scope registration.
    primary_col_id_len: u32,
    /// Handle columns aligned with `primary_col_id_len`.
    primary_col_id_li: Vec<ColId>,
    /// Mode A scope.
    scope_id: Option<ScopeId>,
  },
  /// `Selection` with conjunctive predicates.
  Selection {
    /// Pushed predicates.
    pred_li: Vec<ExprId>,
  },
  /// `Projection`.
  Projection {
    /// Number of projected items.
    item_cnt: u32,
  },
  /// Partial aggregation.
  PartialAgg {
    /// Partial family.
    kind: PartialAggKind,
  },
  /// `TopN` or partition-pruning `TopN`.
  TopN {
    /// Row count per partition or global.
    k: u64,
    /// Partition expressions; empty for a global top-N.
    partition_by: Vec<u32>,
    /// Paging size; zero disables paging.
    paging_size: u32,
    /// Vector distance metric, when this is a vector top-N.
    vector_metric: Option<FuncId>,
  },
  /// `Limit`.
  Limit {
    /// Row count.
    limit: u64,
  },
}

/// Partial aggregate family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialAggKind {
  /// `avg`, partial output `(count, sum)`.
  Avg,
  /// `var_pop`, partial output `(count, sum, variance)`.
  VarPop,
  /// `var_samp`, partial output `(count, sum, variance)`.
  VarSamp,
  /// Any other pushable aggregate.
  Plain(AggFunc),
}

impl PartialAggKind {
  /// Partial output column order.
  pub const fn output_order(self) -> &'static [PartialColumn] {
    match self {
      Self::Avg => &[PartialColumn::Count, PartialColumn::Sum],
      Self::VarPop | Self::VarSamp => &[
        PartialColumn::Count,
        PartialColumn::Sum,
        PartialColumn::Variance,
      ],
      Self::Plain(_) => &[PartialColumn::Sum],
    }
  }
}

/// One column of a partial aggregate result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialColumn {
  /// `u64` row count.
  Count,
  /// Running sum.
  Sum,
  /// Running variance.
  Variance,
}

/// One operator kept on the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalExec {
  /// Local key-value scan because the index cannot be pushed.
  KvScan,
  /// Predicates TiKV cannot evaluate exactly.
  LocalFilter {
    /// Number of retained predicates.
    pred_cnt: u32,
  },
  /// Final aggregation over partial results.
  FinalAgg,
  /// Stage-two window aggregation.
  WindowAgg,
  /// Stage-two partition top-N.
  PartitionTopN,
  /// Local sort.
  Sort,
  /// Local join; never pushed.
  Join,
  /// Exchange between fragments.
  Exchange,
  /// Duplicate removal.
  Distinct,
  /// Local offset application.
  Limit,
}

/// Origin of a runtime filter hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterKind {
  /// Static `IN (...)` list.
  StaticIn,
  /// Hash-join build keys.
  HashJoinBuild,
}

/// A runtime Bloom filter hint handed to the storage layer.
#[derive(Debug, Clone)]
pub struct RuntimeFilterHint {
  /// Hint origin.
  pub kind: RuntimeFilterKind,
  /// Canonical key type.
  pub sql_type: SqlType,
  /// Whether the SQL predicate admits `NULL`.
  pub has_null: bool,
  /// Whether collation is binary and therefore hashable.
  pub collation_is_binary: bool,
  /// Estimated build-side cardinality.
  pub build_row_cnt: u64,
  /// Built filter; `None` for a metadata-only hash-join hint.
  pub filter: Option<FastLocalBloom>,
}

impl RuntimeFilterHint {
  /// Whether the hint may cross into TiKV.
  pub fn is_enabled(&self) -> bool {
    !self.has_null && self.collation_is_binary && self.filter.is_some()
  }
}

/// One analyzed query pipeline.
#[derive(Debug, Clone)]
pub struct PushdownPlan {
  /// Operators executed by TiKV.
  pub exec_li: Vec<TiKvExec>,
  /// Operators kept locally.
  pub local_li: Vec<LocalExec>,
  /// TiKV read strategy.
  pub read: ReadStrategy,
  /// Pruned key ranges.
  pub range_li: Vec<KeyRange>,
  /// Paging size selected for the DAG.
  pub paging_size: u32,
  /// Mode A scope.
  pub scope_id: Option<ScopeId>,
  /// Whether a join prevented pushdown.
  pub has_join: bool,
  /// Runtime filter hint derived from large static `IN` lists.
  pub runtime_filter: Option<RuntimeFilterHint>,
  /// Identity output offsets forwarded to `DagRequest.output_offset_li`.
  pub output_offset_li: Vec<u32>,
  /// Output column types used to build the response `FieldType` list.
  pub out_field_li: Vec<SqlType>,
  /// Handle columns forwarded as `IndexScan.primary_column_ids`.
  pub primary_col_id_li: Vec<ColId>,
  /// Coprocessor request type: DAG or `REQ_TYPE_ANALYZE`.
  pub req_type: i64,
  /// Storage source the scan reads.
  pub scan_route: ScanRoute,
}

impl PushdownPlan {
  /// Whether any operator reaches TiKV.
  pub fn has_tikv(&self) -> bool {
    !self.exec_li.is_empty()
  }

  /// Whether a TiKV operator kind is present.
  pub fn has_exec(&self, pred: impl Fn(&TiKvExec) -> bool) -> bool {
    self.exec_li.iter().any(pred)
  }

  /// Whether a local operator kind is present.
  pub fn has_local(&self, pred: impl Fn(&LocalExec) -> bool) -> bool {
    self.local_li.iter().any(pred)
  }
}

/// Context the splitter needs from the optimizer.
#[derive(Debug, Clone)]
pub struct SplitterCtx {
  /// Requested paging size; zero disables paging.
  pub paging_size: u32,
  /// Enable the coprocessor cache.
  pub cop_cache: bool,
  /// Whether an HNSW index was chosen.
  pub hnsw_index: bool,
  /// Catalog metadata of the chosen index.
  pub index_meta: Option<IndexMeta>,
  /// Column hints for pushdown classification.
  pub col_hint_li: Vec<ColumnHint>,
  /// Replica routing hint.
  pub replica_read: ReplicaRead,
  /// Stale-read hint.
  pub stale_read: StaleRead,
  /// Whether text collation is binary and safe for canonical hashing.
  pub collation_is_binary: bool,
  /// Follower-read hedge threshold forwarded to every region request.
  pub busy_threshold_ms: u64,
  /// Whether `READ COMMITTED` may use `RcCheckTs` skip-wait reads.
  pub rc_check_ts: bool,
  /// Placement of the scanned table when the plan node carries none.
  pub tier_policy: TierPolicy,
}

impl Default for SplitterCtx {
  fn default() -> Self {
    Self {
      paging_size: 0,
      cop_cache: false,
      hnsw_index: false,
      index_meta: None,
      col_hint_li: Vec::new(),
      replica_read: ReplicaRead::Leader,
      stale_read: StaleRead::None,
      collation_is_binary: true,
      busy_threshold_ms: 0,
      rc_check_ts: false,
      tier_policy: TierPolicy::HOT_ONLY,
    }
  }
}

/// One partition top-N extracted from a window.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionTopN {
  /// Partition expressions.
  pub partition_by: Vec<u32>,
  /// Order keys.
  pub order_li: Vec<SortKey>,
  /// Rows kept per partition.
  pub k: u64,
}

/// One vector top-N extracted from `ORDER BY distance LIMIT k`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorTopN {
  /// Distance metric.
  pub metric: FuncId,
  /// Rows kept.
  pub k: u64,
}

/// Result of aggregating one logical `Aggregate` node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AggAnalysis {
  /// Whether the aggregate may run in TiKV at all.
  pub pushable: bool,
  /// Partial family when pushable.
  pub partial: Option<PartialAggKind>,
  /// Whether the local coordinator must still merge partial results.
  pub two_stage: bool,
  /// Reason a blacklisted aggregate stays local.
  pub reason: Option<&'static str>,
}

/// PostgreSQL-bound splitter, the default used by the PostgreSQL front end.
pub type PgSplitter<'a> = TiKvPushdownSplitter<'a, PgDialect>;

/// Walks a logical plan and splits it into a TiKV DAG and local operators.
pub struct TiKvPushdownSplitter<'a, D: SqlDialect = PgDialect> {
  plan: PlanRef<'a>,
  ctx: SplitterCtx,
  dialect: PhantomData<D>,
}

impl<'a, D: SqlDialect> TiKvPushdownSplitter<'a, D> {
  /// Builds a splitter over one plan.
  pub const fn new(plan: PlanRef<'a>, ctx: SplitterCtx) -> Self {
    Self {
      plan,
      ctx,
      dialect: PhantomData,
    }
  }

  /// Splits the pipeline rooted at `root`.
  pub fn split(self, root: PlanId) -> Result<PushdownPlan> {
    let mut active = vec![false; self.plan.node_li.len()];
    let state = self.walk(root, &mut active)?;
    let scope_id = state
      .scan
      .as_ref()
      .map(|scan| scan.scope_id)
      .or_else(|| state.index.as_ref().map(|scan| scan.scope_id))
      .flatten();
    let tier_policy = state
      .scan
      .as_ref()
      .map(|scan| scan.tier_policy)
      .or_else(|| state.index.as_ref().map(|scan| scan.tier_policy))
      .unwrap_or(self.ctx.tier_policy);
    // A cold table has no TiKV range at all: the executor reads archived
    // segments, so pushing a DAG or a key range would query the wrong source.
    // Every operator above the scan still runs locally over those segments.
    if matches!(tier_policy.tier, StorageTier::Cold) {
      let mut local_li = Vec::new();
      if state.has_join {
        local_li.push(LocalExec::Join);
      }
      if state.scan.is_some() || state.index.is_some() {
        local_li.push(LocalExec::KvScan);
      }
      if !state.filter_li.is_empty() || state.above_filter_cnt > 0 {
        local_li.push(LocalExec::LocalFilter {
          pred_cnt: filter_cnt(&state),
        });
      }
      if state.agg.is_some() {
        local_li.push(LocalExec::FinalAgg);
      }
      if state.window.is_some() {
        local_li.push(LocalExec::WindowAgg);
      }
      if state.sort_cnt > 0 {
        local_li.push(LocalExec::Sort);
      }
      if state.distinct {
        local_li.push(LocalExec::Distinct);
      }
      if needs_local_limit(&state) {
        local_li.push(LocalExec::Limit);
      }
      return Ok(PushdownPlan {
        exec_li: Vec::new(),
        local_li,
        read: self.read_strategy(),
        range_li: Vec::new(),
        paging_size: 0,
        scope_id,
        has_join: state.has_join,
        runtime_filter: None,
        output_offset_li: output_offset_li(out_col_cnt(&state)),
        out_field_li: state.out_ty_li.clone(),
        primary_col_id_li: Vec::new(),
        req_type: REQ_TYPE_DAG,
        scan_route: ScanRoute::ColdSegment,
      });
    }
    let scan_route = match tier_policy.tier {
      StorageTier::Hybrid => ScanRoute::HybridUnion {
        cold_watermark_ts: tier_policy.cold_watermark_ts,
      },
      StorageTier::Hot | StorageTier::Cold => ScanRoute::HotTiKv,
    };
    let range_li = self.range_li(&state, scope_id)?;
    let runtime_filter = if state.barrier || state.filter_above {
      None
    } else {
      self.static_in_hint(&state)
    };
    let mut local_li = Vec::new();
    let mut exec_li = Vec::new();
    let mut paging_size = self.ctx.paging_size;

    if state.barrier {
      if state.has_join {
        local_li.push(LocalExec::Join);
      }
      if state.unsupported {
        local_li.push(LocalExec::Exchange);
      }
      if state.scan.is_some() || state.index.is_some() {
        local_li.push(LocalExec::KvScan);
      }
      if state.agg.is_some() {
        local_li.push(LocalExec::FinalAgg);
      }
      if state.window.is_some() {
        local_li.push(LocalExec::WindowAgg);
      }
      if state.sort_cnt > 0 {
        local_li.push(LocalExec::Sort);
      }
      if state.distinct {
        local_li.push(LocalExec::Distinct);
      }
      if needs_local_limit(&state) {
        local_li.push(LocalExec::Limit);
      }
      let read = self.read_strategy();
      let out_field_li = state.out_ty_li.clone();
      let offset_li = output_offset_li(out_col_cnt(&state));
      return Ok(PushdownPlan {
        exec_li,
        local_li,
        read,
        range_li,
        paging_size,
        scope_id,
        has_join: state.has_join,
        runtime_filter: None,
        output_offset_li: offset_li,
        out_field_li,
        primary_col_id_li: Vec::new(),
        req_type: REQ_TYPE_DAG,
        scan_route,
      });
    }

    let order_preserved = state.agg.is_none()
      && state.window.is_none()
      && !state.distinct
      && !state.filter_above
      && !state.has_join;
    let mut pushed_sort = false;
    if let Some(index) = &state.index {
      let supports = self
        .ctx
        .index_meta
        .as_ref()
        .map_or(index.index_only, |meta| {
          index.index_only && supports_tikv_index_pushdown(meta)
        });
      if supports {
        let mut primary_col_id_len = 1u32;
        if index.scope_id.is_some() {
          primary_col_id_len = primary_col_id_len.saturating_add(1);
        }
        // `col_li` lists index key columns first and the row handle last, so
        // only the handle is a primary-column identifier. Mode A prepends the
        // virtual scope column instead of taking it from the trailing slice.
        let mut primary_col_id_li = handle_col_id_li(&self.plan, index, 1);
        register_scope_col(&mut primary_col_id_li, index.scope_id);
        let (desc, sort_ok) = self.index_sort_ok(index, &state);
        pushed_sort = sort_ok && order_preserved;
        exec_li.push(TiKvExec::IndexScan {
          desc,
          index_id: index.index_id,
          primary_col_id_len,
          primary_col_id_li,
          scope_id: index.scope_id,
        });
      } else {
        local_li.push(LocalExec::KvScan);
      }
    } else if let Some(scan) = &state.scan {
      let mut primary_col_id_li = primary_col_id_li(&self.plan, scan);
      register_scope_col(&mut primary_col_id_li, scan.scope_id);
      let (desc, sort_ok) = table_sort_ok::<D>(&self.plan, scan, &state);
      pushed_sort = sort_ok && order_preserved;
      exec_li.push(TiKvExec::TableScan {
        desc,
        primary_col_id_li,
        scope_id: scan.scope_id,
      });
    }
    let primary_col_id_li = state
      .scan
      .as_ref()
      .map(|scan| primary_col_id_li(&self.plan, scan))
      .unwrap_or_default();
    let mut primary_col_id_li = primary_col_id_li;
    if let Some(scan) = &state.scan {
      register_scope_col(&mut primary_col_id_li, scan.scope_id);
    }
    if let Some(index) = &state.index {
      primary_col_id_li = handle_col_id_li(&self.plan, index, 1);
      register_scope_col(&mut primary_col_id_li, index.scope_id);
    }

    // The scan branch above has populated the handle columns, so the output
    // metadata is built only now.
    let out_field_li = state.out_ty_li.clone();
    let offset_li = output_offset_li(out_col_cnt(&state));

    if !exec_li.is_empty() {
      let local_cnt = self.push_selection(&state, &mut exec_li, &mut local_li);
      let offset_ok = !state.offset_non_const && !state.limit_non_const;
      let row_limit = state
        .limit
        .zip(state.offset)
        .map(|(limit, offset)| limit.saturating_add(offset));
      let simple_input =
        state.agg.is_none() && state.window.is_none() && !state.distinct && !state.filter_above;
      let projection_ok = state.project_cnt > 0
        && state.agg.is_none()
        && state.window.is_none()
        && !state.distinct
        && !state.filter_above
        && state.sort_cnt == 0
        && state.above_filter_cnt == 0
        && local_cnt == 0
        && !state.has_join
        && self.projection_safe(&state);
      if projection_ok {
        exec_li.push(TiKvExec::Projection {
          item_cnt: state.project_cnt,
        });
      }
      if let Some(agg) = &state.agg
        && local_cnt == 0
        && !state.distinct
        && state.window.is_none()
        && !state.filter_above
      {
        let analysis = analyze_aggregate(&self.plan, agg, &self.ctx.col_hint_li);
        if analysis.pushable
          && let Some(partial) = analysis.partial
        {
          exec_li.push(TiKvExec::PartialAgg { kind: partial });
        }
        local_li.push(LocalExec::FinalAgg);
      } else if state.agg.is_some() {
        local_li.push(LocalExec::FinalAgg);
      }
      if let Some(window) = &state.window {
        let k = state
          .window_k
          .or_else(|| partition_limit(&self.plan, window, &state.filter_li));
        let topn_ok = local_cnt == 0
          && !state.distinct
          && offset_ok
          && !state.filter_above
          && state.sort_cnt == 0
          && state.agg.is_none();
        if let Some(topn) = detect_partition_top_n(&self.plan, window, k)
          && topn_ok
        {
          paging_size = 0;
          exec_li.push(TiKvExec::TopN {
            k: topn.k,
            partition_by: topn.partition_by.clone(),
            paging_size: 0,
            vector_metric: None,
          });
          local_li.push(LocalExec::PartitionTopN);
        }
        local_li.push(LocalExec::WindowAgg);
      }
      let can_push_limit = local_cnt == 0
        && !state.distinct
        && state.agg.is_none()
        && state.window.is_none()
        && offset_ok
        && !state.filter_above
        && state.sort_cnt == 0;
      if let Some(limit) = row_limit
        && can_push_limit
      {
        exec_li.push(TiKvExec::Limit { limit });
      }
      if state.sort_cnt == 1
        && simple_input
        && local_cnt == 0
        && offset_ok
        && let Some(vector) = detect_vector_top_n(&self.plan, &state.sort_key_li, row_limit)
        && !self.ctx.hnsw_index
      {
        paging_size = 0;
        exec_li.push(TiKvExec::TopN {
          k: vector.k,
          partition_by: Vec::new(),
          paging_size: 0,
          vector_metric: Some(vector.metric),
        });
      }
      if state.sort_cnt > 0 && !pushed_sort {
        local_li.push(LocalExec::Sort);
      }
      if state.distinct {
        local_li.push(LocalExec::Distinct);
      }
      if needs_local_limit(&state) {
        local_li.push(LocalExec::Limit);
      }
    }

    let read = self.read_strategy();
    Ok(PushdownPlan {
      exec_li,
      local_li,
      read,
      range_li,
      paging_size,
      scope_id,
      has_join: state.has_join,
      runtime_filter,
      output_offset_li: offset_li,
      out_field_li,
      primary_col_id_li,
      req_type: REQ_TYPE_DAG,
      scan_route,
    })
  }

  /// Whether every projection expression is safe to evaluate inside TiKV.
  fn projection_safe(&self, state: &WalkState) -> bool {
    let (col_hint_li, param_hint_li) = self.schema_hint(state);
    let hint = SchemaHint::new(&col_hint_li, &param_hint_li);
    state.project_item_li.iter().all(|expr| {
      if state.rls && !is_leakproof(&self.plan, *expr) {
        return false;
      }
      if !dialect_pushdown_safe::<D>(&self.plan, *expr, &hint) {
        return false;
      }
      matches!(
        is_tikv_pushable(&self.plan.expr, *expr, &hint, dialect_eval_policy::<D>()),
        TiKvPushdownPolicy::ExactPushable
      )
    })
  }

  /// Forces a linear-consistent read strategy for locking or writing statements.
  fn read_strategy(&self) -> ReadStrategy {
    let base = if self.ctx.cop_cache {
      ReadStrategy::cop_cache()
    } else {
      ReadStrategy::store_batch()
    };
    let read_only = self.plan.lock_li.is_empty() && self.plan.stmt_kind == StmtKind::Select;
    base
      .with_replica_read(self.ctx.replica_read)
      .with_stale_read(self.ctx.stale_read)
      .with_busy_threshold_ms(self.ctx.busy_threshold_ms)
      .with_rc_check_ts(self.ctx.rc_check_ts)
      .with_read_only(read_only)
  }

  fn range_li(&self, state: &WalkState, scope_id: Option<ScopeId>) -> Result<Vec<KeyRange>> {
    let Some(key_slot) = state.key_slot else {
      return Ok(vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]);
    };
    if key_slot == u32::MAX {
      return Ok(vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]);
    }
    let mut acc: Option<Vec<KeyRange>> = None;
    for &filter in &state.filter_li {
      // Pruning the key range also happens before the security barrier: a
      // non-leakproof user predicate must not narrow rows the policy hides.
      if state.rls && !state.rls_filter_li.contains(&filter) && !is_leakproof(&self.plan, filter) {
        continue;
      }
      let next = prune_scan(&self.plan, Some(filter), key_slot, scope_id)?.range_li;
      acc = Some(match acc {
        Some(current) => intersect_list(&current, &next),
        None => next,
      });
    }
    Ok(acc.unwrap_or_else(|| {
      vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]
    }))
  }

  fn push_selection(
    &self,
    state: &WalkState,
    exec_li: &mut Vec<TiKvExec>,
    local_li: &mut Vec<LocalExec>,
  ) -> u32 {
    let mut local_cnt = state.above_filter_cnt;
    if state.filter_li.is_empty() {
      if local_cnt > 0 {
        local_li.push(LocalExec::LocalFilter {
          pred_cnt: local_cnt,
        });
      }
      return local_cnt;
    }
    let (col_hint_li, param_hint_li) = self.schema_hint(state);
    let hint = SchemaHint::new(&col_hint_li, &param_hint_li);
    let mut push_li = Vec::new();
    // Evaluate RLS predicates ahead of user filters to preserve security-barrier order.
    let ordered_filter_li: Vec<ExprId> = state
      .rls_filter_li
      .iter()
      .copied()
      .chain(
        state
          .filter_li
          .iter()
          .copied()
          .filter(|filter| !state.rls_filter_li.contains(filter)),
      )
      .collect();
    for filter in ordered_filter_li {
      let is_rls = state.rls_filter_li.contains(&filter);
      for conjunct in conjunct_li(&self.plan, filter) {
        // Storage evaluates a pushed conjunct while the row policy has not
        // yet hidden the row. Only leakproof expressions may cross that
        // boundary; anything else stays in a local filter above the scan.
        if state.rls && !is_rls && !is_leakproof(&self.plan, conjunct) {
          local_cnt = local_cnt.saturating_add(1);
          continue;
        }
        if !dialect_pushdown_safe::<D>(&self.plan, conjunct, &hint) {
          local_cnt = local_cnt.saturating_add(1);
          continue;
        }
        match is_tikv_pushable(&self.plan.expr, conjunct, &hint, dialect_eval_policy::<D>()) {
          TiKvPushdownPolicy::ExactPushable => push_li.push(conjunct),
          TiKvPushdownPolicy::GuardPushable(guard)
            if guard_satisfied(guard, &self.plan, &hint, conjunct) =>
          {
            push_li.push(conjunct);
          }
          TiKvPushdownPolicy::GuardPushable(_) | TiKvPushdownPolicy::LocalOnly => {
            local_cnt = local_cnt.saturating_add(1);
          }
        }
      }
    }
    if !push_li.is_empty() {
      exec_li.push(TiKvExec::Selection { pred_li: push_li });
    }
    if local_cnt > 0 {
      local_li.push(LocalExec::LocalFilter {
        pred_cnt: local_cnt,
      });
    }
    local_cnt
  }

  fn schema_hint(&self, state: &WalkState) -> (Vec<ColumnHint>, Vec<ColumnHint>) {
    let mut col_hint_li = self.ctx.col_hint_li.clone();
    let max_slot = self
      .plan
      .expr
      .node_li()
      .iter()
      .filter_map(|node| match node {
        ExprNode::Column(slot) => Some(*slot as usize),
        _ => None,
      })
      .max();
    if let Some(max_slot) = max_slot
      && col_hint_li.len() <= max_slot
    {
      col_hint_li.resize(max_slot + 1, ColumnHint::new(SqlType::Unknown));
    }
    // Fill slots reserved above with the real column type; an already-known
    // hint from the caller always wins.
    for (index, node) in self.plan.expr.node_li().iter().enumerate() {
      let ExprNode::Column(slot) = node else {
        continue;
      };
      let Some(hint) = col_hint_li.get_mut(*slot as usize) else {
        continue;
      };
      if hint.kind != SqlType::Unknown {
        continue;
      }
      let ty = self
        .plan
        .expr_ty_li
        .get(index)
        .map_or(SqlType::Unknown, |ty| ty.sql_type);
      if ty != SqlType::Unknown {
        *hint = ColumnHint::new(ty);
      }
    }
    let _ = state;
    let param_hint_li = self
      .plan
      .param_li
      .iter()
      .map(|param| {
        ColumnHint::new(if param.sql_type == SqlType::Unknown {
          SqlType::Text
        } else {
          param.sql_type
        })
      })
      .collect();
    (col_hint_li, param_hint_li)
  }

  fn static_in_hint(&self, state: &WalkState) -> Option<RuntimeFilterHint> {
    if !self.ctx.collation_is_binary {
      return None;
    }
    for &filter in &state.filter_li {
      if state.rls && !state.rls_filter_li.contains(&filter) && !is_leakproof(&self.plan, filter) {
        continue;
      }
      if let Some(hint) = static_in_hint(&self.plan, filter, &self.ctx) {
        return Some(hint);
      }
    }
    None
  }

  fn index_sort_ok(&self, index: &IndexScanNode, state: &WalkState) -> (bool, bool) {
    if state.sort_key_li.len() != 1 {
      return (false, false);
    }
    let key = state.sort_key_li[0];
    let nulls = resolve_null_order::<D>(key.dir, key.null_order);
    let natural = natural_scan_nulls(key.dir);
    if nulls != natural {
      return (false, false);
    }
    let Some(ExprNode::Column(slot)) = self.plan.expr.node(key.expr) else {
      return (false, false);
    };
    if *slot != index.key_slot {
      return (false, false);
    }
    let meta_col = self
      .ctx
      .index_meta
      .as_ref()
      .and_then(|meta| meta.key_col_li.first().copied());
    let scan_col = self
      .plan
      .col_ref_li
      .get(index.col_li.start as usize)
      .copied();
    if meta_col != scan_col || meta_col.is_none() {
      return (false, false);
    }
    match key.dir {
      SortDir::Asc | SortDir::Default => (false, true),
      SortDir::Desc => (true, true),
    }
  }

  /// Post-order walk: every operator merges its children before deciding
  /// whether a filter sits above a shape-changing operator.
  fn walk(&self, id: PlanId, active: &mut [bool]) -> Result<WalkState> {
    let index = id.index();
    if index >= self.plan.node_li.len() {
      return Err(Error::InvalidPlan("plan node is missing"));
    }
    if active[index] {
      // Recursive CTE back-edge: stop descending and keep the plan local.
      return Ok(WalkState {
        barrier: true,
        ..WalkState::default()
      });
    }
    active[index] = true;
    let state = self.walk_node(id, active);
    active[index] = false;
    state
  }

  fn walk_node(&self, id: PlanId, active: &mut [bool]) -> Result<WalkState> {
    let Some(node) = self.plan.node(id) else {
      return Err(Error::InvalidPlan("plan node is missing"));
    };
    match node {
      PlanNode::Scan(scan) => {
        let mut state = WalkState {
          key_slot: Some(scan.key_slot),
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          scan: Some(scan.clone()),
          ..WalkState::default()
        };
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        Ok(state)
      }
      PlanNode::IndexScan(scan) => {
        let mut state = WalkState {
          key_slot: Some(scan.key_slot),
          scan_col_cnt: scan.col_li.end.saturating_sub(scan.col_li.start),
          index: Some(scan.clone()),
          ..WalkState::default()
        };
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        Ok(state)
      }
      PlanNode::Filter { input, pred } => {
        let mut state = self.walk(*input, active)?;
        if state.shape_changed || state.barrier {
          state.filter_above = true;
          state.above_filter_cnt = state.above_filter_cnt.saturating_add(1);
        } else {
          state.filter_li.push(*pred);
        }
        Ok(state)
      }
      PlanNode::Project { input, item_li } => {
        let mut state = self.walk(*input, active)?;
        state.project_cnt = item_li.end.saturating_sub(item_li.start);
        state.project_item_li.clear();
        // The outermost projection defines the result schema; a later
        // post-order visit overwrites an inner projection's metadata.
        state.out_ty_li.clear();
        for index in item_li.start..item_li.end {
          if let Some(item) = self.plan.project_item_li.get(index as usize) {
            state.project_item_li.push(item.expr);
            state.out_ty_li.push(self.plan.expr_ty(item.expr).sql_type);
          }
        }
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Aggregate(agg) => {
        let mut state = self.walk(agg.input, active)?;
        state.agg = Some(agg.clone());
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Window(window) => {
        let mut state = self.walk(window.input, active)?;
        state.window_k = window_limit(&self.plan, window, &state.filter_li);
        state.window = Some(window.clone());
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Sort { input, key_li } => {
        let mut state = self.walk(*input, active)?;
        state.sort_key_li.clear();
        for index in key_li.start..key_li.end {
          if let Some(key) = self.plan.sort_key_li.get(index as usize) {
            let mut key = *key;
            key.expr = resolve_sort_expr(&self.plan, *input, key.expr);
            state.sort_key_li.push(key);
          }
        }
        state.sort_cnt = state.sort_key_li.len() as u32;
        Ok(state)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let mut state = self.walk(*input, active)?;
        if state.limit.is_some()
          || state.offset.is_some()
          || state.offset_non_const
          || state.limit_non_const
        {
          // Nested `Limit` nodes cannot safely merge pushed bounds into one scan limit.
          state.limit = None;
          state.offset = None;
          state.limit_non_const = true;
          state.offset_non_const = true;
          state.filter_above = true;
          state.barrier = true;
        } else {
          if let Some(limit) = limit {
            match literal_u64(&self.plan, *limit) {
              Some(value) => state.limit = Some(value),
              None => state.limit_non_const = true,
            }
          }
          match offset {
            Some(offset) => match literal_u64(&self.plan, *offset) {
              Some(value) => state.offset = Some(value),
              None => state.offset_non_const = true,
            },
            None => state.offset = Some(0),
          }
        }
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Distinct { input, .. } => {
        let mut state = self.walk(*input, active)?;
        state.distinct = true;
        state.shape_changed = true;
        Ok(state)
      }
      PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => self.walk(*input, active),
      PlanNode::Join(_) => Ok(WalkState {
        has_join: true,
        barrier: true,
        ..WalkState::default()
      }),
      PlanNode::SetOp { .. }
      | PlanNode::Values(_)
      | PlanNode::TableFunc(_)
      | PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => Ok(WalkState {
        unsupported: true,
        barrier: true,
        ..WalkState::default()
      }),
      PlanNode::SingleRow => Ok(WalkState {
        unsupported: true,
        ..WalkState::default()
      }),
    }
  }
}

#[derive(Debug, Default)]
struct WalkState {
  scan: Option<ScanNode>,
  index: Option<IndexScanNode>,
  agg: Option<AggregateNode>,
  window: Option<WindowNode>,
  window_k: Option<u64>,
  filter_li: Vec<ExprId>,
  /// Filters that belong to a row-security `USING` barrier.
  rls_filter_li: Vec<ExprId>,
  /// Whether a row-security predicate filters this scan.
  rls: bool,
  /// Count of filters that sit above a shape-changing operator.
  above_filter_cnt: u32,
  sort_key_li: Vec<SortKey>,
  sort_cnt: u32,
  limit: Option<u64>,
  offset: Option<u64>,
  offset_non_const: bool,
  limit_non_const: bool,
  project_cnt: u32,
  project_item_li: Vec<ExprId>,
  key_slot: Option<u32>,
  has_join: bool,
  distinct: bool,
  unsupported: bool,
  barrier: bool,
  filter_above: bool,
  /// Whether an operator between the scan and this point changed row shape.
  shape_changed: bool,
  out_ty_li: Vec<SqlType>,
  scan_col_cnt: u32,
}

mod helpers;

use helpers::*;
pub use helpers::{analyze_aggregate, conjunct_li, detect_partition_top_n, detect_vector_top_n};
