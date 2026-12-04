//! Greedy legality splitter between TiKV coprocessor and the local executor.

use core::{marker::PhantomData, slice};

use anydb_base::{ColId, IndexId, KeyRange, ScopeId, SqlType, StorageTier, TierPolicy};
use anydb_catalog::IndexMeta;
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, ExprId, ExprNode, FuncId, PushdownGuard, SchemaHint,
  TiKvPushdownPolicy, UnaryOp, is_tikv_pushable,
};
use anydb_index::supports_tikv_index_pushdown;
use anydb_sql_dialect::{PgDialect, PushdownFeature, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use xor_filter::FastLocalBloom;

use crate::{
  Error, Result,
  context::resolve_null_order,
  ir::{
    AggFunc, AggItem, AggregateNode, BoundValue, IndexScanNode, PlanId, PlanNode, PlanRef,
    ScanNode, ScanRoute, Slot, SortKey, WindowFunc, WindowItem, WindowNode,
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
  /// Query row limit.
  pub limit: Option<u64>,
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
      limit: None,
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
    let mut state = WalkState::default();
    self.walk(root, &mut state)?;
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
      if !state.filter_li.is_empty() {
        local_li.push(LocalExec::LocalFilter {
          pred_cnt: u32::try_from(state.filter_li.len()).unwrap_or(u32::MAX),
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
      if state.limit.is_some() || state.offset_non_const || state.offset.unwrap_or(0) > 0 {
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
      if state.kv_scan {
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
      if state.limit.is_some() || state.offset_non_const {
        local_li.push(LocalExec::Limit);
      }
      let read = self.read_strategy();
      let out_field_li = state.out_ty_li.clone();
      let offset_li = output_offset_li(out_col_cnt(&state));
      let primary_col_id_li = state.primary_col_id_li.clone();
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
        primary_col_id_li,
        req_type: REQ_TYPE_DAG,
        scan_route,
      });
    }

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
        state.primary_col_id_li = primary_col_id_li.clone();
        let (desc, sort_ok) = self.index_sort_ok(index, &state);
        exec_li.push(TiKvExec::IndexScan {
          desc,
          index_id: index.index_id,
          primary_col_id_len,
          primary_col_id_li,
          scope_id: index.scope_id,
        });
        pushed_sort = sort_ok;
      } else {
        local_li.push(LocalExec::KvScan);
      }
    } else if let Some(scan) = &state.scan {
      let mut primary_col_id_li = self
        .plan
        .col_ref_li
        .get(scan.col_li.start as usize)
        .copied()
        .map_or_else(Vec::new, |col| vec![col]);
      register_scope_col(&mut primary_col_id_li, scan.scope_id);
      state.primary_col_id_li = primary_col_id_li.clone();
      let (desc, sort_ok) = table_sort_ok(&self.plan, scan, &state);
      exec_li.push(TiKvExec::TableScan {
        desc,
        primary_col_id_li,
        scope_id: scan.scope_id,
      });
      pushed_sort = sort_ok;
    }

    // The scan branch above has populated the handle columns, so the output
    // metadata is built only now.
    let out_field_li = state.out_ty_li.clone();
    let offset_li = output_offset_li(out_col_cnt(&state));
    let primary_col_id_li = state.primary_col_id_li.clone();

    if !exec_li.is_empty() {
      let local_cnt = self.push_selection(&state, &mut exec_li, &mut local_li);
      let offset_ok = !state.offset_non_const;
      let row_limit = state
        .limit
        .zip(state.offset)
        .map(|(limit, offset)| limit.saturating_add(offset));
      let simple_input =
        state.agg.is_none() && state.window.is_none() && !state.distinct && !state.filter_above;
      if state.project_cnt > 0
        && state.agg.is_none()
        && state.window.is_none()
        && !state.filter_above
      {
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
      if state.limit.is_some() || state.offset_non_const || state.offset.unwrap_or(0) > 0 {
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

  fn read_strategy(&self) -> ReadStrategy {
    let base = if self.ctx.cop_cache {
      ReadStrategy::cop_cache()
    } else {
      ReadStrategy::store_batch()
    };
    base
      .with_replica_read(self.ctx.replica_read)
      .with_stale_read(self.ctx.stale_read)
      .with_busy_threshold_ms(self.ctx.busy_threshold_ms)
      .with_rc_check_ts(self.ctx.rc_check_ts)
  }

  fn range_li(&self, state: &WalkState, scope_id: Option<ScopeId>) -> Result<Vec<KeyRange>> {
    let Some(key_slot) = state.key_slot else {
      return Ok(vec![match scope_id {
        Some(scope) => scope_range(scope),
        None => KeyRange::all(),
      }]);
    };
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
    if state.filter_li.is_empty() {
      return 0;
    }
    let (col_hint_li, param_hint_li) = self.schema_hint(state);
    let hint = SchemaHint::new(&col_hint_li, &param_hint_li);
    let mut push_li = Vec::new();
    let mut local_cnt = 0u32;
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
        match is_tikv_pushable(&self.plan.expr, conjunct, &hint) {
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
    for (index, node) in self.plan.expr.node_li().iter().enumerate() {
      if let ExprNode::Column(slot) = node
        && col_hint_li.len() <= *slot as usize
      {
        let ty = self
          .plan
          .expr_ty_li
          .get(index)
          .map_or(SqlType::Unknown, |ty| ty.sql_type);
        col_hint_li.resize(*slot as usize + 1, ColumnHint::new(ty));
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
      SortDir::Asc => (false, true),
      SortDir::Desc => (true, true),
      SortDir::Default => (false, false),
    }
  }

  fn walk(&self, id: PlanId, state: &mut WalkState) -> Result<()> {
    let Some(node) = self.plan.node(id) else {
      return Err(Error::InvalidPlan("plan node is missing"));
    };
    match node {
      PlanNode::Scan(scan) => {
        state.key_slot = Some(scan.key_slot);
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        state.scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start);
        state.scan = Some(scan.clone());
        Ok(())
      }
      PlanNode::IndexScan(scan) => {
        state.key_slot = Some(scan.key_slot);
        let rls = self.plan.is_rls_scan(id);
        if let Some(filter) = scan.filter {
          state.filter_li.push(filter);
          if rls {
            state.rls = true;
            state.rls_filter_li.push(filter);
          }
        }
        state.scan_col_cnt = scan.col_li.end.saturating_sub(scan.col_li.start);
        state.index = Some(scan.clone());
        Ok(())
      }
      PlanNode::Filter { input, pred } => {
        if state.agg.is_some() || state.window.is_some() || state.barrier {
          state.filter_above = true;
        }
        state.filter_li.push(*pred);
        self.walk(*input, state)
      }
      PlanNode::Project { input, item_li } => {
        state.project_cnt = item_li.end.saturating_sub(item_li.start);
        // The outermost projection defines the result schema, so its item
        // types become the response `FieldType` list.
        if state.out_ty_li.is_empty() {
          for index in item_li.start..item_li.end {
            if let Some(item) = self.plan.project_item_li.get(index as usize) {
              state.out_ty_li.push(self.plan.expr_ty(item.expr).sql_type);
            }
          }
        }
        self.walk(*input, state)
      }
      PlanNode::Aggregate(agg) => {
        state.agg = Some(agg.clone());
        self.walk(agg.input, state)
      }
      PlanNode::Window(window) => {
        state.window = Some(window.clone());
        state.window_k = window_limit(&self.plan, window, &state.filter_li);
        self.walk(window.input, state)
      }
      PlanNode::Sort { input, key_li } => {
        state.sort_key_li.clear();
        for index in key_li.start..key_li.end {
          if let Some(key) = self.plan.sort_key_li.get(index as usize) {
            let mut key = *key;
            key.expr = resolve_sort_expr(&self.plan, *input, key.expr);
            state.sort_key_li.push(key);
          }
        }
        state.sort_cnt = state.sort_key_li.len() as u32;
        self.walk(*input, state)
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        if state.limit.is_some() || state.offset.is_some() || state.offset_non_const {
          // Nested `Limit` nodes cannot safely merge pushed bounds into one scan limit.
          state.limit = None;
          state.offset = None;
          state.offset_non_const = true;
          state.filter_above = true;
          state.barrier = true;
        } else {
          if let Some(limit) = limit {
            state.limit = literal_u64(&self.plan, *limit);
          }
          match offset {
            Some(offset) => match literal_u64(&self.plan, *offset) {
              Some(value) => state.offset = Some(value),
              None => state.offset_non_const = true,
            },
            None => state.offset = Some(0),
          }
        }
        self.walk(*input, state)
      }
      PlanNode::Distinct { input, .. } => {
        state.distinct = true;
        self.walk(*input, state)
      }
      PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => self.walk(*input, state),
      PlanNode::Join(_) => {
        state.has_join = true;
        state.barrier = true;
        Ok(())
      }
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
      | PlanNode::Explain(_) => {
        state.unsupported = true;
        state.barrier = true;
        Ok(())
      }
      PlanNode::SingleRow => {
        state.unsupported = true;
        Ok(())
      }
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
  sort_key_li: Vec<SortKey>,
  sort_cnt: u32,
  limit: Option<u64>,
  offset: Option<u64>,
  offset_non_const: bool,
  project_cnt: u32,
  key_slot: Option<u32>,
  has_join: bool,
  kv_scan: bool,
  distinct: bool,
  unsupported: bool,
  barrier: bool,
  filter_above: bool,
  out_ty_li: Vec<SqlType>,
  primary_col_id_li: Vec<ColId>,
  scan_col_cnt: u32,
}

/// Null placement a forward or reverse primary-key scan produces.
const fn natural_scan_nulls(dir: SortDir) -> NullOrder {
  match dir {
    SortDir::Desc => NullOrder::Last,
    SortDir::Default | SortDir::Asc => NullOrder::First,
  }
}

/// Whether `ty` is one of the unsigned integer widths.
const fn is_unsigned_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  )
}

/// Whether `D` evaluates every operator in `root` identically inside TiKV.
fn dialect_pushdown_safe<D: SqlDialect>(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Binary {
      op: BinaryOp::Div | BinaryOp::Mod,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::DivExpr),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::ConcatExpr),
    ExprNode::Binary {
      op: BinaryOp::LikeInsensitive,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::CaseInsensitiveLike),
    ExprNode::Text("") => safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull),
    ExprNode::Param(slot) => {
      if matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(BoundValue::Text(text))) if text.is_empty()
      ) {
        safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull);
      }
    }
    ExprNode::Column(slot) => {
      if hint
        .column(*slot)
        .is_some_and(|col| is_unsigned_type(col.kind))
      {
        safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt);
      }
    }
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Unary { .. }
    | ExprNode::Cast { .. }
    | ExprNode::And(..)
    | ExprNode::Or(..)
    | ExprNode::Not(_)
    | ExprNode::IsDistinct { .. }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::FuncCall { .. }
    | ExprNode::Binary { .. } => {}
  });
  safe
}

/// Number of columns emitted when no projection sits above the scan.
fn out_col_cnt(state: &WalkState) -> usize {
  if state.out_ty_li.is_empty() {
    state.scan_col_cnt as usize
  } else {
    state.out_ty_li.len()
  }
}

/// Whether one binary operator can be evaluated without raising an error.
///
/// This is the conservative `LEAKPROOF` whitelist used in front of a
/// row-security barrier: arithmetic that can overflow or divide by zero,
/// pattern matching, concatenation and every user function stay out.
const fn binary_leakproof(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::Ne
      | BinaryOp::Lt
      | BinaryOp::Le
      | BinaryOp::Gt
      | BinaryOp::Ge
      | BinaryOp::BitAnd
      | BinaryOp::BitOr
      | BinaryOp::BitXor
  )
}

/// Whether `expr` is safe to evaluate before a row-security predicate.
fn is_leakproof(plan: &PlanRef<'_>, expr: ExprId) -> bool {
  let Some(node) = plan.expr.node(expr) else {
    return false;
  };
  match node {
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Column(_)
    | ExprNode::Param(_) => true,
    ExprNode::Unary { op, arg } => {
      matches!(
        op,
        UnaryOp::Not
          | UnaryOp::IsNull
          | UnaryOp::IsNotNull
          | UnaryOp::IsTrue
          | UnaryOp::IsFalse
          | UnaryOp::IsUnknown
          | UnaryOp::BitNot
      ) && is_leakproof(plan, *arg)
    }
    ExprNode::Binary { op, left, right } => {
      binary_leakproof(*op) && is_leakproof(plan, *left) && is_leakproof(plan, *right)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      is_leakproof(plan, *left) && is_leakproof(plan, *right)
    }
    ExprNode::Not(inner) => is_leakproof(plan, *inner),
    ExprNode::IsDistinct { left, right, .. } => {
      is_leakproof(plan, *left) && is_leakproof(plan, *right)
    }
    // Casts, `CASE`, `COALESCE`, `NULLIF` and every function call may raise.
    ExprNode::Cast { .. }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::FuncCall { .. } => false,
  }
}

/// Splits a conjunctive predicate into its top-level `AND` leaves.
pub fn conjunct_li(plan: &PlanRef<'_>, root: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out.reverse();
  out
}

/// Classifies one logical aggregate for TiKV pushdown.
pub fn analyze_aggregate(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  hint_li: &[ColumnHint],
) -> AggAnalysis {
  let mut partial: Option<PartialAggKind> = None;
  for index in agg.group_li.start..agg.group_li.end {
    let Some(expr) = plan.expr_ref_li.get(index as usize) else {
      continue;
    };
    if let Some(reason) = group_key_blacklist(plan, *expr, hint_li) {
      return AggAnalysis {
        pushable: false,
        partial: None,
        two_stage: true,
        reason: Some(reason),
      };
    }
  }
  for index in agg.agg_li.start..agg.agg_li.end {
    let Some(&agg_ref) = plan.agg_ref_li.get(index as usize) else {
      continue;
    };
    let Some(item) = plan.agg_item_li.get(agg_ref as usize) else {
      continue;
    };
    if let Some(reason) = blacklist(item, plan, hint_li) {
      return AggAnalysis {
        pushable: false,
        partial: None,
        two_stage: true,
        reason: Some(reason),
      };
    }
    let kind = match item.func {
      AggFunc::Avg => Some(PartialAggKind::Avg),
      AggFunc::VarPop => Some(PartialAggKind::VarPop),
      AggFunc::VarSamp => Some(PartialAggKind::VarSamp),
      other => Some(PartialAggKind::Plain(other)),
    };
    partial = match (partial, kind) {
      (Some(existing), Some(next)) if existing != next => {
        return AggAnalysis {
          pushable: false,
          partial: None,
          two_stage: true,
          reason: Some("mixed partial aggregate families"),
        };
      }
      (Some(existing), _) => Some(existing),
      (None, next) => next,
    };
  }
  AggAnalysis {
    pushable: true,
    partial,
    two_stage: matches!(
      partial,
      Some(PartialAggKind::Avg | PartialAggKind::VarPop | PartialAggKind::VarSamp)
    ),
    reason: None,
  }
}

fn blacklist(item: &AggItem, plan: &PlanRef<'_>, hint_li: &[ColumnHint]) -> Option<&'static str> {
  if matches!(item.func, AggFunc::StringAgg | AggFunc::ArrayAgg) {
    return Some("string or array aggregate");
  }
  if item.distinct && !matches!(item.func, AggFunc::Min | AggFunc::Max) {
    return Some("DISTINCT aggregate");
  }
  if item.filter.is_some() {
    return Some("aggregate FILTER");
  }
  if let Some(arg) = item.arg
    && let Some(reason) = expr_agg_blacklist(plan, arg, hint_li)
  {
    return Some(reason);
  }
  if let Some(delim) = item.delim
    && expr_blacklist(plan, delim, hint_li).is_some()
  {
    return Some("unsafe string delimiter");
  }
  None
}

fn group_key_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  let mut reason = None;
  visit_expr(plan, root, &mut |id, node| {
    if reason.is_some() {
      return;
    }
    if let ExprNode::Column(slot) = node {
      match hint_li.get(*slot as usize) {
        Some(hint) => {
          if matches!(hint.kind, SqlType::Float4 | SqlType::Float8) {
            reason = Some("unverified stream aggregation over a float key");
          } else if hint.kind == SqlType::Numeric
            && !matches!(hint.numeric_prec, Some(prec) if prec <= 38)
          {
            reason = Some("numeric precision exceeds TiKV MyDecimal");
          } else if hint.collation == CollationHint::Locale {
            reason = Some("non-binary collation in stream aggregation");
          }
        }
        None if plan.expr_ty(id).sql_type == SqlType::Numeric => {
          reason = Some("numeric precision exceeds TiKV MyDecimal");
        }
        None => {}
      }
    }
    if reason.is_none()
      && matches!(plan.expr_ty(id).sql_type, SqlType::Float4 | SqlType::Float8)
      && !matches!(node, ExprNode::Column(_))
    {
      reason = Some("unverified stream aggregation over a float expression");
    }
  });
  reason
}

fn expr_agg_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  expr_blacklist(plan, root, hint_li).map(|_| "unsafe aggregate argument")
}

fn expr_blacklist(plan: &PlanRef<'_>, root: ExprId, hint_li: &[ColumnHint]) -> Option<()> {
  let mut unsafe_expr = false;
  visit_expr(plan, root, &mut |id, node| {
    if let ExprNode::Column(slot) = node {
      match hint_li.get(*slot as usize) {
        Some(hint) => {
          if hint.kind == SqlType::Numeric && !matches!(hint.numeric_prec, Some(prec) if prec <= 38)
          {
            unsafe_expr = true;
          }
          if hint.collation == CollationHint::Locale {
            unsafe_expr = true;
          }
        }
        None if plan.expr_ty(id).sql_type == SqlType::Numeric => unsafe_expr = true,
        None => {}
      }
    } else if plan.expr_ty(id).sql_type == SqlType::Numeric {
      unsafe_expr = true;
    }
  });
  if unsafe_expr { Some(()) } else { None }
}

fn visit_expr(plan: &PlanRef<'_>, root: ExprId, visit: &mut impl FnMut(ExprId, &ExprNode)) {
  let Some(node) = plan.expr.node(root) else {
    return;
  };
  visit(root, node);
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      visit_expr(plan, *arg, visit);
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      visit_expr(plan, *left, visit);
      visit_expr(plan, *right, visit);
    }
    ExprNode::Case { when_li, default } => {
      for index in when_li.start..when_li.end {
        if let Some(arg) = plan.expr.arg(index) {
          visit_expr(plan, arg, visit);
        }
      }
      visit_expr(plan, *default, visit);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      for index in range.start..range.end {
        if let Some(arg) = plan.expr.arg(index) {
          visit_expr(plan, arg, visit);
        }
      }
    }
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Column(_)
    | ExprNode::Param(_) => {}
  }
}

/// Extracts a `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` top-N.
pub fn detect_partition_top_n(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  k: Option<u64>,
) -> Option<PartitionTopN> {
  let k = k?;
  if k == 0 || window.window_li.end.saturating_sub(window.window_li.start) != 1 {
    return None;
  }
  if let Some(index) = (window.window_li.start..window.window_li.end).next() {
    let window_ref = plan.window_ref_li.get(index as usize)?;
    let item: &WindowItem = plan.window_item_li.get(*window_ref as usize)?;
    if !matches!(
      item.func,
      WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank
    ) || item.partition_li.end <= item.partition_li.start
      || item.order_li.end <= item.order_li.start
    {
      return None;
    }
    let mut partition_by = Vec::new();
    for expr_index in item.partition_li.start..item.partition_li.end {
      let expr = plan.expr_ref_li.get(expr_index as usize)?;
      match plan.expr.node(*expr) {
        Some(ExprNode::Column(slot)) => partition_by.push(*slot),
        _ => return None,
      }
    }
    let mut order_li = Vec::new();
    for key_index in item.order_li.start..item.order_li.end {
      if let Some(key) = plan.sort_key_li.get(key_index as usize) {
        order_li.push(*key);
      }
    }
    return Some(PartitionTopN {
      partition_by,
      order_li,
      k,
    });
  }
  None
}

/// Resolves a sort key that projects a hidden item back to its expression.
fn resolve_sort_expr(plan: &PlanRef<'_>, input: PlanId, expr: ExprId) -> ExprId {
  let Some(ExprNode::Column(slot)) = plan.expr.node(expr) else {
    return expr;
  };
  let Some(PlanNode::Project { item_li, .. }) = plan.node(input) else {
    return expr;
  };
  let Some(index) = item_li.start.checked_add(*slot) else {
    return expr;
  };
  if index >= item_li.end {
    return expr;
  }
  plan
    .project_item_li
    .get(index as usize)
    .map_or(expr, |item| item.expr)
}

/// Extracts a vector `ORDER BY distance LIMIT k`.
pub fn detect_vector_top_n(
  plan: &PlanRef<'_>,
  sort_key_li: &[SortKey],
  k: Option<u64>,
) -> Option<VectorTopN> {
  let k = k?;
  let key = sort_key_li.first()?;
  if key.dir != SortDir::Asc {
    return None;
  }
  let metric = match plan.expr.node(key.expr)? {
    ExprNode::FuncCall { id, .. } if is_vector_metric(*id) => *id,
    _ => return None,
  };
  Some(VectorTopN { metric, k })
}

fn is_vector_metric(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::VecL1Distance
      | FuncId::VecL2Distance
      | FuncId::VecCosineDistance
      | FuncId::VecNegativeInnerProduct
  )
}

fn window_limit(plan: &PlanRef<'_>, window: &WindowNode, filter_li: &[ExprId]) -> Option<u64> {
  filter_li
    .iter()
    .find_map(|filter| partition_limit(plan, window, slice::from_ref(filter)))
    .or_else(|| {
      window
        .qualify
        .and_then(|qualify| qualify_limit(plan, qualify))
    })
}

fn qualify_limit(plan: &PlanRef<'_>, qualify: ExprId) -> Option<u64> {
  for conjunct in conjunct_li(plan, qualify) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      continue;
    };
    if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
      continue;
    }
    let slot = match plan.expr.node(*left)? {
      ExprNode::Param(slot) => *slot,
      ExprNode::Column(slot) => *slot,
      _ => continue,
    };
    if !matches!(plan.slot_li.get(slot as usize), Some(Slot::Window(_))) {
      continue;
    }
    let Some(value) = literal_u64(plan, *right) else {
      continue;
    };
    return Some(if *op == BinaryOp::Lt {
      value.saturating_sub(1)
    } else {
      value
    });
  }
  None
}

fn partition_limit(plan: &PlanRef<'_>, window: &WindowNode, filter_li: &[ExprId]) -> Option<u64> {
  for filter in filter_li {
    for conjunct in conjunct_li(plan, *filter) {
      let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
        continue;
      };
      if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
        continue;
      }
      let Some(ExprNode::Column(slot)) = plan.expr.node(*left) else {
        continue;
      };
      if *slot < window.input_col_len {
        continue;
      }
      let Some(value) = literal_u64(plan, *right) else {
        continue;
      };
      return Some(if *op == BinaryOp::Lt {
        value.saturating_sub(1)
      } else {
        value
      });
    }
  }
  None
}

/// Handle columns of one index scan, taken from the tail of its column range.
fn handle_col_id_li(
  plan: &PlanRef<'_>,
  scan: &IndexScanNode,
  primary_col_id_len: u32,
) -> Vec<ColId> {
  let start = scan.col_li.start as usize;
  let end = scan.col_li.end as usize;
  let Some(col_li) = plan.col_ref_li.get(start..end) else {
    return Vec::new();
  };
  let keep = (primary_col_id_len as usize).min(col_li.len());
  col_li[col_li.len() - keep..].to_vec()
}

fn table_sort_ok(plan: &PlanRef<'_>, scan: &ScanNode, state: &WalkState) -> (bool, bool) {
  if state.sort_key_li.len() != 1 {
    return (false, false);
  }
  let key = state.sort_key_li[0];
  if key.null_order != NullOrder::Default {
    return (false, false);
  }
  let Some(ExprNode::Column(slot)) = plan.expr.node(key.expr) else {
    return (false, false);
  };
  if *slot != scan.key_slot {
    return (false, false);
  }
  match key.dir {
    SortDir::Asc => (false, true),
    SortDir::Desc => (true, true),
    SortDir::Default => (false, false),
  }
}

/// Whether every guard bit is proven by declared types and precisions.
fn guard_satisfied(
  guard: anydb_expr::PushdownGuard,
  plan: &PlanRef<'_>,
  hint: &SchemaHint<'_>,
  root: ExprId,
) -> bool {
  let allowed = PushdownGuard::NON_NAN_FLOAT
    .union(PushdownGuard::SAFE_NUMERIC)
    .union(PushdownGuard::SAFE_INTEGER_ARITH)
    .union(PushdownGuard::SAFE_INTEGER_DIV);
  if !allowed.contains(guard) {
    return false;
  }
  if guard.contains(PushdownGuard::NON_NAN_FLOAT) && expr_has_float(plan, hint) {
    return false;
  }
  if guard.contains(PushdownGuard::SAFE_NUMERIC) && expr_has_unsafe_numeric(plan, hint) {
    return false;
  }
  if (guard.contains(PushdownGuard::SAFE_INTEGER_ARITH)
    || guard.contains(PushdownGuard::SAFE_INTEGER_DIV))
    && expr_has_arith(plan, root)
  {
    return false;
  }
  true
}

fn expr_has_arith(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut hit = false;
  visit_expr(plan, root, &mut |_id, node| {
    if matches!(
      node,
      ExprNode::Unary {
        op: UnaryOp::Neg | UnaryOp::BitNot,
        ..
      } | ExprNode::Binary {
        op: BinaryOp::Add
          | BinaryOp::Sub
          | BinaryOp::Mul
          | BinaryOp::Div
          | BinaryOp::Mod
          | BinaryOp::Shl
          | BinaryOp::Shr,
        ..
      }
    ) {
      hit = true;
    }
  });
  hit
}

fn expr_has_float(plan: &PlanRef<'_>, hint: &SchemaHint<'_>) -> bool {
  let mut has_float = false;
  for_each_expr(plan, |id, node| {
    let kind = match node {
      ExprNode::Column(slot) => hint.column(*slot).map(|item| item.kind),
      ExprNode::Param(slot) => hint.param(*slot).map(|item| item.kind),
      _ => Some(plan.expr_ty(id).sql_type),
    };
    if matches!(kind, Some(SqlType::Float4 | SqlType::Float8)) {
      has_float = true;
    }
  });
  has_float
}

fn expr_has_unsafe_numeric(plan: &PlanRef<'_>, hint: &SchemaHint<'_>) -> bool {
  let mut unsafe_numeric = false;
  for_each_expr(plan, |id, node| {
    let kind = match node {
      ExprNode::Column(slot) => {
        let item = hint.column(*slot);
        if let Some(item) = item
          && item.kind == SqlType::Numeric
          && !matches!(item.numeric_prec, Some(prec) if prec <= 38)
        {
          unsafe_numeric = true;
        }
        item.map(|item| item.kind)
      }
      ExprNode::Param(slot) => hint.param(*slot).map(|item| item.kind),
      _ => {
        let kind = plan.expr_ty(id).sql_type;
        if kind == SqlType::Numeric {
          unsafe_numeric = true;
        }
        Some(kind)
      }
    };
    let _ = kind;
  });
  unsafe_numeric
}

fn for_each_expr(plan: &PlanRef<'_>, mut visit: impl FnMut(ExprId, &ExprNode)) {
  for (index, node) in plan.expr.node_li().iter().enumerate() {
    let Ok(index) = u32::try_from(index) else {
      break;
    };
    visit(ExprId(index), node);
  }
}

/// Builds a runtime Bloom hint from a large static `IN (...)` list.
fn static_in_hint(
  plan: &PlanRef<'_>,
  filter: ExprId,
  ctx: &SplitterCtx,
) -> Option<RuntimeFilterHint> {
  if matches!(plan.expr.node(filter), Some(ExprNode::Not(_))) {
    return None;
  }
  let mut slot = None;
  let mut has_null = false;
  let mut key_li = Vec::new();
  if !collect_in_values(plan, filter, &mut slot, &mut has_null, &mut key_li) {
    return None;
  }
  if has_null || key_li.len() < 128 {
    return None;
  }
  let hint = slot.and_then(|slot| ctx.col_hint_li.get(slot as usize).copied());
  if hint.is_some_and(|item| item.collation == CollationHint::Locale) {
    return None;
  }
  let filter = FastLocalBloom::from_keys(&key_li).ok()?;
  Some(RuntimeFilterHint {
    kind: RuntimeFilterKind::StaticIn,
    sql_type: hint.map_or(SqlType::Int8, |item| item.kind),
    has_null,
    collation_is_binary: true,
    build_row_cnt: key_li.len() as u64,
    filter: Some(filter),
  })
}

fn collect_in_values(
  plan: &PlanRef<'_>,
  id: ExprId,
  slot: &mut Option<u32>,
  has_null: &mut bool,
  key_li: &mut Vec<Vec<u8>>,
) -> bool {
  match plan.expr.node(id) {
    Some(ExprNode::Or(left, right)) => {
      collect_in_values(plan, *left, slot, has_null, key_li)
        && collect_in_values(plan, *right, slot, has_null, key_li)
    }
    Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) => {
      let (column, value) = match (plan.expr.node(*left), plan.expr.node(*right)) {
        (Some(ExprNode::Column(column)), _) => (*column, *right),
        (_, Some(ExprNode::Column(column))) => (*column, *left),
        _ => return false,
      };
      match slot {
        Some(existing) if *existing != column => return false,
        Some(_) => {}
        None => *slot = Some(column),
      }
      if matches!(plan.expr.node(value), Some(ExprNode::Null)) {
        *has_null = true;
        return true;
      }
      match literal_key_bytes(plan, value) {
        Some(bytes) => key_li.push(bytes),
        None => return false,
      }
      true
    }
    _ => false,
  }
}

fn literal_u64(plan: &PlanRef<'_>, id: ExprId) -> Option<u64> {
  match plan.expr.node(id)? {
    ExprNode::Int1(value) => u64::try_from(*value).ok(),
    ExprNode::Uint1(value) => Some(u64::from(*value)),
    ExprNode::Int2(value) => u64::try_from(*value).ok(),
    ExprNode::Uint2(value) => Some(u64::from(*value)),
    ExprNode::Int4(value) => u64::try_from(*value).ok(),
    ExprNode::Uint4(value) => Some(u64::from(*value)),
    ExprNode::Int8(value) => u64::try_from(*value).ok(),
    ExprNode::Uint8(value) => Some(*value),
    ExprNode::Int128(value) => u64::try_from(*value).ok(),
    ExprNode::Uint128(value) => u64::try_from(*value).ok(),
    ExprNode::Cast { arg, .. } => literal_u64(plan, *arg),
    _ => None,
  }
}
