//! Greedy legality splitter between TiKV coprocessor and the local executor.

use core::{marker::PhantomData, ops::Range};

use anydb_base::{ColId, KeyRange, ScopeId, SqlType, StorageTier};
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, EvalPolicy, ExprId, ExprNode, ParamValue, PushdownGuard,
  SchemaHint, TiKvPushdownPolicy, UnaryOp, is_tikv_pushable,
};
use anydb_index::supports_tikv_index_pushdown_type_li;
use anydb_sql_dialect::{DivByZeroMode, OverflowMode, PushdownFeature, SessionMode, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_tuple::is_tikv_table_scan_wire;
use xor_filter::FastLocalBloom;

use crate::{
  Error, Result,
  context::resolve_null_order,
  ir::{
    AggFunc, AggItem, AggregateNode, BoundValue, IndexScanNode, PlanId, PlanNode, PlanRef,
    ScanNode, ScanRoute, Slot, SortKey, StmtKind, SubqueryKind, WindowItem, WindowNode,
  },
  opt::{
    analyze::{REQ_TYPE_DAG, output_offset_li},
    keyrange::{
      intersect_list, literal_key_bytes, prune_scan_with_params, register_scope_col, scope_range,
    },
    param_schema_hint_with_value,
    read::ReadStrategy,
  },
};

mod leaf;
mod plan;
mod state;
mod walk;

pub use plan::*;

/// Column hints, parameter hints and bound parameter values of one leaf.
type SchemaHintLi<'a> = (
  Vec<ColumnHint>,
  Vec<ColumnHint>,
  Vec<Option<ParamValue<'a>>>,
);

/// Walks a logical plan and splits it into a TiKV DAG and local operators.
pub struct TiKvPushdownSplitter<'a, D: SqlDialect> {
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
    let scalar_agg = scalar_agg_target(&self.plan, root);
    let state = self.walk(root, &mut active, scalar_agg)?;
    let scope_id = state.scope_id;
    let tier_policy = state.tier_policy.unwrap_or(self.ctx.tier_policy);
    let scan_table_id = scan_table_id(&state);
    let primary_col_id_li = self.scan_handle_col_id_li(&state);
    // A cold table has no TiKV range at all: the executor reads archived
    // segments, so pushing a DAG or a key range would query the wrong source.
    // Every operator above the scan still runs locally over those segments.
    if matches!(tier_policy.tier, StorageTier::Cold) {
      let mut local_li = Vec::new();
      self.push_local_pipeline(&state, &mut local_li, true);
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
        scan_plan_id: state.scan_id,
        scan_table_id,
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
      self.push_local_pipeline(&state, &mut local_li, true);
      return Ok(PushdownPlan {
        exec_li,
        local_li,
        read: self.read_strategy(),
        range_li,
        paging_size,
        scope_id,
        has_join: state.has_join,
        runtime_filter: None,
        output_offset_li: output_offset_li(out_col_cnt(&state)),
        out_field_li: state.out_ty_li.clone(),
        primary_col_id_li: Vec::new(),
        req_type: REQ_TYPE_DAG,
        scan_route,
        scan_plan_id: state.scan_id,
        scan_table_id,
      });
    }

    let order_preserved = state.agg.is_none()
      && state.window.is_none()
      && !state.distinct
      && !state.filter_above
      && !state.has_join;
    let mut pushed_sort = false;
    if let Some(index) = state.scan.index() {
      if self.index_pushdown_safe(index) {
        let handle_cnt = self.index_handle_col_cnt(index);
        let (desc, sort_ok) = self.index_sort_ok(index, &state);
        pushed_sort = sort_ok
          && order_preserved
          && state.sort_slots_resolved
          && self.sort_pushdown_safe(&state);
        let primary_col_id_len = handle_cnt + if index.scope_id.is_some() { 1 } else { 0 };
        exec_li.push(if index.index_only {
          TiKvExec::IndexScan {
            desc,
            index_id: index.index_id,
            primary_col_id_len,
            primary_col_id_li: primary_col_id_li.clone(),
            scope_id: index.scope_id,
          }
        } else {
          TiKvExec::IndexLookUp {
            index_id: index.index_id,
            primary_col_id_len,
            primary_col_id_li: primary_col_id_li.clone(),
            scope_id: index.scope_id,
          }
        });
      } else {
        // A non-covering index that TiKV cannot read still needs every upper
        // operator on the coordinator; dropping them would lose rows.
        local_li.push(LocalExec::KvScan);
      }
    } else if let Some(scan) = state.scan.base() {
      let col_ok = self.ctx.table_scan_pushdown_ok
        && self
          .ctx
          .col_hint_li
          .iter()
          .all(|hint| is_tikv_table_scan_wire(hint.kind, hint.numeric_prec, hint.numeric_scale));
      if col_ok {
        let (desc, sort_ok) = table_sort_ok::<D>(&self.plan, scan, &state);
        pushed_sort = sort_ok
          && order_preserved
          && state.sort_slots_resolved
          && self.sort_pushdown_safe(&state);
        exec_li.push(TiKvExec::TableScan {
          desc,
          primary_col_id_li: primary_col_id_li.clone(),
          scope_id: scan.scope_id,
        });
      } else {
        local_li.push(LocalExec::KvScan);
      }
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
      let simple_input = state.agg.is_none() && state.window.is_none() && !state.distinct;
      let projection_ok = state.project_cnt > 0
        && simple_input
        && !state.filter_above
        && state.sort_cnt == 0
        && state.above_filter_cnt == 0
        && local_cnt == 0
        && !state.has_join
        && state.project_direct
        && self.projection_safe(&state);
      if projection_ok {
        exec_li.push(TiKvExec::Projection {
          expr_li: state.project_item_li.clone(),
        });
      }
      if let Some(agg) = &state.agg
        && local_cnt == 0
        && state.agg_direct
        && !state.distinct
        && state.window.is_none()
        && !state.filter_above
      {
        let analysis = analyze_aggregate(&self.plan, agg, &self.ctx.col_hint_li);
        if analysis.pushable
          && analysis.partial.is_some()
          && self.aggregate_pushdown_safe(&state, agg)
          && state
            .corr_group_li
            .as_ref()
            .is_none_or(|group_li| self.aggregate_group_li_safe(&state, group_li))
        {
          let group_by_li = state
            .corr_group_li
            .clone()
            .unwrap_or_else(|| group_expr_li(&self.plan, agg));
          // Streaming requires the input to arrive ordered by the group keys.
          // No pushed operator guarantees that order, so only the single
          // global group may stream.
          let streamed = group_by_li.is_empty();
          exec_li.push(TiKvExec::PartialAgg {
            group_by_li,
            agg_li: (agg.agg_li.start..agg.agg_li.end).collect(),
            streamed,
          });
        }
        local_li.push(LocalExec::FinalAgg);
      } else if state.agg.is_some() {
        local_li.push(LocalExec::FinalAgg);
      }
      if let Some(window) = &state.window {
        let above_k = (state.project_depth == 0)
          .then(|| {
            state
              .above_pred_li
              .iter()
              .find_map(|filter| partition_limit(&self.plan, window, &[*filter]))
          })
          .flatten();
        let k = state.window_k.or(above_k);
        // Above-window filters only trim the window output, so they do not
        // invalidate a partition top-N. Filters below the window do, because
        // truncating before them can consume the retained slots.
        let topn_ok = local_cnt == state.above_filter_cnt
          && !state.distinct
          && offset_ok
          && state.sort_cnt == 0
          && state.agg.is_none();
        if let Some(topn) = detect_partition_top_n(&self.plan, window, k)
          && topn_ok
          && self.partition_top_n_safe(&state, window, &topn)
        {
          paging_size = 0;
          exec_li.push(TiKvExec::TopN {
            k: topn.k,
            order_by_li: topn.order_li.clone(),
            partition_by_li: topn.partition_by.clone(),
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
        exec_li.push(TiKvExec::Limit {
          limit,
          partition_by_li: Vec::new(),
        });
      }
      let mut pushed_topn = false;
      let topn_input_ok = local_cnt == 0
        && !state.filter_above
        && state.sort_slots_resolved
        && offset_ok
        && state.sort_cnt > 0
        // A filter above the sort must run before the truncation; pushing the
        // top-N would keep rows that filter rejects and drop rows that pass.
        && !state.filter_above_sort
        && state.agg.is_none()
        && state.window.is_none()
        && !state.distinct;
      if let Some(limit) = row_limit
        && topn_input_ok
        && !self.ctx.hnsw_index
        && self.sort_pushdown_safe(&state)
      {
        if state.sort_cnt == 1
          && let Some(vector) = detect_vector_top_n(&self.plan, &state.sort_key_li, Some(limit))
        {
          paging_size = 0;
          exec_li.push(TiKvExec::TopN {
            k: vector.k,
            order_by_li: state.sort_key_li.clone(),
            partition_by_li: Vec::new(),
            paging_size: 0,
            vector_metric: Some(vector.metric),
          });
        } else {
          paging_size = 0;
          exec_li.push(TiKvExec::TopN {
            k: limit,
            order_by_li: state.sort_key_li.clone(),
            partition_by_li: Vec::new(),
            paging_size: 0,
            vector_metric: None,
          });
          pushed_topn = true;
        }
      }
      if state.sort_cnt > 0 && !pushed_sort && !pushed_topn {
        local_li.push(LocalExec::Sort);
      }
      if state.distinct {
        local_li.push(LocalExec::Distinct);
      }
      if needs_local_limit(&state) {
        local_li.push(LocalExec::Limit);
      }
    } else if state.scan.is_some() {
      self.push_local_pipeline(&state, &mut local_li, false);
    }

    Ok(PushdownPlan {
      exec_li,
      local_li,
      read: self.read_strategy(),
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
      scan_plan_id: state.scan_id,
      scan_table_id,
    })
  }

  /// Appends every coordinator operator of a pipeline that keeps its scan
  /// local, in execution order.
  fn push_local_pipeline(
    &self,
    state: &WalkState,
    local_li: &mut Vec<LocalExec>,
    include_scan: bool,
  ) {
    if state.has_join {
      local_li.push(LocalExec::Join);
    }
    if include_scan && state.unsupported {
      local_li.push(LocalExec::Exchange);
    }
    if include_scan && state.scan.is_some() {
      local_li.push(LocalExec::KvScan);
    }
    let pred_li = self.ordered_local_pred_li(state);
    if !pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter { pred_li });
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
    if needs_local_limit(state) {
      local_li.push(LocalExec::Limit);
    }
  }

  /// Predicates a local-only pipeline must re-evaluate, ordered so the
  /// row-security barrier stays ahead of user filters.
  fn ordered_local_pred_li(&self, state: &WalkState) -> Vec<ExprId> {
    let mut out = Vec::with_capacity(
      state
        .filter_li
        .len()
        .saturating_add(state.above_pred_li.len()),
    );
    for &filter in &state.rls_filter_li {
      if !out.contains(&filter) {
        out.push(filter);
      }
    }
    for &filter in state.filter_li.iter().chain(state.above_pred_li.iter()) {
      if !out.contains(&filter) {
        out.push(filter);
      }
    }
    out
  }

  /// Handle columns forwarded with an index or table scan.
  fn scan_handle_col_id_li(&self, state: &WalkState) -> Vec<ColId> {
    let mut out = match &state.scan {
      ScanPick::Index(index) => {
        handle_col_id_li(&self.plan, index, self.index_handle_col_cnt(index))
      }
      ScanPick::Base(scan) => primary_col_id_li(&self.plan, scan),
      ScanPick::None => Vec::new(),
    };
    if let Some(index) = state.scan.index() {
      register_scope_col(&mut out, index.scope_id);
    } else if let Some(scan) = state.scan.base() {
      register_scope_col(&mut out, scan.scope_id);
    }
    out
  }

  /// Whether TiKV can execute the chosen index scan.
  fn index_pushdown_safe(&self, index: &IndexScanNode) -> bool {
    self
      .ctx
      .index_meta
      .as_ref()
      .map_or(index.index_only, |meta| {
        // Key columns lead `col_li`; an absent hint list cannot prove the
        // wire format, so the scan stays local instead of guessing.
        let start = index.col_li.start as usize;
        let key_type_li: Vec<SqlType> = self
          .ctx
          .col_hint_li
          .get(start..start.saturating_add(meta.key_col_li.len()))
          .map_or_else(Vec::new, |hint_li| {
            hint_li.iter().map(|hint| hint.kind).collect()
          });
        key_type_li.len() == meta.key_col_li.len()
          && supports_tikv_index_pushdown_type_li(meta, &key_type_li)
      })
  }

  /// Number of primary-key handle columns carried by one index scan.
  ///
  /// The scan's column list ends with the primary-key handle, so the handle
  /// width is whatever follows the declared index key columns. Without index
  /// metadata the frozen interface cannot prove a composite handle, and the
  /// conservative single-column default keeps the existing wire contract.
  fn index_handle_col_cnt(&self, index: &IndexScanNode) -> u32 {
    let col_cnt = index.col_li.end.saturating_sub(index.col_li.start);
    self.ctx.index_meta.as_ref().map_or(1, |meta| {
      let key_cnt = u32::try_from(meta.key_col_li.len()).unwrap_or(u32::MAX);
      col_cnt.saturating_sub(key_cnt).max(1)
    })
  }

  /// Whether every sort key is exactly ordered the way TiKV's top-N sorts.
  ///
  /// A `NOT NULL` key never produces a null, so its requested null placement is
  /// irrelevant and any direction is exact. The hint is consulted only when no
  /// projection renumbered the row slots, so a projected output can never be
  /// mistaken for the scan column it replaced.
  fn sort_pushdown_safe(&self, state: &WalkState) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    self.sort_key_li_safe(
      state,
      &state.sort_key_li,
      &hint,
      state.project_depth == 0 || state.sort_slots_resolved,
    )
  }

  /// Whether a window partition top-N may be pushed into TiKV.
  ///
  /// The window input must be the scan row itself, every partition column must
  /// be a pushable scan column, and the partition order keys must pass the
  /// same null-placement, pushability and leakproof checks as a plain top-N.
  fn partition_top_n_safe(
    &self,
    state: &WalkState,
    window: &WindowNode,
    topn: &PartitionTopN,
  ) -> bool {
    if state.window_input_project_depth != 0 || window.input_col_len != state.scan.row_width() {
      return false;
    }
    let Some(window_ref) = self.plan.window_ref_li.get(window.window_li.start as usize) else {
      return false;
    };
    let Some(item) = self.plan.window_item_li.get(*window_ref as usize) else {
      return false;
    };
    if item
      .partition_li
      .end
      .saturating_sub(item.partition_li.start)
      != u32::try_from(topn.partition_by.len()).unwrap_or(u32::MAX)
    {
      return false;
    }
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    let partition_ok = (item.partition_li.start..item.partition_li.end).all(|index| {
      let Some(&expr) = self.plan.expr_ref_li.get(index as usize) else {
        return false;
      };
      matches!(
        self.plan.expr.node(expr),
        Some(ExprNode::Column(slot)) if *slot < window.input_col_len
      ) && !expr_has_float(&self.plan, expr, &hint)
        && !expr_has_locale(&self.plan, expr, &hint)
        && self.pushable_expr(expr, &hint, state.rls)
    });
    partition_ok && self.sort_key_li_safe(state, &topn.order_li, &hint, true)
  }

  /// Whether every key in `key_li` is exactly ordered the way TiKV's top-N
  /// sorts and may cross into TiKV.
  fn sort_key_li_safe(
    &self,
    state: &WalkState,
    key_li: &[SortKey],
    hint: &SchemaHint<'_>,
    slots_are_scan: bool,
  ) -> bool {
    key_li.iter().all(|key| {
      let null_ok = resolve_null_order::<D>(key.dir, key.null_order) == natural_scan_null(key.dir)
        || (slots_are_scan
          && matches!(
            self.plan.expr.node(key.expr),
            Some(ExprNode::Column(slot))
              if hint.column(*slot).is_some_and(|col| col.not_null)
          ));
      let vector_metric = matches!(
        self.plan.expr.node(key.expr),
        Some(ExprNode::FuncCall { id, .. }) if is_vector_metric(*id)
      );
      null_ok
        && (vector_metric
          || (!expr_has_float(&self.plan, key.expr, hint)
            && !expr_has_locale(&self.plan, key.expr, hint)))
        && self.pushable_expr(key.expr, hint, state.rls)
    })
  }

  /// Whether every grouping expression and aggregate argument is safe to
  /// evaluate inside TiKV, keeping row-security predicates leakproof.
  fn aggregate_pushdown_safe(&self, state: &WalkState, agg: &AggregateNode) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    if let Some(group_li) = self
      .plan
      .expr_ref_li
      .get(agg.group_li.start as usize..agg.group_li.end as usize)
      && !group_li
        .iter()
        .all(|expr| self.pushable_expr(*expr, &hint, state.rls))
    {
      return false;
    }
    let Some(agg_ref_li) = self
      .plan
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
    else {
      return false;
    };
    for &agg_ref in agg_ref_li {
      let Some(item) = self.plan.agg_item_li.get(agg_ref as usize) else {
        return false;
      };
      if item
        .arg
        .is_some_and(|arg| !self.pushable_expr(arg, &hint, state.rls))
        || item
          .delim
          .is_some_and(|delim| !self.pushable_expr(delim, &hint, state.rls))
        || item
          .filter
          .is_some_and(|filter| !self.pushable_expr(filter, &hint, state.rls))
      {
        return false;
      }
      if !item.order_li.is_empty()
        && !self
          .plan
          .sort_key_li
          .get(item.order_li.start as usize..item.order_li.end as usize)
          .is_some_and(|key_li| {
            key_li
              .iter()
              .all(|key| self.pushable_expr(key.expr, &hint, state.rls))
          })
      {
        return false;
      }
    }
    true
  }

  /// Whether every synthesized grouping key of a correlated scalar
  /// aggregate may cross into TiKV under the same rules as a logical
  /// aggregate group key.
  fn aggregate_group_li_safe(&self, state: &WalkState, group_li: &[ExprId]) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    group_li.iter().all(|&expr| {
      group_key_blacklist(&self.plan, expr, &col_hint_li).is_none()
        && self.pushable_expr(expr, &hint, state.rls)
    })
  }

  /// Whether one expression may cross into TiKV under the dialect policy.
  fn pushable_expr(&self, expr: ExprId, hint: &SchemaHint<'_>, require_leakproof: bool) -> bool {
    if require_leakproof && !is_leakproof(&self.plan, expr) {
      return false;
    }
    if !dialect_pushdown_safe::<D>(&self.plan, expr, hint, self.ctx.sql_mode) {
      return false;
    }
    match is_tikv_pushable(&self.plan.expr, expr, hint, dialect_eval_policy::<D>()) {
      TiKvPushdownPolicy::ExactPushable => true,
      TiKvPushdownPolicy::GuardPushable(guard) => guard_satisfied(guard, &self.plan, hint, expr),
      TiKvPushdownPolicy::LocalOnly => false,
    }
  }

  /// Whether every projection expression is safe to evaluate inside TiKV.
  fn projection_safe(&self, state: &WalkState) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    state.project_item_li.iter().all(|expr| {
      if state.rls && !is_leakproof(&self.plan, *expr) {
        return false;
      }
      if !dialect_pushdown_safe::<D>(&self.plan, *expr, &hint, self.ctx.sql_mode) {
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
    let (_, param_value_li) = param_schema_hint_with_value(
      self.plan.slot_li,
      self.plan.param_li,
      &self.ctx.param_value_li,
    );
    let mut acc: Option<Vec<KeyRange>> = None;
    for &filter in &state.filter_li {
      // Pruning the key range also happens before the security barrier: a
      // non-leakproof user predicate must not narrow rows the policy hides.
      if state.rls && !state.rls_filter_li.contains(&filter) && !is_leakproof(&self.plan, filter) {
        continue;
      }
      let next = prune_scan_with_params(
        &self.plan,
        Some(filter),
        key_slot,
        scope_id,
        &param_value_li,
      )?
      .range_li;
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
    let mut local_pred_li = Vec::new();
    if !state.filter_li.is_empty() {
      let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
      let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
      let mut push_li = Vec::new();
      // Evaluate RLS predicates ahead of user filters to preserve
      // security-barrier order.
      let ordered_filter_li = state.rls_filter_li.iter().copied().chain(
        state
          .filter_li
          .iter()
          .copied()
          .filter(|filter| !state.rls_filter_li.contains(filter)),
      );
      for filter in ordered_filter_li {
        // A row-security predicate itself may cross the barrier; a user
        // predicate must also be leakproof to run before the policy hides
        // rows.
        let require_leakproof = state.rls && !state.rls_filter_li.contains(&filter);
        for conjunct in conjunct_li(&self.plan, filter) {
          if self.pushable_expr(conjunct, &hint, require_leakproof) {
            push_li.push(conjunct);
          } else {
            local_cnt = local_cnt.saturating_add(1);
            local_pred_li.push(conjunct);
          }
        }
      }
      if !push_li.is_empty() {
        exec_li.push(TiKvExec::Selection { pred_li: push_li });
      }
    }
    local_pred_li.extend_from_slice(&state.above_pred_li);
    if !local_pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter {
        pred_li: local_pred_li,
      });
    }
    local_cnt
  }

  fn schema_hint(&self) -> SchemaHintLi<'_> {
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
    // `ExprNode::Param` indexes the runtime slot pool, not the parameter
    // table, so every hint must be built over `slot_li` and only then map
    // through `Slot::Param`. Bound literals carry the value the compiler
    // inlines; runtime parameters stay value-less and local.
    let (param_hint_li, param_value_li) = param_schema_hint_with_value(
      self.plan.slot_li,
      self.plan.param_li,
      &self.ctx.param_value_li,
    );
    (col_hint_li, param_hint_li, param_value_li)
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
    let null_order = resolve_null_order::<D>(key.dir, key.null_order);
    let natural = natural_scan_null(key.dir);
    if null_order != natural {
      return (false, false);
    }
    let Some(ExprNode::Column(slot)) = self.plan.expr.node(key.expr) else {
      return (false, false);
    };
    if Some(*slot) != index.key_slot {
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
}

/// Logical table id of the pushed scan, if any.
fn scan_table_id(state: &WalkState) -> Option<anydb_base::TableId> {
  state.scan.table_id()
}

mod agg;
mod corr;
mod guard;
mod helper;
mod topn;

pub use agg::analyze_aggregate;
pub(crate) use agg::group_key_blacklist;
pub(crate) use corr::{corr_agg_pushdown, scalar_agg_target};
pub(crate) use guard::*;
pub use helper::conjunct_li;
pub(crate) use helper::*;
pub(crate) use state::{ScanPick, WalkState};
pub use topn::{detect_partition_top_n, detect_vector_top_n};
pub(crate) use topn::{is_vector_metric, partition_limit, window_limit};
