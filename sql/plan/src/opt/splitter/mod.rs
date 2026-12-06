//! Greedy legality splitter between TiKV coprocessor and the local executor.

use core::{marker::PhantomData, ops::Range};

use anydb_base::{ColId, KeyRange, ScopeId, SqlType, StorageTier};
use anydb_expr::{
  BinaryOp, CollationHint, ColumnHint, EvalPolicy, ExprId, ExprNode, PushdownGuard, SchemaHint,
  TiKvPushdownPolicy, UnaryOp, is_tikv_pushable,
};
use anydb_index::supports_tikv_index_pushdown_type_li;
use anydb_sql_dialect::{DivByZeroMode, OverflowMode, PushdownFeature, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use xor_filter::FastLocalBloom;

use crate::{
  Error, Result,
  context::resolve_null_order,
  ir::{
    AggFunc, AggItem, AggregateNode, BoundValue, IndexScanNode, PlanId, PlanNode, PlanRef,
    ScanNode, ScanRoute, Slot, SortKey, StmtKind, WindowItem,
  },
  opt::{
    analyze::{REQ_TYPE_DAG, output_offset_li},
    keyrange::{intersect_list, literal_key_bytes, prune_scan, register_scope_col, scope_range},
    read::ReadStrategy,
  },
};

mod plan;
mod state;
mod walk;

pub use plan::*;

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
      let pred_li = local_pred_li(&state);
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
        scan_plan_id: state.scan_id,
        scan_table_id: state
          .scan
          .as_ref()
          .map(|scan| scan.table_id)
          .or_else(|| state.index.as_ref().map(|scan| scan.table_id)),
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
      let pred_li = local_pred_li(&state);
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
        scan_plan_id: state.scan_id,
        scan_table_id: state
          .scan
          .as_ref()
          .map(|scan| scan.table_id)
          .or_else(|| state.index.as_ref().map(|scan| scan.table_id)),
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
          index.index_only
            && key_type_li.len() == meta.key_col_li.len()
            && supports_tikv_index_pushdown_type_li(meta, &key_type_li)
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
          expr_li: state.project_item_li.clone(),
        });
      }
      if let Some(agg) = &state.agg
        && local_cnt == 0
        && !state.distinct
        && state.window.is_none()
        && !state.filter_above
      {
        let analysis = analyze_aggregate(&self.plan, agg, &self.ctx.col_hint_li);
        if analysis.pushable && analysis.partial.is_some() {
          exec_li.push(TiKvExec::PartialAgg {
            group_by_li: group_expr_li(&self.plan, agg),
            agg_li: (agg.agg_li.start..agg.agg_li.end).collect(),
            streamed: agg.grouping_set_li.is_empty(),
          });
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
          order_by_li: state.sort_key_li.clone(),
          partition_by_li: Vec::new(),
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
      scan_plan_id: state.scan_id,
      scan_table_id: state
        .scan
        .as_ref()
        .map(|scan| scan.table_id)
        .or_else(|| state.index.as_ref().map(|scan| scan.table_id)),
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
    let mut local_pred_li = state.above_pred_li.clone();
    if state.filter_li.is_empty() {
      if !local_pred_li.is_empty() {
        local_li.push(LocalExec::LocalFilter {
          pred_li: local_pred_li,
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
          local_pred_li.push(conjunct);
          continue;
        }
        if !dialect_pushdown_safe::<D>(&self.plan, conjunct, &hint) {
          local_cnt = local_cnt.saturating_add(1);
          local_pred_li.push(conjunct);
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
            local_pred_li.push(conjunct);
          }
        }
      }
    }
    if !push_li.is_empty() {
      exec_li.push(TiKvExec::Selection { pred_li: push_li });
    }
    if !local_pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter {
        pred_li: local_pred_li,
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

mod helper;
mod topn;

pub(crate) use helper::*;
pub use helper::{analyze_aggregate, conjunct_li};
pub(crate) use state::WalkState;
pub use topn::{detect_partition_top_n, detect_vector_top_n};
pub(crate) use topn::{partition_limit, resolve_sort_expr, window_limit};
