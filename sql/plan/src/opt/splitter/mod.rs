//! Cost-aware legality splitter between TiKV coprocessor and the local executor
//! using a single-pass post-order `CopTask`/`RootTask` `attach2Task` model.

use core::{marker::PhantomData, ops::Range};

use anydb_base::{ColId, KeyRange, OwnedDatum, ScopeId, SqlType, StorageTier};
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
    AggFunc, AggregateNode, BoundValue, IndexScanNode, PlanId, PlanNode, PlanRef, ScanNode,
    ScanRoute, Slot, SortKey, StmtKind, SubqueryKind, WindowItem, WindowNode,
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

pub(crate) use leaf::collect_reachable_subquery_li;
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
    let task = self.walk_task(root, &mut active, scalar_agg)?;
    self.finish_task(task)
  }

  /// Finalizes a finished [`Task`] into a [`PushdownPlan`].
  pub(crate) fn finish_task(&self, task: Task) -> Result<PushdownPlan> {
    match task {
      Task::Cop(cop) => self.finish_root(RootTask {
        scan_id: Some(cop.scan_id),
        scan_col_cnt: cop.scan_col_cnt,
        scope_id: cop.scope_id,
        tier_policy: cop.tier_policy,
        out_ty_li: cop.out_ty_li.clone(),
        cop: Some(*cop),
        ..RootTask::default()
      }),
      Task::Root(root) => self.finish_root(*root),
    }
  }

  /// Finalizes a [`RootTask`] (and its optional attached [`CopTask`]).
  fn finish_root(&self, mut root: RootTask) -> Result<PushdownPlan> {
    let Some(cop) = root.cop.take() else {
      return self.finish_barrier_root(root);
    };
    let scope_id = cop.scope_id;
    let tier_policy = cop.tier_policy.unwrap_or(self.ctx.tier_policy);
    let scan_table_id = cop.scan.table_id();
    let scan_plan_id = Some(cop.scan_id);
    let out_field_li = if root.out_ty_li.is_empty() {
      cop.out_ty_li.clone()
    } else {
      root.out_ty_li.clone()
    };
    let offset_li = output_offset_li(out_col_cnt_of(&out_field_li, cop.scan_col_cnt));

    if matches!(tier_policy.tier, StorageTier::Cold) {
      let mut local_li = Vec::new();
      self.push_local_cop_and_root(&cop, &root, &mut local_li, true);
      return Ok(PushdownPlan {
        exec_li: Vec::new(),
        local_li,
        read: self.read_strategy(),
        range_li: Vec::new(),
        paging_size: 0,
        scope_id,
        has_join: root.has_join,
        runtime_filter: None,
        output_offset_li: offset_li,
        out_field_li,
        primary_col_id_li: Vec::new(),
        req_type: REQ_TYPE_DAG,
        scan_route: ScanRoute::ColdSegment,
        scan_plan_id,
        scan_table_id,
      });
    }

    let scan_route = match tier_policy.tier {
      StorageTier::Hybrid => ScanRoute::HybridUnion {
        cold_watermark_ts: tier_policy.cold_watermark_ts,
      },
      StorageTier::Hot | StorageTier::Cold => ScanRoute::HotTiKv,
    };
    let range_li = self.range_li_of(
      cop.key_slot,
      &cop.filter_li,
      &cop.rls_filter_li,
      cop.rls,
      scope_id,
    )?;
    let has_above_filter = !root.above_pred_li.is_empty();
    let runtime_filter = if root.is_barrier {
      None
    } else {
      self.static_in_hint_of(&cop, range_li.len())
    };
    let primary_col_id_li = self.scan_handle_col_id_li(&cop.scan);
    let mut exec_li = Vec::new();
    let mut local_li = Vec::new();
    let mut paging_size = self.ctx.paging_size;

    let order_preserved = root.agg.is_none()
      && root.window.is_none()
      && !root.distinct
      && !has_above_filter
      && !root.has_join;
    let sort_key_li: &[SortKey] = cop.sort.as_ref().map_or(&[], |sort| sort.key_li.as_slice());
    let sort_slots_ok = cop.sort.as_ref().is_none_or(|sort| sort.slots_resolved);
    let slots_are_scan = cop.project.is_none() || sort_slots_ok;
    let mut pushed_sort = false;
    let mut table_scan_desc = false;

    if let Some(index) = cop.scan.index() {
      if self.index_pushdown_safe(index) {
        let handle_cnt = self.index_handle_col_cnt(index);
        let (desc, sort_ok) = self.index_sort_ok(index, sort_key_li);
        pushed_sort = sort_ok
          && order_preserved
          && sort_slots_ok
          && self.sort_pushdown_safe(sort_key_li, slots_are_scan, cop.rls);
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
        local_li.push(LocalExec::KvScan);
      }
    } else if let Some(scan) = cop.scan.base() {
      let col_ok = self.ctx.table_scan_pushdown_ok
        && self.ctx.col_hint_li.iter().all(|hint| {
          is_tikv_table_scan_wire(
            hint.kind,
            hint.numeric_prec,
            hint.numeric_scale,
            hint.numeric_finite,
          )
        });
      if col_ok {
        let (desc, sort_ok) = table_sort_ok::<D>(&self.plan, scan, sort_key_li);
        table_scan_desc = desc;
        pushed_sort = sort_ok
          && order_preserved
          && sort_slots_ok
          && self.sort_pushdown_safe(sort_key_li, slots_are_scan, cop.rls);
        exec_li.push(TiKvExec::TableScan {
          desc,
          primary_col_id_li: primary_col_id_li.clone(),
          scope_id: scan.scope_id,
        });
      } else {
        local_li.push(LocalExec::KvScan);
      }
    }

    if exec_li.is_empty() {
      self.push_local_cop_and_root(&cop, &root, &mut local_li, false);
      return Ok(PushdownPlan {
        exec_li,
        local_li,
        read: self.read_strategy(),
        range_li,
        paging_size,
        scope_id,
        has_join: root.has_join,
        runtime_filter,
        output_offset_li: offset_li,
        out_field_li,
        primary_col_id_li,
        req_type: REQ_TYPE_DAG,
        scan_route,
        scan_plan_id,
        scan_table_id,
      });
    }

    let mut local_pred_li = Vec::new();
    let below_local_cnt = self.push_cop_selection(&cop, &mut exec_li, &mut local_pred_li);
    local_pred_li.extend_from_slice(&root.above_pred_li);
    if !local_pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter {
        pred_li: local_pred_li,
      });
    }

    let (cop_row_limit, cop_offset_ok, limit_from_cop) = if !cop.limit.is_empty() {
      (cop.limit.row_limit(), cop.limit.is_const(), true)
    } else {
      (root.limit.row_limit(), root.limit.is_const(), false)
    };
    let root_clear_for_limit = !has_above_filter
      && root.agg.is_none()
      && root.window.is_none()
      && !root.distinct
      && !root.local_sort
      && root.project_depth == 0;
    let simple_input = root.agg.is_none() && root.window.is_none() && !root.distinct;

    // 1. Direct projection over scan (when no agg/window/sort/above-filter blocks it).
    if let Some(proj) = &cop.project
      && !proj.item_li.is_empty()
      && proj.direct
      && simple_input
      && !has_above_filter
      && cop.sort.is_none()
      && !root.local_sort
      && below_local_cnt == 0
      && !root.has_join
      && self.projection_safe(&proj.item_li, cop.rls)
    {
      exec_li.push(TiKvExec::Projection {
        expr_li: proj.item_li.clone(),
      });
    }

    // 2. Partial aggregation (`HAVING` and downstream filters stay on `RootTask`).
    if let Some(pending_agg) = &root.agg {
      let agg_eligible = below_local_cnt == 0
        && (pending_agg.direct || pending_agg.input_project_li.is_some())
        && !root.distinct
        && root.window.is_none();
      if agg_eligible {
        self.try_push_partial_agg(&cop, pending_agg, table_scan_desc, &mut exec_li);
      }
      local_li.push(LocalExec::FinalAgg);
    }

    // 3. Window partition top-N.
    if let Some(pending_window) = &root.window {
      let above_k = (pending_window.input_project_depth == 0 && root.project_depth == 0)
        .then(|| {
          root
            .above_pred_li
            .iter()
            .find_map(|filter| partition_limit(&self.plan, &pending_window.node, &[*filter]))
        })
        .flatten();
      let k = pending_window.k.or(above_k);
      let topn_ok = below_local_cnt == 0
        && !root.distinct
        && cop.limit.is_empty()
        && root.limit.is_const()
        && cop.sort.is_none()
        && !root.local_sort
        && root.agg.is_none();
      if let Some(topn) = detect_partition_top_n(&self.plan, &pending_window.node, k)
        && topn_ok
        && self.partition_top_n_safe(&cop, pending_window, &topn)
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

    // 4. Plain Limit.
    let can_push_limit = below_local_cnt == 0
      && cop_offset_ok
      && cop.sort.is_none()
      && (limit_from_cop || root_clear_for_limit);
    if let Some(limit) = cop_row_limit
      && can_push_limit
    {
      exec_li.push(TiKvExec::Limit {
        limit,
        partition_by_li: Vec::new(),
      });
    }

    // 5. Global or vector TopN.
    let mut pushed_topn = false;
    if let Some(pending_sort) = &cop.sort
      && !pending_sort.key_li.is_empty()
      && !pending_sort.filter_above
      && pending_sort.slots_resolved
      && below_local_cnt == 0
      && cop_offset_ok
      && (limit_from_cop || root_clear_for_limit)
      && let Some(limit) = cop_row_limit
      && !self.ctx.hnsw_index
      && self.sort_pushdown_safe(&pending_sort.key_li, slots_are_scan, cop.rls)
    {
      if pending_sort.key_li.len() == 1
        && let Some(vector) = detect_vector_top_n(&self.plan, &pending_sort.key_li, Some(limit))
      {
        paging_size = 0;
        exec_li.push(TiKvExec::TopN {
          k: vector.k,
          order_by_li: pending_sort.key_li.clone(),
          partition_by_li: Vec::new(),
          paging_size: 0,
          vector_metric: Some(vector.metric),
        });
      } else {
        paging_size = 0;
        exec_li.push(TiKvExec::TopN {
          k: limit,
          order_by_li: pending_sort.key_li.clone(),
          partition_by_li: Vec::new(),
          paging_size: 0,
          vector_metric: None,
        });
        pushed_topn = true;
      }
    }

    let has_cop_sort = cop
      .sort
      .as_ref()
      .is_some_and(|sort| !sort.key_li.is_empty());
    if (has_cop_sort && !pushed_sort && !pushed_topn) || root.local_sort {
      local_li.push(LocalExec::Sort);
    }
    if root.distinct {
      local_li.push(LocalExec::Distinct);
    }
    if cop.limit.needs_local_limit() || root.limit.needs_local_limit() {
      local_li.push(LocalExec::Limit);
    }

    Ok(PushdownPlan {
      exec_li,
      local_li,
      read: self.read_strategy(),
      range_li,
      paging_size,
      scope_id,
      has_join: root.has_join,
      runtime_filter,
      output_offset_li: offset_li,
      out_field_li,
      primary_col_id_li,
      req_type: REQ_TYPE_DAG,
      scan_route,
      scan_plan_id,
      scan_table_id,
    })
  }

  /// Finalizes a coordinator-only [`RootTask`] with no attached [`CopTask`].
  fn finish_barrier_root(&self, root: RootTask) -> Result<PushdownPlan> {
    let scope_id = root.scope_id;
    let tier_policy = root.tier_policy.unwrap_or(self.ctx.tier_policy);
    let scan_table_id = root.scan.table_id();
    let offset_li = output_offset_li(out_col_cnt_of(&root.out_ty_li, root.scan_col_cnt));
    let mut local_li = Vec::new();
    if root.has_join {
      local_li.push(LocalExec::Join);
    }
    if root.unsupported {
      local_li.push(LocalExec::Exchange);
    }
    if root.scan.is_some() {
      local_li.push(LocalExec::KvScan);
    }
    let pred_li = ordered_local_pred_li(
      &root.rls_filter_li,
      &root.scan_filter_li,
      &root.above_pred_li,
    );
    if !pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter { pred_li });
    }
    if root.agg.is_some() {
      local_li.push(LocalExec::FinalAgg);
    }
    if root.window.is_some() {
      local_li.push(LocalExec::WindowAgg);
    }
    if root.local_sort {
      local_li.push(LocalExec::Sort);
    }
    if root.distinct {
      local_li.push(LocalExec::Distinct);
    }
    if root.limit.needs_local_limit() {
      local_li.push(LocalExec::Limit);
    }
    if matches!(tier_policy.tier, StorageTier::Cold) {
      return Ok(PushdownPlan {
        exec_li: Vec::new(),
        local_li,
        read: self.read_strategy(),
        range_li: Vec::new(),
        paging_size: 0,
        scope_id,
        has_join: root.has_join,
        runtime_filter: None,
        output_offset_li: offset_li,
        out_field_li: root.out_ty_li,
        primary_col_id_li: Vec::new(),
        req_type: REQ_TYPE_DAG,
        scan_route: ScanRoute::ColdSegment,
        scan_plan_id: root.scan_id,
        scan_table_id,
      });
    }
    let scan_route = match tier_policy.tier {
      StorageTier::Hybrid => ScanRoute::HybridUnion {
        cold_watermark_ts: tier_policy.cold_watermark_ts,
      },
      StorageTier::Hot | StorageTier::Cold => ScanRoute::HotTiKv,
    };
    let key_slot = root
      .scan
      .base()
      .and_then(|scan| scan.key_slot)
      .or_else(|| root.scan.index().and_then(|scan| scan.key_slot));
    let range_li = self.range_li_of(
      key_slot,
      &root.scan_filter_li,
      &root.rls_filter_li,
      !root.rls_filter_li.is_empty(),
      scope_id,
    )?;
    Ok(PushdownPlan {
      exec_li: Vec::new(),
      local_li,
      read: self.read_strategy(),
      range_li,
      paging_size: self.ctx.paging_size,
      scope_id,
      has_join: root.has_join,
      runtime_filter: None,
      output_offset_li: offset_li,
      out_field_li: root.out_ty_li,
      primary_col_id_li: Vec::new(),
      req_type: REQ_TYPE_DAG,
      scan_route,
      scan_plan_id: root.scan_id,
      scan_table_id,
    })
  }

  fn try_push_partial_agg(
    &self,
    cop: &CopTask,
    pending_agg: &PendingAgg,
    table_scan_desc: bool,
    exec_li: &mut Vec<TiKvExec>,
  ) {
    let agg = &pending_agg.node;
    let proj_li = pending_agg.input_project_li.as_deref();
    let analysis = analyze_aggregate_inner(&self.plan, agg, &self.ctx.col_hint_li, proj_li);
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    let resolved_group_li = if let Some(corr) = &pending_agg.corr_group_li {
      Some(corr.clone())
    } else {
      let raw_group_li = group_expr_li(&self.plan, agg);
      match reduce_group_keys(&self.plan, &raw_group_li, proj_li, |expr| {
        if let Some(reason) = group_key_blacklist(&self.plan, expr, &col_hint_li) {
          Some(reason)
        } else if !self.pushable_expr(expr, &hint, cop.rls) {
          Some("grouping expression not pushable")
        } else {
          None
        }
      }) {
        GroupReduce::Ok { pushed_li } => Some(pushed_li),
        GroupReduce::Err(_) => None,
      }
    };
    if !analysis.pushable || analysis.partial.is_none() {
      return;
    }
    let Some(mut group_by_li) = resolved_group_li else {
      return;
    };
    let distinct_expr = single_distinct_count_expr(&self.plan, agg, proj_li);
    let mut agg_li = Vec::with_capacity(agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize);
    for index in agg.agg_li.start..agg.agg_li.end {
      let is_distinct = self
        .plan
        .agg_ref_li
        .get(index as usize)
        .and_then(|&agg_ref| self.plan.agg_item_li.get(agg_ref as usize))
        .is_some_and(|item| item.distinct);
      if !is_distinct {
        agg_li.push(index);
      }
    }
    if let Some(distinct_expr) = distinct_expr
      && !group_by_li
        .iter()
        .any(|&group_expr| expr_eq(&self.plan, group_expr, distinct_expr))
    {
      group_by_li.push(distinct_expr);
    }
    let items_safe = match proj_li {
      Some(proj_li) => self.projected_agg_items_pushdown_safe(cop.rls, agg, &group_by_li, proj_li),
      None => self.aggregate_items_pushdown_safe(cop.rls, agg, &group_by_li),
    };
    if items_safe && self.aggregate_group_li_safe(cop.rls, &group_by_li) {
      let streamed = partial_agg_streamed(
        &self.plan,
        cop.scan.base(),
        table_scan_desc,
        &group_by_li,
        &cop.filter_li,
        &col_hint_li,
      );
      exec_li.push(TiKvExec::PartialAgg {
        group_by_li,
        agg_li,
        streamed,
      });
    }
  }

  /// Checks every non-distinct aggregate operand after recursively inlining
  /// `Project` output slots onto raw scan columns.
  fn projected_agg_items_pushdown_safe(
    &self,
    rls: bool,
    agg: &AggregateNode,
    group_by_li: &[ExprId],
    proj_li: &[ExprId],
  ) -> bool {
    let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
    let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
    if !group_by_li
      .iter()
      .all(|expr| self.pushable_expr(*expr, &hint, rls))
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
    let operand_safe = |raw_expr: ExprId| -> bool {
      let Some(resolved) = resolve_agg_operand(&self.plan, raw_expr, proj_li) else {
        return false;
      };
      match resolved {
        ResolvedAggExpr::Existing(expr) => self.pushable_expr(expr, &hint, rls),
        ResolvedAggExpr::Inlined(inlined) => {
          let view = inlined.as_plan_ref(&self.plan);
          if rls && !is_leakproof(&view, inlined.root) {
            return false;
          }
          if !dialect_pushdown_safe::<D>(&view, inlined.root, &hint, self.ctx.sql_mode) {
            return false;
          }
          match is_tikv_pushable(&view.expr, inlined.root, &hint, dialect_eval_policy::<D>()) {
            TiKvPushdownPolicy::ExactPushable => true,
            TiKvPushdownPolicy::GuardPushable(guard) => {
              guard_satisfied(guard, &view, &hint, inlined.root)
            }
            TiKvPushdownPolicy::LocalOnly => false,
          }
        }
      }
    };
    for &agg_ref in agg_ref_li {
      let Some(item) = self.plan.agg_item_li.get(agg_ref as usize) else {
        return false;
      };
      if item.distinct {
        continue;
      }
      if item.filter.is_some() || !item.order_li.is_empty() {
        return false;
      }
      if item.arg.is_some_and(|arg| !operand_safe(arg))
        || item.delim.is_some_and(|delim| !operand_safe(delim))
      {
        return false;
      }
    }
    true
  }

  /// Appends coordinator operators for a scan-backed pipeline kept local.
  fn push_local_cop_and_root(
    &self,
    cop: &CopTask,
    root: &RootTask,
    local_li: &mut Vec<LocalExec>,
    include_scan: bool,
  ) {
    if root.has_join {
      local_li.push(LocalExec::Join);
    }
    if include_scan && root.unsupported {
      local_li.push(LocalExec::Exchange);
    }
    if include_scan && cop.scan.is_some() {
      local_li.push(LocalExec::KvScan);
    }
    let pred_li = ordered_local_pred_li(&cop.rls_filter_li, &cop.filter_li, &root.above_pred_li);
    if !pred_li.is_empty() {
      local_li.push(LocalExec::LocalFilter { pred_li });
    }
    if root.agg.is_some() {
      local_li.push(LocalExec::FinalAgg);
    }
    if root.window.is_some() {
      local_li.push(LocalExec::WindowAgg);
    }
    let has_sort = cop
      .sort
      .as_ref()
      .is_some_and(|sort| !sort.key_li.is_empty())
      || root.local_sort;
    if has_sort {
      local_li.push(LocalExec::Sort);
    }
    if root.distinct {
      local_li.push(LocalExec::Distinct);
    }
    if cop.limit.needs_local_limit() || root.limit.needs_local_limit() {
      local_li.push(LocalExec::Limit);
    }
  }

  /// Handle columns forwarded with an index or table scan.
  fn scan_handle_col_id_li(&self, scan: &ScanPick) -> Vec<ColId> {
    let mut out = match scan {
      ScanPick::Index(index) => {
        handle_col_id_li(&self.plan, index, self.index_handle_col_cnt(index))
      }
      ScanPick::Base(scan) => primary_col_id_li(&self.plan, scan),
      ScanPick::None => Vec::new(),
    };
    if let Some(index) = scan.index() {
      register_scope_col(&mut out, index.scope_id);
    } else if let Some(scan) = scan.base() {
      register_scope_col(&mut out, scan.scope_id);
    }
    out
  }
}

/// Deduplicated local predicates with RLS barrier predicates first.
fn ordered_local_pred_li(
  rls_filter_li: &[ExprId],
  filter_li: &[ExprId],
  above_pred_li: &[ExprId],
) -> Vec<ExprId> {
  let mut out = Vec::with_capacity(
    rls_filter_li
      .len()
      .saturating_add(filter_li.len())
      .saturating_add(above_pred_li.len()),
  );
  for &filter in rls_filter_li
    .iter()
    .chain(filter_li.iter())
    .chain(above_pred_li.iter())
  {
    if !out.contains(&filter) {
      out.push(filter);
    }
  }
  out
}

mod agg;
mod corr;
mod exists;
mod guard;
mod helper;
mod int_range;
mod proj_inline;
mod safety;
mod topn;

pub(crate) use agg::{
  GroupReduce, analyze_aggregate_inner, group_key_blacklist, partial_agg_streamed,
  reduce_group_keys, single_distinct_count_expr,
};
pub use agg::{analyze_aggregate, expr_eq};
pub(crate) use corr::{corr_agg_pushdown, scalar_agg_target};
pub use exists::{
  ExistsBoundOp, ExistsPartialAggKind, ExistsPartialAggSpec, analyze_exists_partial_agg,
  binary_ne_minmax_safe,
};
pub(crate) use guard::*;
pub(crate) use helper::*;
pub use helper::{conjunct_li, supports_probe_runtime_filter};
pub use proj_inline::{InlinedExpr, ResolvedAggExpr, resolve_agg_operand};
pub(crate) use state::{
  CopTask, LimitSpec, PendingAgg, PendingProject, PendingSort, PendingWindow, RootTask, ScanPick,
  Task,
};
pub use topn::{detect_partition_top_n, detect_vector_top_n};
pub(crate) use topn::{is_vector_metric, partition_limit, window_limit};
