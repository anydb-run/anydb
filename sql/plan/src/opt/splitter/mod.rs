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
    let mut table_scan_desc = false;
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
        table_scan_desc = desc;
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
      let below_agg_local_cnt = local_cnt.saturating_sub(state.having_filter_cnt);
      let non_having_filter_above = state.above_filter_cnt > state.having_filter_cnt;
      if let Some(agg) = &state.agg
        && below_agg_local_cnt == 0
        && (state.agg_direct || state.agg_project_item_li.is_some())
        && !state.distinct
        && state.window.is_none()
        && !non_having_filter_above
      {
        let proj_li = state.agg_project_item_li.as_deref();
        let analysis =
          analyze_aggregate_inner(&self.plan, agg, &self.ctx.col_hint_li, proj_li);
        let (col_hint_li, param_hint_li, param_value_li) = self.schema_hint();
        let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
        let resolved_group_li = if let Some(corr) = &state.corr_group_li {
          Some(corr.clone())
        } else {
          let raw_group_li = group_expr_li(&self.plan, agg);
          match reduce_group_keys(&self.plan, &raw_group_li, proj_li, |expr| {
            if let Some(reason) = group_key_blacklist(&self.plan, expr, &col_hint_li) {
              Some(reason)
            } else if !self.pushable_expr(expr, &hint, state.rls) {
              Some("grouping expression not pushable")
            } else {
              None
            }
          }) {
            GroupReduce::Ok { pushed_li } => Some(pushed_li),
            GroupReduce::Err(_) => None,
          }
        };
        if analysis.pushable
          && analysis.partial.is_some()
          && let Some(mut group_by_li) = resolved_group_li
        {
          let distinct_expr = single_distinct_count_expr(&self.plan, agg, proj_li);
          let mut agg_li = Vec::with_capacity(
            agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize,
          );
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
          if self.aggregate_items_pushdown_safe(&state, agg, &group_by_li)
            && self.aggregate_group_li_safe(&state, &group_by_li)
          {
            let streamed = partial_agg_streamed(
              &self.plan,
              state.scan.base(),
              table_scan_desc,
              &group_by_li,
              &state.filter_li,
              &col_hint_li,
            );
            exec_li.push(TiKvExec::PartialAgg {
              group_by_li,
              agg_li,
              streamed,
            });
          }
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
}

/// Logical table id of the pushed scan, if any.
fn scan_table_id(state: &WalkState) -> Option<anydb_base::TableId> {
  state.scan.table_id()
}

mod agg;
mod corr;
mod exists;
mod guard;
mod int_range;
mod safety;
mod helper;
mod topn;

pub use agg::analyze_aggregate;
pub(crate) use agg::{
  GroupReduce, analyze_aggregate_inner, expr_eq, group_key_blacklist, partial_agg_streamed,
  reduce_group_keys, single_distinct_count_expr,
};
pub(crate) use corr::{corr_agg_pushdown, scalar_agg_target};
pub use exists::{
  ExistsPartialAggKind, ExistsPartialAggSpec, analyze_exists_partial_agg, binary_ne_minmax_safe,
};
pub(crate) use guard::*;
pub use helper::conjunct_li;
pub(crate) use helper::*;
pub(crate) use state::{ScanPick, WalkState};
pub use topn::{detect_partition_top_n, detect_vector_top_n};
pub(crate) use topn::{is_vector_metric, partition_limit, window_limit};
