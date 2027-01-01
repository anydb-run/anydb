//! Cost-based join-order rewriting over `PlanIr`.
//!
//! Flattens maximal `Inner`/`Cross` join components (stopping strictly at
//! outer join and `LATERAL` boundaries), pushes single-relation filters down,
//! invokes [`crate::opt::reorder()`] with [`StatsCatalogSpi`] statistics, and
//! remaps all upper column slots and `OuterRef` depths.

use anydb_expr::{ExprId, ExprNode};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

mod agg_push_helper;
mod agg_pushdown;
mod common;
mod cost;
mod eq_closure;
mod graph;
mod null_check;
mod null_reject;
pub(super) mod outer_remap;
mod outer_swap;
pub(crate) mod remap;
mod sel_const;
mod selectivity;
mod tree;

pub use cost::{estimate_plan_cost, try_estimate_plan_cost};
use graph::{is_component_entry, reorder_component};
use remap::{ExprRemapper, range_usize, remap_expr_ref_range, remap_sort_range};
use tree::{
  count_parent, node_width, optimize_agg, optimize_barrier_join, optimize_expr_subquery_li,
  optimize_project, optimize_scan_filter, optimize_window,
};

use crate::{
  catalog::StatsCatalogSpi,
  ir::{ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, StmtKind},
  opt::join::{JoinKindPlan, RuntimeFilterHint},
};

/// Result of running [`reorder_join`] on a bound plan.
#[derive(Debug, Clone, Default)]
pub struct ReorderReport {
  /// Whether at least one join component was rewritten.
  pub changed: bool,
  /// Physical join algorithm chosen for each join node in the resulting plan.
  pub join_kind_li: HashMap<PlanId, JoinKindPlan>,
  /// Build-side runtime filter hints preserved for hash-join nodes.
  pub runtime_filter_li: HashMap<PlanId, RuntimeFilterHint>,
  /// Join nodes where the planner selected primary-key lookup (`IndexJoin`).
  pub index_join_li: HashSet<PlanId>,
  /// Semi/anti join nodes whose smaller left input becomes the hash build side.
  pub semi_build_left_li: HashSet<PlanId>,
}

pub(super) struct ReorderContext<'a, S: StatsCatalogSpi + ?Sized> {
  pub(super) stats: &'a S,
  pub(super) parent_cnt: Vec<u32>,
  pub(super) dml_cte_set: HashSet<PlanId>,
  pub(super) active: HashSet<PlanId>,
  pub(super) memo: HashMap<PlanId, SubtreeOut>,
  pub(super) sub_done: HashSet<PlanId>,
  pub(super) sub_root_map: HashMap<PlanId, PlanId>,
  pub(super) join_kind_li: HashMap<PlanId, JoinKindPlan>,
  pub(super) runtime_filter_li: HashMap<PlanId, RuntimeFilterHint>,
  pub(super) index_join_li: HashSet<PlanId>,
  pub(super) semi_build_left_li: HashSet<PlanId>,
  pub(super) changed: bool,
}

#[derive(Clone)]
pub(super) struct SubtreeOut {
  pub(super) root: PlanId,
  pub(super) width: Option<usize>,
  pub(super) slot_map: Vec<u32>,
}

/// Reorders inner/cross join components in `plan` using `stats`.
///
/// Outer joins (`LEFT`/`RIGHT`/`FULL`) and `LATERAL` boundaries are never
/// crossed. When table or column statistics are absent, conservative defaults
/// are used and the query plan is never rejected.
pub fn reorder_join<S: StatsCatalogSpi + ?Sized>(plan: &mut PlanIr, stats: &S) -> ReorderReport {
  if plan.node_li.is_empty() {
    return ReorderReport::default();
  }
  let entry_root = match plan.stmt_kind {
    StmtKind::Select => plan.root,
    StmtKind::Explain => match plan.node(plan.root) {
      Some(PlanNode::Explain(explain)) => explain.input,
      _ => return ReorderReport::default(),
    },
    _ => return ReorderReport::default(),
  };
  if entry_root.index() >= plan.node_li.len() {
    return ReorderReport::default();
  }

  let factor_changed = super::factor_or_predicates(plan);
  let parent_cnt = count_parent(&plan.as_ref(), entry_root);
  let dml_cte_set: HashSet<PlanId> = plan.dml_cte_li.iter().map(|(id, _)| *id).collect();
  let mut ctx = ReorderContext {
    stats,
    parent_cnt,
    dml_cte_set,
    active: HashSet::new(),
    memo: HashMap::new(),
    sub_done: HashSet::new(),
    sub_root_map: HashMap::new(),
    join_kind_li: HashMap::new(),
    runtime_filter_li: HashMap::new(),
    index_join_li: HashSet::new(),
    semi_build_left_li: HashSet::new(),
    changed: false,
  };

  null_reject::simplify_outer_joins(plan, entry_root, &mut ctx);

  let out = optimize_subtree(plan, entry_root, true, &mut ctx);
  let mut final_root = out.root;
  if common::reuse_common_subplan(plan, final_root, &ctx) {
    ctx.changed = true;
  }
  if !plan.output_li.is_empty()
    && !out.slot_map.is_empty()
    && out
      .slot_map
      .iter()
      .enumerate()
      .any(|(orig, &mapped)| mapped as usize != orig)
  {
    let Some(restored) = restore_output_slots(plan, final_root, &out.slot_map) else {
      return ReorderReport::default();
    };
    final_root = restored;
  }
  if final_root != entry_root {
    match plan.stmt_kind {
      StmtKind::Select => plan.root = final_root,
      StmtKind::Explain => {
        if let Some(PlanNode::Explain(explain)) = plan.node_mut(plan.root) {
          explain.input = final_root;
        }
      }
      _ => {}
    }
  }

  let predicate_changed = super::predicate_pushdown::push_predicate_down(plan);
  let limit_changed = super::limit_pushdown::push_limit_down(plan);
  ReorderReport {
    changed: ctx.changed || factor_changed || predicate_changed || limit_changed,
    join_kind_li: ctx.join_kind_li,
    runtime_filter_li: ctx.runtime_filter_li,
    index_join_li: ctx.index_join_li,
    semi_build_left_li: ctx.semi_build_left_li,
  }
}

pub(super) fn optimize_subtree<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  allow_slot_remap: bool,
  ctx: &mut ReorderContext<'_, S>,
) -> SubtreeOut {
  if let Some(cached) = ctx.memo.get(&id).cloned() {
    return cached;
  }
  if ctx.dml_cte_set.contains(&id) || !ctx.active.insert(id) {
    let width = node_width(&plan.as_ref(), id);
    return SubtreeOut {
      root: id,
      width,
      slot_map: Vec::new(),
    };
  }

  let out = optimize_subtree_inner(plan, id, allow_slot_remap, ctx);
  ctx.active.remove(&id);
  if ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1 {
    ctx.memo.insert(id, out.clone());
  }
  out
}

fn optimize_subtree_inner<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  id: PlanId,
  allow_slot_remap: bool,
  ctx: &mut ReorderContext<'_, S>,
) -> SubtreeOut {
  let shared = ctx.parent_cnt.get(id.index()).copied().unwrap_or(0) > 1;
  let effective_allow = allow_slot_remap && !shared;
  if effective_allow
    && is_component_entry(plan, id, ctx)
    && let Some(reordered) = reorder_component(plan, id, ctx)
  {
    return reordered;
  }

  let Some(node) = plan.node(id).cloned() else {
    return SubtreeOut {
      root: id,
      width: None,
      slot_map: Vec::new(),
    };
  };

  match node {
    PlanNode::SingleRow => SubtreeOut {
      root: id,
      width: Some(0),
      slot_map: Vec::new(),
    },
    PlanNode::Scan(mut scan) => {
      if let Some(updated) = optimize_scan_filter(plan, scan.filter, ctx) {
        scan.filter = Some(updated);
        if let Some(slot) = plan.node_mut(id) {
          *slot = PlanNode::Scan(scan.clone());
        }
      }
      let width = (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len();
      SubtreeOut {
        root: id,
        width: Some(width),
        slot_map: Vec::new(),
      }
    }
    PlanNode::IndexScan(mut scan) => {
      if let Some(updated) = optimize_scan_filter(plan, scan.filter, ctx) {
        scan.filter = Some(updated);
        if let Some(slot) = plan.node_mut(id) {
          *slot = PlanNode::IndexScan(scan.clone());
        }
      }
      let width = (scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len();
      SubtreeOut {
        root: id,
        width: Some(width),
        slot_map: Vec::new(),
      }
    }
    PlanNode::Values(values) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(range_usize(values.item_li.clone()))
        .map(<[ExprId]>::to_vec)
      {
        for expr in slice {
          optimize_expr_subquery_li(plan, expr, ctx);
        }
      }
      SubtreeOut {
        root: id,
        width: Some(values.col_len as usize),
        slot_map: Vec::new(),
      }
    }
    PlanNode::TableFunc(tf) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(range_usize(tf.arg_li.clone()))
        .map(<[ExprId]>::to_vec)
      {
        for expr in slice {
          optimize_expr_subquery_li(plan, expr, ctx);
        }
      }
      SubtreeOut {
        root: id,
        width: Some(tf.col_len as usize),
        slot_map: Vec::new(),
      }
    }
    PlanNode::Filter { input, mut pred } => {
      let in_out = optimize_subtree(plan, input, effective_allow, ctx);
      optimize_expr_subquery_li(plan, pred, ctx);
      if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
        let mut remapper = ExprRemapper::default();
        let mut remapped_outer = HashSet::new();
        if let Some(new_pred) = remapper.remap(
          plan,
          pred,
          &in_out.slot_map,
          &ctx.sub_root_map,
          &mut remapped_outer,
        ) {
          pred = new_pred;
        }
      }
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Filter {
          input: in_out.root,
          pred,
        };
      }
      SubtreeOut {
        root: id,
        width: in_out.width,
        slot_map: in_out.slot_map,
      }
    }
    PlanNode::Project { input, item_li } => optimize_project(plan, id, input, item_li, ctx),
    PlanNode::Aggregate(agg) => optimize_agg(plan, id, agg, ctx),
    PlanNode::Window(win) => optimize_window(plan, id, win, effective_allow, ctx),
    PlanNode::Sort { input, mut key_li } => {
      let in_out = optimize_subtree(plan, input, effective_allow, ctx);
      if let Some(slice) = plan
        .sort_key_li
        .get(range_usize(key_li.clone()))
        .map(<[_]>::to_vec)
      {
        for key in slice {
          optimize_expr_subquery_li(plan, key.expr, ctx);
        }
      }
      if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
        let mut remapper = ExprRemapper::default();
        let mut remapped_outer = HashSet::new();
        if let Some(new_key_li) = remap_sort_range(
          plan,
          key_li.clone(),
          &in_out.slot_map,
          &ctx.sub_root_map,
          &mut remapped_outer,
          &mut remapper,
        ) {
          key_li = new_key_li;
        }
      }
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Sort {
          input: in_out.root,
          key_li,
        };
      }
      SubtreeOut {
        root: id,
        width: in_out.width,
        slot_map: in_out.slot_map,
      }
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
      mut ties,
    } => {
      let in_out = optimize_subtree(plan, input, effective_allow, ctx);
      if let Some(range) = ties.clone() {
        if let Some(slice) = plan
          .sort_key_li
          .get(range_usize(range.clone()))
          .map(<[_]>::to_vec)
        {
          for key in slice {
            optimize_expr_subquery_li(plan, key.expr, ctx);
          }
        }
        if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
          let mut remapper = ExprRemapper::default();
          let mut remapped_outer = HashSet::new();
          if let Some(new_range) = remap_sort_range(
            plan,
            range,
            &in_out.slot_map,
            &ctx.sub_root_map,
            &mut remapped_outer,
            &mut remapper,
          ) {
            ties = Some(new_range);
          }
        }
      }
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Limit {
          input: in_out.root,
          limit,
          offset,
          ties,
        };
      }
      SubtreeOut {
        root: id,
        width: in_out.width,
        slot_map: in_out.slot_map,
      }
    }
    PlanNode::Distinct { input, mut on_li } => {
      let allow_child = effective_allow && !on_li.is_empty();
      let in_out = optimize_subtree(plan, input, allow_child, ctx);
      if !on_li.is_empty() {
        if let Some(slice) = plan
          .expr_ref_li
          .get(range_usize(on_li.clone()))
          .map(<[ExprId]>::to_vec)
        {
          for expr in slice {
            optimize_expr_subquery_li(plan, expr, ctx);
          }
        }
        if !in_out.slot_map.is_empty() || !ctx.sub_root_map.is_empty() {
          let mut remapper = ExprRemapper::default();
          let mut remapped_outer = HashSet::new();
          if let Some(new_on) = remap_expr_ref_range(
            plan,
            on_li.clone(),
            &in_out.slot_map,
            &ctx.sub_root_map,
            &mut remapped_outer,
            &mut remapper,
          ) {
            on_li = new_on;
          }
        }
      }
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Distinct {
          input: in_out.root,
          on_li,
        };
      }
      SubtreeOut {
        root: id,
        width: in_out.width,
        slot_map: in_out.slot_map,
      }
    }
    PlanNode::Lateral { input, depth } => {
      let allow_child = effective_allow && plan.hierarchy_of(id).is_none();
      let in_out = optimize_subtree(plan, input, allow_child, ctx);
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Lateral {
          input: in_out.root,
          depth,
        };
      }
      SubtreeOut {
        root: id,
        width: in_out.width,
        slot_map: in_out.slot_map,
      }
    }
    PlanNode::Join(join) => optimize_barrier_join(plan, id, join, shared, effective_allow, ctx),
    PlanNode::SetOp {
      op,
      all,
      left,
      right,
    } => {
      let left_out = optimize_subtree(plan, left, false, ctx);
      let right_out = optimize_subtree(plan, right, false, ctx);
      if let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::SetOp {
          op,
          all,
          left: left_out.root,
          right: right_out.root,
        };
      }
      SubtreeOut {
        root: id,
        width: left_out.width,
        slot_map: Vec::new(),
      }
    }
    _ => SubtreeOut {
      root: id,
      width: node_width(&plan.as_ref(), id),
      slot_map: Vec::new(),
    },
  }
}

fn restore_output_slots(plan: &mut PlanIr, input: PlanId, slot_map: &[u32]) -> Option<PlanId> {
  let start = plan.mark_project_item();
  let outputs = plan.output_li.clone();
  for (orig_idx, &mapped) in slot_map.iter().enumerate() {
    let (name_id, ty) = match outputs.get(orig_idx) {
      Some(out) => (
        out.name_id,
        ExprTy {
          sql_type: out.sql_type,
          nullable: out.nullable,
        },
      ),
      None => (0, ExprTy::UNKNOWN),
    };
    let expr = plan.push_expr(ExprNode::Column(mapped), ty).ok()?;
    plan.push_project_item(ProjectItem { expr, name_id }).ok()?;
  }
  let item_li = plan.project_range_tail(start).ok()?;
  plan.push_node(PlanNode::Project { input, item_li }).ok()
}
