//! Eager partial aggregation pushdown across join subtrees.
//!
//! Pushes decomposable `COUNT`/`SUM`/`MIN`/`MAX` aggregations below joins when
//! statistics show meaningful group cardinality reduction, preserving SQL
//! three-valued null semantics, empty-table behavior and output types.

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  ReorderContext, SubtreeOut,
  agg_push_helper::{
    PlaceAggReq, agg_items_all_plain_col, agg_out_ty, collect_expr_cols, expr_has_or,
    expr_is_pure_no_volatile, has_count_or_sum, is_decomposable_agg, is_plain_col,
    is_safe_passthrough_expr, join_child_survivals, push_sided_slot, try_place_partial_agg,
  },
  cost::estimate_subtree_row_cnt,
  remap::{ExprRemapper, range_usize, subst_expr_columns},
  tree::node_width,
};
use crate::ir::{
  AggFunc, AggItem, AggregateNode, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, Slot,
};

#[derive(Clone)]
pub(super) struct PendingAgg {
  pub(super) orig_pos: usize,
  pub(super) func: AggFunc,
  pub(super) arg: Option<ExprId>,
}

pub(super) struct PushedSubtree {
  pub(super) new_root: PlanId,
  pub(super) new_width: usize,
  pub(super) gby_slot_map: Vec<u32>,
  pub(super) partial_agg_slot: HashMap<usize, u32>,
}

struct PushCtx<'a, 'b> {
  reorder: &'a mut ReorderContext<'b>,
  top_join_id: PlanId,
}

/// Attempts to push partial `COUNT`/`SUM`/`MIN`/`MAX` aggregations into `agg.input`.
///
/// Returns `Some(SubtreeOut)` with the rewritten root and unchanged output width
/// when at least one partial aggregate was pushed down, or `None` to keep the
/// original `AggregateNode` unchanged.
pub(super) fn try_push_agg_down(
  plan: &mut PlanIr,
  agg_id: PlanId,
  agg: &mut Box<AggregateNode>,
  ctx: &mut ReorderContext<'_>,
) -> Option<SubtreeOut> {
  if !agg.grouping_set_li.is_empty() || agg.agg_li.is_empty() {
    return None;
  }
  if ctx.parent_cnt.get(agg.input.index()).copied().unwrap_or(0) > 1
    || ctx.dml_cte_set.contains(&agg.input)
  {
    return None;
  }

  let agg_ref_li = plan
    .agg_ref_li
    .get(range_usize(agg.agg_li.clone()))?
    .to_vec();
  let group_expr_li = plan
    .expr_ref_li
    .get(range_usize(agg.group_li.clone()))?
    .to_vec();

  let mut orig_items: Vec<AggItem> = Vec::with_capacity(agg_ref_li.len());
  let mut pending: Vec<PendingAgg> = Vec::with_capacity(agg_ref_li.len());
  let mut needs_any_cast = false;
  {
    let plan_ref = plan.as_ref();
    for (pos, &agg_idx) in agg_ref_li.iter().enumerate() {
      let item = plan_ref.agg_item_li.get(agg_idx as usize)?.clone();
      if !is_decomposable_agg(&plan_ref, &item) {
        return None;
      }
      let out_ty = agg_out_ty(
        item.func,
        item.arg.map(|expr| plan_ref.expr_ty(expr).sql_type),
      );
      if item.func == AggFunc::Count || (item.func == AggFunc::Sum && out_ty == SqlType::Int8) {
        needs_any_cast = true;
      }
      pending.push(PendingAgg {
        orig_pos: pos,
        func: item.func,
        arg: item.arg,
      });
      orig_items.push(item);
    }
    for &g_expr in &group_expr_li {
      if !expr_is_pure_no_volatile(&plan_ref, g_expr) {
        return None;
      }
    }
  }

  if needs_any_cast
    && plan
      .slot_li
      .iter()
      .any(|slot| matches!(slot, Slot::Aggregate(idx) if agg_ref_li.contains(idx)))
  {
    return None;
  }

  // Allow bypassing one safe pass-through `Project` above a `Join` (such as
  // `USING` join column merging) only if the pushdown itself succeeds.
  let (join_id, eff_group_li, eff_pending, bypassed_proj) =
    prepare_join_input(plan, agg.input, &group_expr_li, &pending, ctx)??;

  let mut req_gby_cols: Vec<u32> = Vec::new();
  let mut slot_ty: HashMap<u32, ExprTy> = HashMap::new();
  {
    let plan_ref = plan.as_ref();
    for &g_expr in &eff_group_li {
      collect_expr_cols(&plan_ref, g_expr, &mut req_gby_cols, &mut slot_ty);
    }
    for item in &eff_pending {
      if let Some(arg) = item.arg {
        let mut dummy = Vec::new();
        collect_expr_cols(&plan_ref, arg, &mut dummy, &mut slot_ty);
      }
    }
  }

  let pushed = {
    let mut push_ctx = PushCtx {
      reorder: ctx,
      top_join_id: join_id,
    };
    push_agg_recursive(
      plan,
      join_id,
      PushReq {
        gby_cols: &req_gby_cols,
        agg_items: &eff_pending,
        slot_ty: &slot_ty,
        on_nullable_side: false,
        allow_count_sum: true,
        join_survival: 1.0,
      },
      &mut push_ctx,
    )?
  };

  if pushed.partial_agg_slot.is_empty() {
    return None;
  }

  // Remap `group_li` to the rewritten join output layout.
  let mut remapper = ExprRemapper::default();
  let mut remapped_outer = HashSet::new();
  let group_start = plan.mark_expr_ref();
  for expr in eff_group_li {
    let new_expr = remapper.remap(
      plan,
      expr,
      &pushed.gby_slot_map,
      &ctx.sub_root_map,
      &mut remapped_outer,
    )?;
    plan.push_expr_ref(new_expr).ok()?;
  }
  let new_group_li = plan.range_tail(group_start).ok()?;

  // Build final aggregate items and track whether any output slot needs a cast
  // back to `Int8` (or `COALESCE(..., 0)` for `COUNT`).
  let group_len = (new_group_li.end - new_group_li.start) as usize;
  let agg_len = orig_items.len();
  let mut post_proj_exprs: Vec<Option<(ExprId, ExprTy)>> = vec![None; agg_len];
  let mut any_post_proj = false;

  let agg_ref_start = plan.mark_agg_ref();
  for (pos, orig_item) in orig_items.iter().enumerate() {
    let orig_arg_ty = orig_item.arg.map(|expr| plan.expr_ty(expr).sql_type);
    let orig_ty = agg_out_ty(orig_item.func, orig_arg_ty);
    if let Some(&p_slot) = pushed.partial_agg_slot.get(&pos) {
      let col_ty = ExprTy {
        sql_type: orig_ty,
        nullable: true,
      };
      let col_expr = plan.push_expr(ExprNode::Column(p_slot), col_ty).ok()?;
      let final_func = match orig_item.func {
        AggFunc::Count | AggFunc::Sum => AggFunc::Sum,
        AggFunc::Min => AggFunc::Min,
        AggFunc::Max => AggFunc::Max,
        other => other,
      };
      let item_idx = plan
        .push_agg_item(AggItem {
          func: final_func,
          arg: Some(col_expr),
          delim: None,
          distinct: false,
          filter: None,
          order_li: 0..0,
          within_group_dir: None,
        })
        .ok()?;
      plan.push_agg_ref(item_idx).ok()?;

      if orig_item.func == AggFunc::Count
        || (orig_item.func == AggFunc::Sum && orig_ty == SqlType::Int8)
      {
        any_post_proj = true;
        let out_slot = u32::try_from(group_len + pos).ok()?;
        let final_out_ty = ExprTy {
          sql_type: if orig_item.func == AggFunc::Count {
            SqlType::Int8
          } else {
            orig_ty
          },
          nullable: orig_item.func != AggFunc::Count,
        };
        let raw_ty = ExprTy {
          sql_type: SqlType::Numeric,
          nullable: true,
        };
        let raw_col = plan.push_expr(ExprNode::Column(out_slot), raw_ty).ok()?;
        let cast_expr = plan
          .push_expr(
            ExprNode::Cast {
              arg: raw_col,
              to: SqlType::Int8,
              type_mod: -1,
            },
            ExprTy {
              sql_type: SqlType::Int8,
              nullable: true,
            },
          )
          .ok()?;
        let final_expr = if orig_item.func == AggFunc::Count {
          let zero = plan
            .push_expr(
              ExprNode::Int8(0),
              ExprTy {
                sql_type: SqlType::Int8,
                nullable: false,
              },
            )
            .ok()?;
          let arg_start = plan.mark_expr_arg();
          plan.push_expr_arg(cast_expr).ok()?;
          plan.push_expr_arg(zero).ok()?;
          let range = plan.expr_arg_range_tail(arg_start).ok()?;
          plan
            .push_expr(ExprNode::Coalesce(range), final_out_ty)
            .ok()?
        } else {
          cast_expr
        };
        post_proj_exprs[pos] = Some((final_expr, final_out_ty));
      }
    } else {
      let mut remapped_item = orig_item.clone();
      if let Some(arg) = eff_pending[pos].arg {
        remapped_item.arg = Some(remapper.remap(
          plan,
          arg,
          &pushed.gby_slot_map,
          &ctx.sub_root_map,
          &mut remapped_outer,
        )?);
      } else if bypassed_proj {
        remapped_item.arg = None;
      }
      let item_idx = plan.push_agg_item(remapped_item).ok()?;
      plan.push_agg_ref(item_idx).ok()?;
    }
  }
  let new_agg_li = plan.agg_range_tail(agg_ref_start).ok()?;

  agg.input = pushed.new_root;
  agg.group_li = new_group_li;
  agg.agg_li = new_agg_li;
  ctx.changed = true;

  let out_width = group_len + agg_len;
  if !any_post_proj {
    if let Some(slot) = plan.node_mut(agg_id) {
      *slot = PlanNode::Aggregate(agg.clone());
    }
    return Some(SubtreeOut {
      root: agg_id,
      width: Some(out_width),
      slot_map: Vec::new(),
    });
  }

  let orig_having = agg.having.take();
  if let Some(slot) = plan.node_mut(agg_id) {
    *slot = PlanNode::Aggregate(agg.clone());
  }

  let proj_start = plan.mark_project_item();
  let empty_name = plan.push_name("").ok()?;
  for slot_idx in 0..group_len {
    let g_expr = plan
      .expr_ref_li
      .get(agg.group_li.start as usize + slot_idx)
      .copied()?;
    let g_ty = plan.expr_ty(g_expr);
    let col = plan
      .push_expr(ExprNode::Column(u32::try_from(slot_idx).ok()?), g_ty)
      .ok()?;
    plan
      .push_project_item(ProjectItem {
        expr: col,
        name_id: empty_name,
      })
      .ok()?;
  }
  for (pos, entry) in post_proj_exprs.into_iter().enumerate() {
    let expr = match entry {
      Some((expr, _)) => expr,
      None => {
        let orig_item = &orig_items[pos];
        let orig_ty = agg_out_ty(
          orig_item.func,
          orig_item.arg.map(|expr| plan.expr_ty(expr).sql_type),
        );
        let col_slot = u32::try_from(group_len + pos).ok()?;
        plan
          .push_expr(
            ExprNode::Column(col_slot),
            ExprTy {
              sql_type: orig_ty,
              nullable: true,
            },
          )
          .ok()?
      }
    };
    plan
      .push_project_item(ProjectItem {
        expr,
        name_id: empty_name,
      })
      .ok()?;
  }
  let item_li = plan.project_range_tail(proj_start).ok()?;
  let mut root = plan
    .push_node(PlanNode::Project {
      input: agg_id,
      item_li,
    })
    .ok()?;
  if let Some(pred) = orig_having {
    root = plan
      .push_node(PlanNode::Filter { input: root, pred })
      .ok()?;
  }

  Some(SubtreeOut {
    root,
    width: Some(out_width),
    slot_map: Vec::new(),
  })
}

type PreparedJoinInput = (PlanId, Vec<ExprId>, Vec<PendingAgg>, bool);

fn prepare_join_input(
  plan: &mut PlanIr,
  input: PlanId,
  group_expr_li: &[ExprId],
  pending: &[PendingAgg],
  ctx: &ReorderContext<'_>,
) -> Option<Option<PreparedJoinInput>> {
  match plan.node(input).cloned()? {
    PlanNode::Join(_) => Some(Some((
      input,
      group_expr_li.to_vec(),
      pending.to_vec(),
      false,
    ))),
    PlanNode::Project {
      input: inner,
      item_li,
    } => {
      if ctx.parent_cnt.get(inner.index()).copied().unwrap_or(0) > 1
        || ctx.dml_cte_set.contains(&inner)
        || !matches!(plan.node(inner), Some(PlanNode::Join(_)))
      {
        return Some(None);
      }
      let item_expr_li: Vec<ExprId> = plan
        .project_item_li
        .get(range_usize(item_li))?
        .iter()
        .map(|item| item.expr)
        .collect();
      {
        let plan_ref = plan.as_ref();
        if !item_expr_li
          .iter()
          .all(|&expr| is_safe_passthrough_expr(&plan_ref, expr))
        {
          return Some(None);
        }
      }
      let mut new_group = Vec::with_capacity(group_expr_li.len());
      for &g_expr in group_expr_li {
        new_group.push(subst_expr_columns(plan, g_expr, &|slot| {
          item_expr_li.get(slot as usize).copied()
        })?);
      }
      let mut new_pending = Vec::with_capacity(pending.len());
      for p in pending {
        let new_arg = match p.arg {
          Some(arg) => Some(subst_expr_columns(plan, arg, &|slot| {
            item_expr_li.get(slot as usize).copied()
          })?),
          None => None,
        };
        new_pending.push(PendingAgg {
          orig_pos: p.orig_pos,
          func: p.func,
          arg: new_arg,
        });
      }
      Some(Some((inner, new_group, new_pending, true)))
    }
    _ => Some(None),
  }
}

struct PushReq<'a> {
  gby_cols: &'a [u32],
  agg_items: &'a [PendingAgg],
  slot_ty: &'a HashMap<u32, ExprTy>,
  on_nullable_side: bool,
  allow_count_sum: bool,
  join_survival: f64,
}

fn push_agg_recursive(
  plan: &mut PlanIr,
  target_id: PlanId,
  req: PushReq<'_>,
  ctx: &mut PushCtx<'_, '_>,
) -> Option<PushedSubtree> {
  let PushReq {
    gby_cols: req_gby_cols,
    agg_items,
    slot_ty,
    on_nullable_side,
    allow_count_sum,
    join_survival,
  } = req;
  if agg_items.is_empty() {
    return None;
  }
  let shared = ctx
    .reorder
    .parent_cnt
    .get(target_id.index())
    .copied()
    .unwrap_or(0)
    > 1
    || ctx.reorder.dml_cte_set.contains(&target_id)
    || plan.sequence_of(target_id).is_some()
    || plan.hierarchy_of(target_id).is_some();

  if let Some(PlanNode::Join(mut join)) = plan.node(target_id).cloned()
    && !shared
    && matches!(
      join.kind,
      JoinKind::Inner | JoinKind::Cross | JoinKind::Left | JoinKind::Right
    )
    && !matches!(plan.node(join.right), Some(PlanNode::Lateral { .. }))
  {
    if let Some(on) = join.on {
      let has_or = {
        let plan_ref = plan.as_ref();
        expr_has_or(&plan_ref, on)
      };
      if has_or {
        // A disjunctive join predicate reads columns from both sides; pushing
        // a partial aggregate below it would group by every referenced column
        // and can explode cardinality. Keep the aggregate above such a join.
        return None;
      }
    }
    let (lw, rw) = {
      let plan_ref = plan.as_ref();
      (
        node_width(&plan_ref, join.left)?,
        node_width(&plan_ref, join.right)?,
      )
    };
    let lw_u32 = u32::try_from(lw).ok()?;

    let left_nullable = on_nullable_side || join.kind == JoinKind::Right;
    let right_nullable = on_nullable_side || join.kind == JoinKind::Left;

    let mut left_aggs: Vec<PendingAgg> = Vec::new();
    let mut right_aggs: Vec<PendingAgg> = Vec::new();
    let mut const_aggs: Vec<PendingAgg> = Vec::new();
    let mut unpushable_aggs: Vec<PendingAgg> = Vec::new();

    let mut join_slot_ty = slot_ty.clone();
    {
      let plan_ref = plan.as_ref();
      if let Some(on) = join.on {
        let mut on_cols = Vec::new();
        collect_expr_cols(&plan_ref, on, &mut on_cols, &mut join_slot_ty);
      }
      for item in agg_items {
        let Some(arg) = item.arg else {
          const_aggs.push(item.clone());
          continue;
        };
        let mut cols = Vec::new();
        collect_expr_cols(&plan_ref, arg, &mut cols, &mut join_slot_ty);
        if cols.is_empty() {
          const_aggs.push(item.clone());
          continue;
        }
        let uses_left = cols.iter().any(|&s| s < lw_u32);
        let uses_right = cols.iter().any(|&s| s >= lw_u32);
        match (uses_left, uses_right) {
          (true, false) => {
            if left_nullable && !is_plain_col(&plan_ref, arg) {
              unpushable_aggs.push(item.clone());
            } else {
              left_aggs.push(item.clone());
            }
          }
          (false, true) => {
            if right_nullable && !is_plain_col(&plan_ref, arg) {
              unpushable_aggs.push(item.clone());
            } else {
              right_aggs.push(item.clone());
            }
          }
          _ => unpushable_aggs.push(item.clone()),
        }
      }
    }

    if !const_aggs.is_empty() {
      let left_cs = has_count_or_sum(&left_aggs);
      let right_cs = has_count_or_sum(&right_aggs);
      if on_nullable_side {
        unpushable_aggs.extend(const_aggs);
      } else {
        match join.kind {
          JoinKind::Left => left_aggs.extend(const_aggs),
          JoinKind::Right => right_aggs.extend(const_aggs),
          JoinKind::Inner | JoinKind::Cross => {
            if left_cs && !right_cs {
              left_aggs.extend(const_aggs);
            } else if right_cs && !left_cs {
              right_aggs.extend(const_aggs);
            } else if left_cs && right_cs {
              unpushable_aggs.extend(const_aggs);
            } else {
              let plan_ref = plan.as_ref();
              let l_rows = estimate_subtree_row_cnt(&plan_ref, join.left, ctx.reorder.stats);
              let r_rows = estimate_subtree_row_cnt(&plan_ref, join.right, ctx.reorder.stats);
              if l_rows >= r_rows {
                left_aggs.extend(const_aggs);
              } else {
                right_aggs.extend(const_aggs);
              }
            }
          }
          JoinKind::Full
          | JoinKind::Semi
          | JoinKind::AntiSemi
          | JoinKind::LeftOuterSemi
          | JoinKind::AntiLeftOuterSemi => unpushable_aggs.extend(const_aggs),
        }
      }
    }

    let left_cs = has_count_or_sum(&left_aggs);
    let right_cs = has_count_or_sum(&right_aggs);
    let unpushable_cs = has_count_or_sum(&unpushable_aggs);
    let push_left_ok =
      !left_aggs.is_empty() && !right_cs && !unpushable_cs && (allow_count_sum || !left_cs);
    let push_right_ok =
      !right_aggs.is_empty() && !left_cs && !unpushable_cs && (allow_count_sum || !right_cs);

    let mut left_gby: Vec<u32> = Vec::new();
    let mut right_gby: Vec<u32> = Vec::new();
    for &s in req_gby_cols {
      push_sided_slot(s, lw_u32, &mut left_gby, &mut right_gby);
    }
    {
      let plan_ref = plan.as_ref();
      if let Some(on) = join.on {
        let mut on_cols = Vec::new();
        collect_expr_cols(&plan_ref, on, &mut on_cols, &mut join_slot_ty);
        for s in on_cols {
          push_sided_slot(s, lw_u32, &mut left_gby, &mut right_gby);
        }
      }
      for item in &unpushable_aggs {
        if let Some(arg) = item.arg {
          let mut cols = Vec::new();
          collect_expr_cols(&plan_ref, arg, &mut cols, &mut join_slot_ty);
          for s in cols {
            push_sided_slot(s, lw_u32, &mut left_gby, &mut right_gby);
          }
        }
      }
    }

    let mut right_slot_ty: HashMap<u32, ExprTy> = HashMap::new();
    for (&s, &ty) in &join_slot_ty {
      if let Some(rel) = s.checked_sub(lw_u32) {
        right_slot_ty.insert(rel, ty);
      }
    }
    let mut right_remapped_aggs: Vec<PendingAgg> = Vec::with_capacity(right_aggs.len());
    if push_right_ok {
      let mut right_shift: Vec<u32> = vec![0; lw + rw];
      for slot in 0..rw {
        right_shift[lw + slot] = u32::try_from(slot).ok()?;
      }
      let mut remapper = ExprRemapper::default();
      let mut remapped_outer = HashSet::new();
      for item in &right_aggs {
        let arg = match item.arg {
          Some(expr) => Some(remapper.remap(
            plan,
            expr,
            &right_shift,
            &ctx.reorder.sub_root_map,
            &mut remapped_outer,
          )?),
          None => None,
        };
        right_remapped_aggs.push(PendingAgg {
          orig_pos: item.orig_pos,
          func: item.func,
          arg,
        });
      }
    }

    let (left_survival, right_survival) = if push_left_ok || push_right_ok {
      let plan_ref = plan.as_ref();
      join_child_survivals(&plan_ref, &join, join_survival, ctx.reorder.stats)
    } else {
      (join_survival, join_survival)
    };
    let left_res = if push_left_ok {
      push_agg_recursive(
        plan,
        join.left,
        PushReq {
          gby_cols: &left_gby,
          agg_items: &left_aggs,
          slot_ty: &join_slot_ty,
          on_nullable_side: left_nullable,
          allow_count_sum: allow_count_sum && !right_cs && !unpushable_cs,
          join_survival: left_survival,
        },
        ctx,
      )
    } else {
      None
    };
    let right_res = if push_right_ok {
      push_agg_recursive(
        plan,
        join.right,
        PushReq {
          gby_cols: &right_gby,
          agg_items: &right_remapped_aggs,
          slot_ty: &right_slot_ty,
          on_nullable_side: right_nullable,
          allow_count_sum: allow_count_sum && !left_cs && !unpushable_cs,
          join_survival: right_survival,
        },
        ctx,
      )
    } else {
      None
    };

    if left_res.is_some() || right_res.is_some() {
      let new_lw = left_res.as_ref().map_or(lw, |res| res.new_width);
      let new_rw = right_res.as_ref().map_or(rw, |res| res.new_width);
      let new_lw_u32 = u32::try_from(new_lw).ok()?;

      let mut combined_map: Vec<u32> = vec![0; lw + rw];
      match &left_res {
        Some(res) => {
          for (idx, dst) in combined_map[..lw].iter_mut().enumerate() {
            *dst = res.gby_slot_map.get(idx).copied().unwrap_or(0);
          }
        }
        None => {
          for (idx, dst) in combined_map[..lw].iter_mut().enumerate() {
            *dst = u32::try_from(idx).ok()?;
          }
        }
      }
      match &right_res {
        Some(res) => {
          for (idx, dst) in combined_map[lw..].iter_mut().enumerate() {
            let mapped = res.gby_slot_map.get(idx).copied().unwrap_or(0);
            *dst = new_lw_u32.saturating_add(mapped);
          }
        }
        None => {
          for (idx, dst) in combined_map[lw..].iter_mut().enumerate() {
            *dst = new_lw_u32.saturating_add(u32::try_from(idx).ok()?);
          }
        }
      }

      if let Some(on) = join.on {
        let mut remapper = ExprRemapper::default();
        let mut remapped_outer = HashSet::new();
        join.on = Some(remapper.remap(
          plan,
          on,
          &combined_map,
          &ctx.reorder.sub_root_map,
          &mut remapped_outer,
        )?);
      }
      if let Some(res) = &left_res {
        join.left = res.new_root;
      }
      if let Some(res) = &right_res {
        join.right = res.new_root;
      }
      if let Some(slot) = plan.node_mut(target_id) {
        *slot = PlanNode::Join(join);
      }

      let mut partial_agg_slot = HashMap::new();
      if let Some(res) = left_res {
        partial_agg_slot.extend(res.partial_agg_slot);
      }
      if let Some(res) = right_res {
        for (orig_pos, slot) in res.partial_agg_slot {
          partial_agg_slot.insert(orig_pos, new_lw_u32.saturating_add(slot));
        }
      }

      return Some(PushedSubtree {
        new_root: target_id,
        new_width: new_lw + new_rw,
        gby_slot_map: combined_map,
        partial_agg_slot,
      });
    }

    // Cannot place a partial aggregate directly on top of the top join itself,
    // because the final aggregate already sits right above it.
    if target_id == ctx.top_join_id
      || !unpushable_aggs.is_empty()
      || (!allow_count_sum && has_count_or_sum(agg_items))
    {
      return None;
    }
  }

  if target_id == ctx.top_join_id {
    return None;
  }
  if on_nullable_side && !agg_items_all_plain_col(&plan.as_ref(), agg_items) {
    return None;
  }
  if !allow_count_sum && has_count_or_sum(agg_items) {
    return None;
  }

  try_place_partial_agg(
    plan,
    PlaceAggReq {
      target_id,
      gby_cols: req_gby_cols,
      agg_items,
      slot_ty,
      join_survival,
    },
    ctx.reorder,
  )
}
