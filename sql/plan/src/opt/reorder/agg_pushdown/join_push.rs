//! Recursive partial aggregation pushdown across join nodes.

use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{PendingAgg, PushedSubtree};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{ExprTy, PlanId, PlanIr, PlanNode},
  opt::reorder::{
    ReorderContext,
    agg_push_helper::{
      PlaceAggReq, agg_items_all_plain_col, collect_expr_cols, expr_has_or, has_count_or_sum,
      is_plain_col, join_child_survivals, push_sided_slot, try_place_partial_agg,
    },
    cost::estimate_subtree_row_cnt,
    remap::ExprRemapper,
    tree::node_width,
  },
};

pub(super) struct PushCtx<'a, 'b, S: StatsCatalogSpi + ?Sized> {
  pub(super) reorder: &'a mut ReorderContext<'b, S>,
  pub(super) top_join_id: PlanId,
}

pub(super) struct PushReq<'a> {
  pub(super) gby_cols: &'a [u32],
  pub(super) agg_items: &'a [PendingAgg],
  pub(super) slot_ty: &'a HashMap<u32, ExprTy>,
  pub(super) on_nullable_side: bool,
  pub(super) allow_count_sum: bool,
  pub(super) join_survival: f64,
}

pub(super) fn push_agg_recursive<S: StatsCatalogSpi + ?Sized>(
  plan: &mut PlanIr,
  target_id: PlanId,
  req: PushReq<'_>,
  ctx: &mut PushCtx<'_, '_, S>,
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
            *dst = res.gby_slot_map.get(idx).copied()?;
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
            let mapped = res.gby_slot_map.get(idx).copied()?;
            *dst = new_lw_u32.checked_add(mapped)?;
          }
        }
        None => {
          for (idx, dst) in combined_map[lw..].iter_mut().enumerate() {
            *dst = new_lw_u32.checked_add(u32::try_from(idx).ok()?)?;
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
