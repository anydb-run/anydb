//! Projection and expression rewriting for one pruned tree.

use anydb_base::ColId;
use anydb_expr::{ExprId, ExprNode};
use anydb_spi_type::SqlType;

use super::{
  PruneOpts,
  expr::{collect_subquery_roots, range_usize, rows_from_expr},
};
use crate::ir::{AggItem, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, SortKey};

#[path = "expr_remap.rs"]
mod expr_remap;
use expr_remap::ExprRemapper;

/// Per-node old-slot to new-slot maps produced by one pruning rewrite.
pub(super) type SlotMapLi = Vec<Vec<Option<u32>>>;

/// Appended pool lengths captured before a rewrite attempt.
struct PoolMark {
  node_len: usize,
  expr_node_len: usize,
  expr_arg_len: usize,
  expr_ty_len: usize,
  expr_set_returning_len: usize,
  func_name_index_len: usize,
  expr_ref_len: usize,
  project_item_len: usize,
  sort_key_len: usize,
  col_ref_len: usize,
  slot_len: usize,
}

impl PoolMark {
  fn capture(plan: &PlanIr) -> Self {
    Self {
      node_len: plan.node_li.len(),
      expr_node_len: plan.expr_node_li.len(),
      expr_arg_len: plan.expr_arg_li.len(),
      expr_ty_len: plan.expr_ty_li.len(),
      expr_set_returning_len: plan.expr_set_returning_li.len(),
      func_name_index_len: plan.func_name_index.len(),
      expr_ref_len: plan.expr_ref_li.len(),
      project_item_len: plan.project_item_li.len(),
      sort_key_len: plan.sort_key_li.len(),
      col_ref_len: plan.col_ref_li.len(),
      slot_len: plan.slot_li.len(),
    }
  }

  /// Drops every pool entry appended by a failed attempt.
  fn rollback(self, plan: &mut PlanIr) {
    plan.node_li.truncate(self.node_len);
    plan.expr_node_li.truncate(self.expr_node_len);
    plan.expr_arg_li.truncate(self.expr_arg_len);
    plan.expr_ty_li.truncate(self.expr_ty_len);
    plan
      .expr_set_returning_li
      .truncate(self.expr_set_returning_len);
    plan.func_name_index.truncate(self.func_name_index_len);
    plan.expr_ref_li.truncate(self.expr_ref_len);
    plan.project_item_li.truncate(self.project_item_len);
    plan.sort_key_li.truncate(self.sort_key_len);
    plan.col_ref_li.truncate(self.col_ref_len);
    plan.slot_li.truncate(self.slot_len);
  }
}

/// Node and aggregate replacements a successful attempt commits.
#[derive(Default)]
struct RewriteStage {
  node_li: Vec<(usize, PlanNode)>,
  agg_item_li: Vec<(usize, AggItem)>,
}

impl RewriteStage {
  fn commit(self, plan: &mut PlanIr) {
    for (index, node) in self.node_li {
      plan.node_li[index] = node;
    }
    for (index, item) in self.agg_item_li {
      plan.agg_item_li[index] = item;
    }
  }
}

/// Rewrites projections and expressions bottom-up across `postorder`.
///
/// Pool appends are rolled back and node replacements are staged until the
/// whole pass succeeds, so a failed rewrite leaves the plan untouched and the
/// caller does not need a defensive clone.
pub(super) fn rewrite_pruned(
  plan: &mut PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  req: &[Vec<bool>],
  opts: &PruneOpts<'_>,
) -> Option<SlotMapLi> {
  let mark = PoolMark::capture(plan);
  match rewrite_inner(plan, root, postorder, orig_width, req, opts) {
    Some((stage, map_li)) => {
      stage.commit(plan);
      Some(map_li)
    }
    None => {
      mark.rollback(plan);
      None
    }
  }
}

fn rewrite_inner(
  plan: &mut PlanIr,
  root: PlanId,
  postorder: &[PlanId],
  orig_width: &[usize],
  req: &[Vec<bool>],
  opts: &PruneOpts<'_>,
) -> Option<(RewriteStage, SlotMapLi)> {
  let node_cnt = plan.node_li.len();
  let mut stage = RewriteStage::default();
  let mut map_li: Vec<Vec<Option<u32>>> = vec![Vec::new(); node_cnt];
  let mut new_width = vec![0usize; node_cnt];
  // Output column types by node, used when narrowing a `Filter` output.
  let mut slot_ty: Vec<Vec<SqlType>> = vec![Vec::new(); node_cnt];
  // One memo buffer is reused for every expression, so remapping the tree is
  // linear in expression count instead of allocating per expression.
  let mut remapper = ExprRemapper::default();

  for &id in postorder {
    let idx = id.index();
    if id != root
      && let Some(width) = opts.opaque_width.get(idx).copied().flatten()
    {
      map_li[idx] = (0..width).map(|slot| u32::try_from(slot).ok()).collect();
      new_width[idx] = width;
      slot_ty[idx] = vec![SqlType::Unknown; width];
      continue;
    }
    let node = plan.node(id).cloned()?;
    match node {
      PlanNode::SingleRow => {
        map_li[idx] = Vec::new();
        new_width[idx] = 0;
        slot_ty[idx] = Vec::new();
      }
      PlanNode::Scan(mut scan) => {
        let old_col_li = plan.col_ref_li.get(range_usize(scan.col_li.clone()))?;
        let user_len = old_col_li.len();
        let sys_len = scan.sys_col_li.len();
        let node_req = &req[idx];
        let mut kept_col_li: Vec<ColId> = Vec::with_capacity(user_len);
        let mut kept_sys = Vec::with_capacity(sys_len);
        let mut old_to_new: Vec<Option<u32>> = vec![None; user_len + sys_len];
        for (slot, (&col_id, &used)) in old_col_li.iter().zip(node_req).enumerate() {
          if used {
            let Ok(new_slot) = u32::try_from(kept_col_li.len()) else {
              return None;
            };
            old_to_new[slot] = Some(new_slot);
            kept_col_li.push(col_id);
          }
        }
        for (sys_idx, (&sys_col, &used)) in scan
          .sys_col_li
          .iter()
          .zip(node_req.get(user_len..).unwrap_or(&[]))
          .enumerate()
        {
          if used {
            let Ok(new_slot) = u32::try_from(kept_col_li.len() + kept_sys.len()) else {
              return None;
            };
            old_to_new[user_len + sys_idx] = Some(new_slot);
            kept_sys.push(sys_col);
          }
        }
        let Ok(col_start) = u32::try_from(plan.col_ref_li.len()) else {
          return None;
        };
        plan.col_ref_li.extend(kept_col_li.iter().copied());
        let Ok(col_end) = u32::try_from(plan.col_ref_li.len()) else {
          return None;
        };
        scan.col_li = col_start..col_end;
        scan.sys_col_li = kept_sys;
        scan.key_slot = scan.key_slot.and_then(|slot| {
          if (slot as usize) < user_len {
            old_to_new.get(slot as usize).copied().flatten()
          } else {
            None
          }
        });
        if let Some(filter) = scan.filter {
          let remapped = remapper.remap(plan, filter, &old_to_new)?;
          scan.filter = Some(remapped);
        }
        new_width[idx] = kept_col_li.len() + scan.sys_col_li.len();
        let ty_li = kept_col_li
          .iter()
          .map(|&col_id| {
            opts
              .col_ty
              .and_then(|lookup| lookup(scan.table_id, col_id))
              .map_or(SqlType::Unknown, |ty| ty.sql_type)
          })
          .chain(scan.sys_col_li.iter().map(|col| col.sql_type()));
        slot_ty[idx] = ty_li.collect();
        stage.node_li.push((idx, PlanNode::Scan(scan)));
        map_li[idx] = old_to_new;
      }
      PlanNode::Filter { input, pred } => {
        let input_idx = input.index();
        let in_map = &map_li[input_idx];
        let new_pred = remapper.remap(plan, pred, in_map)?;
        let old_width = orig_width[idx];
        let mut kept_old = Vec::new();
        let mut kept_ty = Vec::new();
        let mut narrow = opts.narrow_filters && id != root;
        if narrow {
          let mut sub_roots = Vec::new();
          collect_subquery_roots(plan, new_pred, &mut sub_roots);
          if !sub_roots.is_empty() {
            narrow = false;
          }
        }
        if narrow {
          for slot in 0..old_width {
            if !req[idx].get(slot).copied().unwrap_or(false) {
              continue;
            }
            let Some(child_slot) = in_map.get(slot).and_then(|entry| *entry) else {
              narrow = false;
              break;
            };
            let Some(ty) = slot_ty[input_idx].get(child_slot as usize).copied() else {
              narrow = false;
              break;
            };
            if ty == SqlType::Unknown {
              narrow = false;
              break;
            }
            kept_old.push((slot, child_slot));
            kept_ty.push(ty);
          }
          if kept_old.len() >= new_width[input_idx] {
            narrow = false;
          }
        }
        if !narrow {
          stage.node_li.push((
            idx,
            PlanNode::Filter {
              input,
              pred: new_pred,
            },
          ));
          map_li[idx] = in_map.clone();
          new_width[idx] = new_width[input_idx];
          slot_ty[idx] = slot_ty[input_idx].clone();
          continue;
        }
        let Ok(item_start) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        let mut out_map = vec![None; old_width];
        for (new_slot, (&(old_slot, child_slot), &ty)) in
          kept_old.iter().zip(kept_ty.iter()).enumerate()
        {
          let Ok(new_slot_u32) = u32::try_from(new_slot) else {
            return None;
          };
          let expr = plan
            .push_expr(
              ExprNode::Column(child_slot),
              ExprTy {
                sql_type: ty,
                nullable: true,
              },
            )
            .ok()?;
          plan
            .push_project_item(ProjectItem { expr, name_id: 0 })
            .ok()?;
          out_map[old_slot] = Some(new_slot_u32);
        }
        let Ok(item_end) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        let Ok(filter_id) = u32::try_from(plan.node_li.len()) else {
          return None;
        };
        plan.node_li.push(PlanNode::Filter {
          input,
          pred: new_pred,
        });
        stage.node_li.push((
          idx,
          PlanNode::Project {
            input: PlanId(filter_id),
            item_li: item_start..item_end,
          },
        ));
        map_li[idx] = out_map;
        new_width[idx] = kept_old.len();
        slot_ty[idx] = kept_ty;
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        let in_map = &map_li[input.index()];
        let ties = if let Some(range) = ties {
          let old_key_li: Vec<SortKey> = plan.sort_key_li.get(range_usize(range))?.to_vec();
          let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
            return None;
          };
          for mut key in old_key_li {
            key.expr = remapper.remap(plan, key.expr, in_map)?;
            plan.sort_key_li.push(key);
          }
          let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
            return None;
          };
          Some(start..end)
        } else {
          None
        };
        stage.node_li.push((
          idx,
          PlanNode::Limit {
            input,
            limit,
            offset,
            ties,
          },
        ));
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
        slot_ty[idx] = slot_ty[input.index()].clone();
      }
      PlanNode::Sort { input, key_li } => {
        let old_key_li = plan.sort_key_li.get(range_usize(key_li))?;
        let old_key_li: Vec<SortKey> = old_key_li.to_vec();
        let in_map = &map_li[input.index()];
        let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
          return None;
        };
        for mut key in old_key_li {
          let new_expr = remapper.remap(plan, key.expr, in_map)?;
          key.expr = new_expr;
          plan.sort_key_li.push(key);
        }
        let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
          return None;
        };
        stage.node_li.push((
          idx,
          PlanNode::Sort {
            input,
            key_li: start..end,
          },
        ));
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
        slot_ty[idx] = slot_ty[input.index()].clone();
      }
      PlanNode::Distinct { input, on_li } => {
        let in_map = &map_li[input.index()];
        if !on_li.is_empty() {
          let old_on = plan.expr_ref_li.get(range_usize(on_li))?;
          let old_on: Vec<ExprId> = old_on.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          for expr in old_on {
            let new_expr = remapper.remap(plan, expr, in_map)?;
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          stage.node_li.push((
            idx,
            PlanNode::Distinct {
              input,
              on_li: start..end,
            },
          ));
        }
        map_li[idx] = in_map.clone();
        new_width[idx] = new_width[input.index()];
        slot_ty[idx] = slot_ty[input.index()].clone();
      }
      PlanNode::Project { input, item_li } => {
        let old_item_li = plan.project_item_li.get(range_usize(item_li))?;
        let old_item_li: Vec<ProjectItem> = old_item_li.to_vec();
        let in_map = &map_li[input.index()];
        let node_req = &req[idx];
        let mut out_map = vec![None; old_item_li.len()];
        let Ok(start) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        let mut kept_cnt = 0usize;
        let mut kept_ty = Vec::new();
        for (slot, item) in old_item_li.into_iter().enumerate() {
          let needed = (id == root && opts.keep_root_output)
            || node_req.get(slot).copied().unwrap_or(false)
            || rows_from_expr(plan, item.expr);
          if !needed {
            continue;
          }
          let new_expr = remapper.remap(plan, item.expr, in_map)?;
          kept_ty.push(plan.expr_ty(new_expr).sql_type);
          let Ok(new_slot) = u32::try_from(kept_cnt) else {
            return None;
          };
          out_map[slot] = Some(new_slot);
          kept_cnt += 1;
          plan.project_item_li.push(ProjectItem {
            expr: new_expr,
            name_id: item.name_id,
          });
        }
        let Ok(end) = u32::try_from(plan.project_item_li.len()) else {
          return None;
        };
        stage.node_li.push((
          idx,
          PlanNode::Project {
            input,
            item_li: start..end,
          },
        ));
        map_li[idx] = out_map;
        new_width[idx] = kept_cnt;
        slot_ty[idx] = kept_ty;
      }
      PlanNode::Aggregate(mut agg) => {
        let in_map = &map_li[agg.input.index()];
        let mut agg_ty = Vec::new();
        if !agg.group_li.is_empty() {
          let old_group_li = plan.expr_ref_li.get(range_usize(agg.group_li.clone()))?;
          let old_group_li: Vec<ExprId> = old_group_li.to_vec();
          let Ok(start) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          for expr in old_group_li {
            let new_expr = remapper.remap(plan, expr, in_map)?;
            agg_ty.push(plan.expr_ty(new_expr).sql_type);
            plan.expr_ref_li.push(new_expr);
          }
          let Ok(end) = u32::try_from(plan.expr_ref_li.len()) else {
            return None;
          };
          agg.group_li = start..end;
        }
        let agg_ref_li = plan.agg_ref_li.get(range_usize(agg.agg_li.clone()))?;
        let agg_ref_li: Vec<u32> = agg_ref_li.to_vec();
        for agg_idx in agg_ref_li {
          let mut item = plan.agg_item_li.get(agg_idx as usize).cloned()?;
          if let Some(arg) = item.arg {
            let new_arg = remapper.remap(plan, arg, in_map)?;
            item.arg = Some(new_arg);
          }
          if let Some(delim) = item.delim {
            let new_delim = remapper.remap(plan, delim, in_map)?;
            item.delim = Some(new_delim);
          }
          if let Some(filter) = item.filter {
            let new_filter = remapper.remap(plan, filter, in_map)?;
            item.filter = Some(new_filter);
          }
          if !item.order_li.is_empty() {
            let old_key_li = plan.sort_key_li.get(range_usize(item.order_li.clone()))?;
            let old_key_li: Vec<SortKey> = old_key_li.to_vec();
            let Ok(start) = u32::try_from(plan.sort_key_li.len()) else {
              return None;
            };
            for mut key in old_key_li {
              let new_expr = remapper.remap(plan, key.expr, in_map)?;
              key.expr = new_expr;
              plan.sort_key_li.push(key);
            }
            let Ok(end) = u32::try_from(plan.sort_key_li.len()) else {
              return None;
            };
            item.order_li = start..end;
          }
          stage.agg_item_li.push((agg_idx as usize, item));
        }
        let width = orig_width[idx];
        // The aggregate output row keeps every group and aggregate result
        // slot, so `having` remaps against the identity output map; it stays
        // correct even if a later pass starts pruning aggregate outputs.
        let out_map: Vec<Option<u32>> = (0..width).map(|slot| u32::try_from(slot).ok()).collect();
        if let Some(having) = agg.having {
          agg.having = Some(remapper.remap(plan, having, &out_map)?);
        }
        stage.node_li.push((idx, PlanNode::Aggregate(agg)));
        map_li[idx] = out_map;
        new_width[idx] = width;
        agg_ty.resize(width, SqlType::Unknown);
        slot_ty[idx] = agg_ty;
      }
      PlanNode::Join(mut join) => {
        let left_idx = join.left.index();
        let right_idx = join.right.index();
        let Ok(left_new_w) = u32::try_from(new_width[left_idx]) else {
          return None;
        };
        let mut join_map = Vec::with_capacity(map_li[left_idx].len() + map_li[right_idx].len());
        join_map.extend_from_slice(&map_li[left_idx]);
        join_map.extend(
          map_li[right_idx]
            .iter()
            .map(|entry| entry.and_then(|slot| slot.checked_add(left_new_w))),
        );
        if let Some(on) = join.on {
          let new_on = remapper.remap(plan, on, &join_map)?;
          join.on = Some(new_on);
        }
        stage.node_li.push((idx, PlanNode::Join(join)));
        map_li[idx] = join_map;
        new_width[idx] = new_width[left_idx] + new_width[right_idx];
        let mut join_ty = slot_ty[left_idx].clone();
        join_ty.extend_from_slice(&slot_ty[right_idx]);
        slot_ty[idx] = join_ty;
      }
      _ => return None,
    }
  }
  Some((stage, map_li))
}
