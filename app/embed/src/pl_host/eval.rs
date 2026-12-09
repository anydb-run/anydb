//! Expression and node evaluation for embedded SQL.

use super::{
  insert::{ReturningRowSpec, active_row, coerce_col_datum},
  *,
};
use crate::sql::dml::append_sys_col;

impl PlSessionHost {
  pub(crate) fn eval_node(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
  ) -> PlResult<(String, Vec<DataRow>)> {
    if let Some(cached) = self
      .cte_stack
      .last()
      .and_then(|frame| frame.get(&id))
      .cloned()
    {
      return Ok((format!("SELECT {}", cached.len()), cached));
    }
    let Some(node) = plan.node(id) else {
      return Err(PlError::raise("XX000", "missing plan node"));
    };
    match node {
      PlanNode::SingleRow => Ok((String::from("SELECT 1"), vec![Vec::new()])),
      PlanNode::CteRef(inner) => {
        let correlated = anydb_exec::plan_uses_outer(plan, *inner);
        if !correlated
          && let Some(cached) = self
            .cte_stack
            .last()
            .and_then(|frame| frame.get(inner))
            .cloned()
        {
          return Ok((format!("SELECT {}", cached.len()), cached));
        }
        let (tag, row_li) = self.eval_node(plan, *inner, slot)?;
        if !correlated
          && let Some(frame) = self.cte_stack.last_mut()
        {
          frame.insert(*inner, row_li.clone());
        }
        Ok((tag, row_li))
      }
      PlanNode::Values(values) => {
        let start = values.item_li.start as usize;
        let end = values.item_li.end as usize;
        let expr_li = plan
          .expr_ref_li
          .get(start..end)
          .ok_or_else(|| PlError::raise("XX000", "VALUES range invalid"))?;
        let width = values.col_len.max(1) as usize;
        let mut out = Vec::new();
        for chunk in expr_li.chunks(width) {
          let mut row = Vec::with_capacity(chunk.len());
          for &expr_id in chunk {
            row.push(self.eval_expr_in_host(plan, expr_id, &[], slot)?);
          }
          out.push(row);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::SysViewScan(scan) => {
        let Some(sys_host) = self.sys_host.clone() else {
          return Ok((String::from("SELECT 0"), Vec::new()));
        };
        let scan_id = sys_host
          .open_scan(scan.view_id, None)
          .map_err(pl_host_error)?;
        let mut all_row_li = Vec::new();
        loop {
          let batch = match sys_host.next_batch(scan_id, 1024) {
            Ok(batch) => batch,
            Err(err) => {
              sys_host.close_scan(scan_id);
              return Err(pl_host_error(err));
            }
          };
          if batch.is_empty() {
            break;
          }
          all_row_li.extend(batch);
        }
        sys_host.close_scan(scan_id);
        let mut out = Vec::with_capacity(all_row_li.len());
        for row in all_row_li {
          if let Some(pred) = scan.filter
            && !self.predicate_holds_in_host(plan, pred, &row, slot)?
          {
            continue;
          }
          out.push(row);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::TableFunc(func) => self.eval_table_func(plan, func, slot),
      PlanNode::Scan(scan) => {
        let name = self.table_name_for(scan.table_id)?;
        let (table_oid, col_idx_li, raw_row_li) = {
          let Some(table) = self.table_map.get(&name) else {
            return Ok((String::from("SELECT 0"), Vec::new()));
          };
          let col_ref_slice = plan
            .col_ref_li
            .get(scan.col_li.start as usize..scan.col_li.end as usize)
            .ok_or_else(|| PlError::raise("XX000", "scan column range invalid"))?;
          let mut col_idx_li = Vec::with_capacity(col_ref_slice.len());
          for &col_id in col_ref_slice {
            let idx = table
              .meta
              .column_li
              .iter()
              .position(|c| !c.dropped && c.col_id == col_id)
              .unwrap_or(usize::MAX);
            col_idx_li.push(idx);
          }
          (table.meta.pg_oid, col_idx_li, table.row_li.clone())
        };
        let mut out = Vec::new();
        for raw in &raw_row_li {
          let mut projected = Vec::with_capacity(col_idx_li.len() + scan.sys_col_li.len());
          for &idx in &col_idx_li {
            projected.push(raw.get(idx).cloned().unwrap_or(OwnedDatum::Null));
          }
          append_sys_col(&mut projected, &scan.sys_col_li, table_oid, 1, 0);
          if let Some(pred) = scan.filter
            && !self.predicate_holds_in_host(plan, pred, &projected, slot)?
          {
            continue;
          }
          out.push(projected);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Filter { input, pred } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          if self.predicate_holds_in_host(plan, *pred, &row, slot)? {
            out.push(row);
          }
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Project { input, item_li } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let agg_lane = match plan.node(*input) {
          Some(PlanNode::Aggregate(agg)) => Some(
            plan
              .agg_ref_li
              .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
              .map(<[_]>::to_vec)
              .unwrap_or_default(),
          ),
          _ => None,
        };
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "projection range invalid"))?;
        let mut out = Vec::with_capacity(row_li.len());
        for row in row_li {
          let row_slot_opt = agg_lane.as_ref().map(|ref_li| {
            let agg_base = row.len().saturating_sub(ref_li.len());
            slot_with_agg(slot, agg_base, ref_li, &row)
          });
          let eval_slot = row_slot_opt.as_ref().unwrap_or(slot);
          let mut projected = Vec::with_capacity(slice.len());
          for item in slice {
            projected.push(self.eval_expr_in_host(plan, item.expr, &row, eval_slot)?);
          }
          out.push(projected);
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Sort { input, key_li } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let slice = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "sort key range invalid"))?;
        // Evaluate keys through the host so `ORDER BY` can reference extension
        // functions and subqueries, then sort the precomputed keys without
        // borrowing the mutable host inside the comparator.
        let mut keyed_li: Vec<(Vec<OwnedDatum>, DataRow)> = Vec::with_capacity(row_li.len());
        for row in row_li {
          let mut key_li = Vec::with_capacity(slice.len());
          for spec in slice {
            key_li.push(self.eval_expr_in_host(plan, spec.expr, &row, slot)?);
          }
          keyed_li.push((key_li, row));
        }
        keyed_li.sort_by(|(left, _), (right, _)| {
          for (spec, (lv, rv)) in slice.iter().zip(left.iter().zip(right)) {
            let ord = cmp_datum(lv, rv);
            if ord != Ordering::Equal {
              return if spec.dir == SortDir::Desc {
                ord.reverse()
              } else {
                ord
              };
            }
          }
          Ordering::Equal
        });
        let row_li: Vec<DataRow> = keyed_li.into_iter().map(|(_, row)| row).collect();
        Ok((format!("SELECT {}", row_li.len()), row_li))
      }
      PlanNode::Join(join) => {
        let (_, left_li) = self.eval_node(plan, join.left, slot)?;
        let (_, right_li) = self.eval_node(plan, join.right, slot)?;
        let left_width = left_li
          .first()
          .map_or_else(|| plan_node_width(plan, join.left), Vec::len);
        let right_width = right_li
          .first()
          .map_or_else(|| plan_node_width(plan, join.right), Vec::len);
        let mut right_matched = vec![false; right_li.len()];
        let mut out = Vec::new();
        for lrow in &left_li {
          let mut matched = false;
          for (ridx, rrow) in right_li.iter().enumerate() {
            let mut combined = Vec::with_capacity(lrow.len() + rrow.len());
            combined.extend_from_slice(lrow);
            combined.extend_from_slice(rrow);
            let ok = match join.on {
              Some(on) if join.kind != JoinKind::Cross => {
                self.predicate_holds_in_host(plan, on, &combined, slot)?
              }
              _ => true,
            };
            if ok {
              matched = true;
              right_matched[ridx] = true;
              out.push(combined);
            }
          }
          if !matched && matches!(join.kind, JoinKind::Left | JoinKind::Full) {
            let mut combined = lrow.clone();
            combined.resize(left_width + right_width, OwnedDatum::Null);
            out.push(combined);
          }
        }
        if matches!(join.kind, JoinKind::Right | JoinKind::Full) {
          for (ridx, rrow) in right_li.into_iter().enumerate() {
            if !right_matched[ridx] {
              let mut combined = vec![OwnedDatum::Null; left_width];
              combined.extend(rrow);
              out.push(combined);
            }
          }
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Distinct { input, on_li } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let key_expr_li = plan
          .expr_ref_li
          .get(on_li.start as usize..on_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let mut seen_li: Vec<Vec<OwnedDatum>> = Vec::new();
        let mut out = Vec::new();
        for row in row_li {
          let key = if key_expr_li.is_empty() {
            row.clone()
          } else {
            let mut k = Vec::with_capacity(key_expr_li.len());
            for &expr_id in &key_expr_li {
              k.push(self.eval_expr_in_host(plan, expr_id, &row, slot)?);
            }
            k
          };
          if !seen_li
            .iter()
            .any(|prev| prev.len() == key.len() && prev.iter().zip(&key).all(|(a, b)| a == b))
          {
            seen_li.push(key);
            out.push(row);
          }
        }
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let (_, row_li) = self.eval_node(plan, *input, slot)?;
        let off = offset
          .and_then(|e| self.eval_expr_in_host(plan, e, &[], slot).ok())
          .and_then(|d| match d {
            OwnedDatum::Int4(v) => Some(v.max(0) as usize),
            OwnedDatum::Int8(v) => Some(v.max(0) as usize),
            _ => None,
          })
          .unwrap_or(0);
        let lim = limit
          .and_then(|e| self.eval_expr_in_host(plan, e, &[], slot).ok())
          .and_then(|d| match d {
            OwnedDatum::Int4(v) => Some(v.max(0) as usize),
            OwnedDatum::Int8(v) => Some(v.max(0) as usize),
            _ => None,
          })
          .unwrap_or(usize::MAX);
        let out: Vec<DataRow> = row_li.into_iter().skip(off).take(lim).collect();
        Ok((format!("SELECT {}", out.len()), out))
      }
      PlanNode::Aggregate(agg) => {
        let (_, row_li) = self.eval_node(plan, agg.input, slot)?;
        let group_expr_li = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "group range invalid"))?;
        let ref_slice = plan
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "aggregate range invalid"))?;
        let mut out_row_li = Vec::new();
        if group_expr_li.is_empty() {
          let out_row = eval_agg_item_li(
            plan,
            ref_slice,
            &row_li,
            AggEvalCtx {
              slot,
              now_micro: self.stmt_now_micro,
            },
          )?;
          if agg_having_ok(
            plan,
            agg.having,
            ref_slice,
            0,
            &out_row,
            AggEvalCtx {
              slot,
              now_micro: self.stmt_now_micro,
            },
          )? {
            out_row_li.push(out_row);
          }
        } else {
          struct AggBucket {
            key_li: DataRow,
            row_li: Vec<DataRow>,
          }
          let mut bucket_li: Vec<AggBucket> = Vec::new();
          for row in row_li {
            let mut key_li = Vec::with_capacity(group_expr_li.len());
            for &gexpr in group_expr_li {
              key_li.push(self.eval_expr_in_host(plan, gexpr, &row, slot)?);
            }
            if let Some(bucket) = bucket_li
              .iter_mut()
              .find(|b| group_key_eq(&b.key_li, &key_li))
            {
              bucket.row_li.push(row);
            } else {
              bucket_li.push(AggBucket {
                key_li,
                row_li: vec![row],
              });
            }
          }
          for bucket in bucket_li {
            let agg_val_li = eval_agg_item_li(
              plan,
              ref_slice,
              &bucket.row_li,
              AggEvalCtx {
                slot,
                now_micro: self.stmt_now_micro,
              },
            )?;
            let mut out_row = bucket.key_li;
            let agg_base = out_row.len();
            out_row.extend(agg_val_li);
            if agg_having_ok(
              plan,
              agg.having,
              ref_slice,
              agg_base,
              &out_row,
              AggEvalCtx {
                slot,
                now_micro: self.stmt_now_micro,
              },
            )? {
              out_row_li.push(out_row);
            }
          }
        }
        Ok((format!("SELECT {}", out_row_li.len()), out_row_li))
      }
      PlanNode::Insert(insert) => self.eval_insert(plan, insert, slot),
      PlanNode::Update(update) => {
        let name = self.table_name_for(update.table_id)?;
        let assign_li = plan
          .assignment_li
          .get(update.assignment_li.start as usize..update.assignment_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "assignment range invalid"))?
          .to_vec();
        let ret_li = plan
          .expr_ref_li
          .get(update.returning_li.start as usize..update.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let extra_row_li = self.eval_extra_row_li(plan, &update.from_plan_li, slot)?;
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut updated = 0_usize;
        let mut out_row_li = Vec::new();
        for idx in 0..row_cnt {
          let (old_row, meta_opt) = {
            let Some(t) = self.table_map.get(&name) else {
              break;
            };
            (t.row_li[idx].clone(), Some(t.meta.clone()))
          };
          let Some(meta) = meta_opt else {
            break;
          };
          let active_old = active_row(&meta, &old_row);
          let mut matched_eval = None;
          for extra in &extra_row_li {
            let mut eval_row = active_old.clone();
            eval_row.extend_from_slice(extra);
            let ok = match update.filter {
              Some(filter_id) => self.predicate_holds_in_host(plan, filter_id, &eval_row, slot)?,
              None => true,
            };
            if ok {
              matched_eval = Some((eval_row, extra));
              break;
            }
          }
          let Some((eval_row, matched_extra)) = matched_eval else {
            continue;
          };
          let mut next_row = old_row.clone();
          for assign in &assign_li {
            if let Some((ord, col_meta)) = meta
              .column_li
              .iter()
              .enumerate()
              .find(|(_, c)| !c.dropped && c.col_id == assign.col_id)
            {
              if col_meta.attgenerated != GeneratedKind::None {
                return Err(PlError::raise(
                  "428C9",
                  format!(
                    "column \"{}\" can only be updated to DEFAULT",
                    col_meta.name.as_str()
                  ),
                ));
              }
              let val = self.eval_expr_in_host(plan, assign.value, &eval_row, slot)?;
              next_row[ord] = coerce_col_datum(col_meta, val)?;
            }
          }
          self.recompute_generated_row(&meta, &mut next_row)?;
          // An updated row must satisfy the same NOT NULL and unique
          // constraints as an inserted one; the old row itself is excluded
          // from the uniqueness comparison.
          {
            let Some(t) = self.table_map.get(&name) else {
              break;
            };
            for (col, value) in t.meta.column_li.iter().zip(next_row.iter()) {
              if col.not_null && !col.dropped && value.is_null() {
                return Err(PlError::raise(
                  "23502",
                  format!(
                    "null value in column \"{}\" violates not-null constraint",
                    col.name
                  ),
                ));
              }
            }
            if has_unique_conflict(&t.meta, &t.row_li, &next_row, Some(idx)) {
              return Err(PlError::raise(
                "23505",
                format!("duplicate key value violates unique constraint on \"{name}\""),
              ));
            }
          }
          if !ret_li.is_empty() {
            out_row_li.push(self.eval_returning_with(
              plan,
              ReturningRowSpec {
                meta: &meta,
                ret_li: &ret_li,
                returning_old_new: update.returning_old_new.as_ref(),
                old_row: Some(&old_row),
                new_row: &next_row,
                sys_col_li: &update.sys_col_li,
                extra: matched_extra,
                default_to_old: false,
              },
              slot,
            )?);
          }
          if let Some(t) = self.table_map.get_mut(&name) {
            t.row_li[idx] = next_row;
          }
          self.undo_li.push(PlUndo::Update {
            table: name.clone(),
            index: idx,
            old_row,
          });
          self.dirty_set.insert(name.clone());
          updated = updated.saturating_add(1);
        }
        Ok((format!("UPDATE {updated}"), out_row_li))
      }
      PlanNode::Delete(delete) => {
        let name = self.table_name_for(delete.table_id)?;
        let ret_li = plan
          .expr_ref_li
          .get(delete.returning_li.start as usize..delete.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let extra_row_li = self.eval_extra_row_li(plan, &delete.using_plan_li, slot)?;
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut delete_li: Vec<(usize, DataRow)> = Vec::new();
        for idx in 0..row_cnt {
          let Some((row, meta)) = self
            .table_map
            .get(&name)
            .and_then(|t| t.row_li.get(idx).map(|r| (r.clone(), t.meta.clone())))
          else {
            continue;
          };
          let active_old = active_row(&meta, &row);
          for extra in &extra_row_li {
            let mut eval_row = active_old.clone();
            eval_row.extend_from_slice(extra);
            let keep = match delete.filter {
              Some(filter_id) => self.predicate_holds_in_host(plan, filter_id, &eval_row, slot)?,
              None => true,
            };
            if keep {
              delete_li.push((idx, extra.clone()));
              break;
            }
          }
        }
        let mut out_row_li = Vec::new();
        let mut deleted = 0_usize;
        for (idx, extra) in delete_li.into_iter().rev() {
          let Some((meta, old_row)) = self.table_map.get_mut(&name).map(|table| {
            let meta = table.meta.clone();
            let old_row = table.row_li.remove(idx);
            (meta, old_row)
          }) else {
            break;
          };
          if !ret_li.is_empty() {
            out_row_li.push(self.eval_returning_with(
              plan,
              ReturningRowSpec {
                meta: &meta,
                ret_li: &ret_li,
                returning_old_new: delete.returning_old_new.as_ref(),
                old_row: Some(&old_row),
                new_row: &[],
                sys_col_li: &delete.sys_col_li,
                extra: &extra,
                default_to_old: true,
              },
              slot,
            )?);
          }
          self.undo_li.push(PlUndo::Delete {
            table: name.clone(),
            index: idx,
            old_row,
          });
          self.dirty_set.insert(name.clone());
          deleted = deleted.saturating_add(1);
        }
        out_row_li.reverse();
        Ok((format!("DELETE {deleted}"), out_row_li))
      }
      _ => Err(PlError::raise(
        "0A000",
        "unsupported plan operator in synchronous PL/pgSQL host",
      )),
    }
  }

  fn eval_extra_row_li(
    &mut self,
    plan: &PlanRef<'_>,
    range: &Range<u32>,
    slot: &SlotValue,
  ) -> PlResult<Vec<DataRow>> {
    if range.is_empty() {
      return Ok(vec![Vec::new()]);
    }
    let pid_li = plan
      .plan_ref_li
      .get(range.start as usize..range.end as usize)
      .ok_or_else(|| PlError::raise("XX000", "DML FROM/USING plan range invalid"))?
      .to_vec();
    let mut acc = vec![Vec::new()];
    for pid in pid_li {
      let (_, table_row_li) = self.eval_node(plan, pid, slot)?;
      if table_row_li.is_empty() {
        return Ok(Vec::new());
      }
      let mut next = Vec::with_capacity(acc.len().saturating_mul(table_row_li.len()));
      for prefix in &acc {
        for extra in &table_row_li {
          let mut combined = prefix.clone();
          combined.extend(extra.iter().cloned());
          next.push(combined);
        }
      }
      acc = next;
    }
    Ok(acc)
  }
}

fn plan_node_width(plan: &PlanRef<'_>, id: PlanId) -> usize {
  let Some(node) = plan.node(id) else {
    return 0;
  };
  match node {
    PlanNode::Scan(s) => s.col_li.len() + s.sys_col_li.len(),
    PlanNode::SysViewScan(s) => RELATION_LI
      .iter()
      .find(|r| r.oid == s.view_id)
      .map_or(0, |r| r.col_li.len()),
    PlanNode::Values(v) => v.col_len as usize,
    PlanNode::TableFunc(t) => (t.col_len as usize) + usize::from(t.ordinality),
    PlanNode::Project { item_li, .. } => item_li.len(),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::CteRef(input) => plan_node_width(plan, *input),
    PlanNode::Join(j) => plan_node_width(plan, j.left) + plan_node_width(plan, j.right),
    PlanNode::Aggregate(a) => a.group_li.len() + a.agg_li.len(),
    _ => 0,
  }
}
