//! Expression and node evaluation for embedded SQL.

use super::*;

impl PlSessionHost {
  pub(crate) fn eval_node(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    slot: &SlotValue,
  ) -> PlResult<(String, Vec<DataRow>)> {
    let Some(node) = plan.node(id) else {
      return Err(PlError::raise("XX000", "missing plan node"));
    };
    match node {
      PlanNode::SingleRow => Ok((String::from("SELECT 1"), vec![Vec::new()])),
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
        let (col_idx_li, raw_row_li) = {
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
          (col_idx_li, table.row_li.clone())
        };
        let mut out = Vec::new();
        for raw in &raw_row_li {
          let mut projected = Vec::with_capacity(col_idx_li.len());
          for &idx in &col_idx_li {
            projected.push(raw.get(idx).cloned().unwrap_or(OwnedDatum::Null));
          }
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
        let (_, mut row_li) = self.eval_node(plan, *input, slot)?;
        let slice = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "sort key range invalid"))?;
        let now_micro = self.stmt_now_micro;
        row_li.sort_by(|left, right| {
          for spec in slice {
            let lv =
              eval_expr_at(plan, spec.expr, left, slot, now_micro).unwrap_or(OwnedDatum::Null);
            let rv =
              eval_expr_at(plan, spec.expr, right, slot, now_micro).unwrap_or(OwnedDatum::Null);
            let ord = cmp_datum(&lv, &rv);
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
      PlanNode::Insert(insert) => {
        let src_li = if let Some(src_plan) = insert.source_plan {
          self.eval_node(plan, src_plan, slot)?.1
        } else {
          let expr_slice = plan
            .expr_ref_li
            .get(insert.source_li.start as usize..insert.source_li.end as usize)
            .ok_or_else(|| PlError::raise("XX000", "INSERT VALUES range invalid"))?;
          let width = insert.row_len.max(1) as usize;
          let mut row_li = Vec::new();
          for chunk in expr_slice.chunks(width) {
            let mut row = Vec::with_capacity(chunk.len());
            for &expr_id in chunk {
              row.push(self.eval_expr_in_host(plan, expr_id, &[], slot)?);
            }
            row_li.push(row);
          }
          row_li
        };
        let name = self.table_name_for(insert.table_id)?;
        let target_col_li: Vec<ColId> = plan
          .col_ref_li
          .get(insert.col_li.start as usize..insert.col_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "INSERT target column range invalid"))?
          .to_vec();
        let ret_li = plan
          .expr_ref_li
          .get(insert.returning_li.start as usize..insert.returning_li.end as usize)
          .map(<[_]>::to_vec)
          .unwrap_or_default();
        let on_conflict_do_nothing = insert
          .on_conflict
          .as_ref()
          .is_some_and(|oc| matches!(oc.action, ConflictAction::Nothing));
        let mut inserted = 0_usize;
        let mut out_row_li = Vec::new();
        for src in src_li {
          let Some(table) = self.table_map.get(&name) else {
            return Err(PlError::raise("42P01", format!("table \"{name}\" missing")));
          };
          let mut full_row: Vec<OwnedDatum> = table
            .meta
            .column_li
            .iter()
            .map(|col| {
              if col.dropped {
                OwnedDatum::Null
              } else {
                col.default_val.clone().unwrap_or(OwnedDatum::Null)
              }
            })
            .collect();
          for (pos, cid) in target_col_li.iter().enumerate() {
            if let Some(col_idx) = table
              .meta
              .column_li
              .iter()
              .position(|c| !c.dropped && c.col_id == *cid)
            {
              full_row[col_idx] = src.get(pos).cloned().unwrap_or(OwnedDatum::Null);
            }
          }
          for (idx, col) in table.meta.column_li.iter().enumerate() {
            if col.not_null && !col.dropped && full_row[idx].is_null() {
              // `ON CONFLICT DO NOTHING` only suppresses unique/exclusion
              // conflicts; a NOT NULL violation is still fatal.
              return Err(PlError::raise(
                "23502",
                format!(
                  "null value in column \"{}\" violates not-null constraint",
                  col.name
                ),
              ));
            }
          }
          if has_unique_conflict(&table.meta, &table.row_li, &full_row, None) {
            if on_conflict_do_nothing {
              continue;
            }
            return Err(PlError::raise(
              "23505",
              format!("duplicate key value violates unique constraint on \"{name}\""),
            ));
          }
          if !ret_li.is_empty() {
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(self.eval_expr_in_host(plan, expr_id, &full_row, slot)?);
            }
            out_row_li.push(row);
          }
          let idx = {
            let table_mut = self
              .table_map
              .get_mut(&name)
              .ok_or_else(|| PlError::raise("42P01", "table missing"))?;
            let idx = table_mut.row_li.len();
            table_mut.row_li.push(full_row);
            idx
          };
          self.undo_li.push(PlUndo::Insert {
            table: name.clone(),
            index: idx,
          });
          self.dirty_set.insert(name.clone());
          inserted = inserted.saturating_add(1);
        }
        Ok((format!("INSERT 0 {inserted}"), out_row_li))
      }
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
        let match_li = if !update.from_plan_li.is_empty() {
          let first_from = plan
            .plan_ref_li
            .get(update.from_plan_li.start as usize)
            .copied();
          match first_from {
            Some(from_id) => self.eval_node(plan, from_id, slot)?.1,
            None => Vec::new(),
          }
        } else {
          Vec::new()
        };
        let has_from = !update.from_plan_li.is_empty();
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut updated = 0_usize;
        let mut out_row_li = Vec::new();
        for idx in 0..row_cnt {
          let (old_row, col_ord_li) = {
            let Some(t) = self.table_map.get(&name) else {
              break;
            };
            let ord_li: Vec<(ColId, usize)> = t
              .meta
              .column_li
              .iter()
              .enumerate()
              .filter(|(_, c)| !c.dropped)
              .map(|(i, c)| (c.col_id, i))
              .collect();
            (t.row_li[idx].clone(), ord_li)
          };
          let should_update = if let Some(filter_id) = update.filter {
            // The planner folds the `WHERE t.k = f.k` join predicate into the
            // filter, so it is evaluated against this target row here.
            self.predicate_holds_in_host(plan, filter_id, &old_row, slot)?
          } else if has_from {
            // `UPDATE ... FROM` without `WHERE` is a cross join: every target
            // row pairs with the source rows. Guessing a key column would be
            // wrong whenever the two column orders differ.
            !match_li.is_empty()
          } else {
            true
          };
          if !should_update {
            continue;
          }
          let mut next_row = old_row.clone();
          for assign in &assign_li {
            let val = self.eval_expr_in_host(plan, assign.value, &old_row, slot)?;
            if let Some((_, ord)) = col_ord_li.iter().find(|(cid, _)| *cid == assign.col_id) {
              next_row[*ord] = val;
            }
          }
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
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(self.eval_expr_in_host(plan, expr_id, &next_row, slot)?);
            }
            out_row_li.push(row);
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
        let row_cnt = self.table_map.get(&name).map_or(0, |t| t.row_li.len());
        let mut delete_idx_li = Vec::new();
        for idx in 0..row_cnt {
          let Some(row) = self
            .table_map
            .get(&name)
            .and_then(|t| t.row_li.get(idx))
            .cloned()
          else {
            continue;
          };
          let keep = if let Some(filter_id) = delete.filter {
            self.predicate_holds_in_host(plan, filter_id, &row, slot)?
          } else {
            true
          };
          if keep {
            delete_idx_li.push(idx);
          }
        }
        let mut out_row_li = Vec::new();
        let mut deleted = 0_usize;
        for idx in delete_idx_li.into_iter().rev() {
          let Some(table) = self.table_map.get_mut(&name) else {
            break;
          };
          let old_row = table.row_li.remove(idx);
          if !ret_li.is_empty() {
            let mut row = Vec::with_capacity(ret_li.len());
            for &expr_id in &ret_li {
              row.push(self.eval_expr_in_host(plan, expr_id, &old_row, slot)?);
            }
            out_row_li.push(row);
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
}

fn plan_node_width(plan: &PlanRef<'_>, id: PlanId) -> usize {
  let Some(node) = plan.node(id) else {
    return 0;
  };
  match node {
    PlanNode::Scan(s) => s.col_li.len(),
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
    | PlanNode::Distinct { input, .. } => plan_node_width(plan, *input),
    PlanNode::Join(j) => plan_node_width(plan, j.left) + plan_node_width(plan, j.right),
    PlanNode::Aggregate(a) => a.group_li.len() + a.agg_li.len(),
    _ => 0,
  }
}
