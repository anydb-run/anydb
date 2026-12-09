//! `INSERT ... [ON CONFLICT ...]` execution for the synchronous PL/pgSQL host.

use anydb_catalog::ColumnMeta;
use anydb_plan::{InsertNode, ReturningOldNew, SystemColumn};
use anydb_trigger::RowImage;

use super::{boundary::find_unique_conflict_idx, *};
use crate::sql::dml::{append_sys_col, coerce_for_column};

impl PlSessionHost {
  pub(crate) fn eval_insert(
    &mut self,
    plan: &PlanRef<'_>,
    insert: &InsertNode,
    slot: &SlotValue,
  ) -> PlResult<(String, Vec<DataRow>)> {
    let src_li = if let Some(src_plan) = insert.source_plan {
      self.eval_node(plan, src_plan, slot)?.1
    } else if insert.row_len == 0 {
      vec![Vec::new()]
    } else {
      let expr_slice = plan
        .expr_ref_li
        .get(insert.source_li.start as usize..insert.source_li.end as usize)
        .ok_or_else(|| PlError::raise("XX000", "INSERT VALUES range invalid"))?;
      let width = insert.row_len as usize;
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
    let meta = self
      .table_map
      .get(&name)
      .ok_or_else(|| PlError::raise("42P01", format!("table \"{name}\" missing")))?
      .meta
      .clone();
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
    let arbiter_col_li: Option<Vec<ColId>> = insert
      .on_conflict
      .as_ref()
      .map(|oc| {
        plan
          .col_ref_li
          .get(oc.target_li.start as usize..oc.target_li.end as usize)
          .ok_or_else(|| PlError::raise("XX000", "ON CONFLICT target column range invalid"))
          .map(<[_]>::to_vec)
      })
      .transpose()?;

    let mut affected = 0_usize;
    let mut out_row_li = Vec::new();
    for src in src_li {
      let full_row = self.build_insert_row(&meta, &target_col_li, &src)?;
      validate_not_null(&meta, &full_row)?;

      let conflict_idx = if insert.on_conflict.is_some() {
        find_unique_conflict_idx(
          &meta,
          self
            .table_map
            .get(&name)
            .map_or(&[], |table| table.row_li.as_slice()),
          &full_row,
          arbiter_col_li.as_deref(),
          None,
        )
      } else {
        None
      };

      if let Some(conflict_idx) = conflict_idx
        && let Some(on_conflict) = insert.on_conflict.as_ref()
      {
        let existing_row = self
          .table_map
          .get(&name)
          .and_then(|table| table.row_li.get(conflict_idx))
          .cloned()
          .ok_or_else(|| PlError::raise("XX000", "conflicting row vanished"))?;
        let mut combined = active_row(&meta, &existing_row);
        combined.extend(active_row(&meta, &full_row));
        if !matches!(on_conflict.action, ConflictAction::Nothing)
          && let Some(filter) = on_conflict.using_filter
          && !self.predicate_holds_in_host(plan, filter, &combined, slot)?
        {
          return Err(PlError::raise(
            "42501",
            "new row violates row security policy",
          ));
        }

        match &on_conflict.action {
          ConflictAction::Nothing => continue,
          ConflictAction::Select { where_clause, .. } => {
            if let Some(pred) = where_clause
              && !self.predicate_holds_in_host(plan, *pred, &combined, slot)?
            {
              continue;
            }
            if !ret_li.is_empty() {
              out_row_li.push(self.eval_insert_returning(InsertReturningReq {
                plan,
                meta: &meta,
                insert,
                ret_li: &ret_li,
                old_row: Some(&existing_row),
                new_row: &existing_row,
                slot,
              })?);
            }
            affected = affected.saturating_add(1);
            continue;
          }
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            if let Some(pred) = where_clause
              && !self.predicate_holds_in_host(plan, *pred, &combined, slot)?
            {
              continue;
            }
            let assign_li = plan
              .assignment_li
              .get(set_li.start as usize..set_li.end as usize)
              .ok_or_else(|| PlError::raise("XX000", "ON CONFLICT assignment range invalid"))?
              .to_vec();
            let mut next_row = existing_row.clone();
            for assign in &assign_li {
              if let Some((col_idx, col_meta)) = meta
                .column_li
                .iter()
                .enumerate()
                .find(|(_, col)| !col.dropped && col.col_id == assign.col_id)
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
                let val = self.eval_expr_in_host(plan, assign.value, &combined, slot)?;
                next_row[col_idx] = coerce_col_datum(col_meta, val)?;
              }
            }
            self.recompute_generated_row(&meta, &mut next_row)?;
            validate_not_null(&meta, &next_row)?;
            let dup = {
              let row_li = self
                .table_map
                .get(&name)
                .map_or(&[][..], |table| table.row_li.as_slice());
              find_unique_conflict_idx(&meta, row_li, &next_row, None, Some(conflict_idx)).is_some()
            };
            if dup {
              return Err(PlError::raise(
                "23505",
                format!("duplicate key value violates unique constraint on \"{name}\""),
              ));
            }
            if !ret_li.is_empty() {
              out_row_li.push(self.eval_insert_returning(InsertReturningReq {
                plan,
                meta: &meta,
                insert,
                ret_li: &ret_li,
                old_row: Some(&existing_row),
                new_row: &next_row,
                slot,
              })?);
            }
            if let Some(table_mut) = self.table_map.get_mut(&name)
              && conflict_idx < table_mut.row_li.len()
            {
              table_mut.row_li[conflict_idx] = next_row;
            }
            self.undo_li.push(PlUndo::Update {
              table: name.clone(),
              index: conflict_idx,
              old_row: existing_row,
            });
            self.dirty_set.insert(name.clone());
            affected = affected.saturating_add(1);
            continue;
          }
        }
      }

      let dup = {
        let row_li = self
          .table_map
          .get(&name)
          .map_or(&[][..], |table| table.row_li.as_slice());
        find_unique_conflict_idx(&meta, row_li, &full_row, None, None).is_some()
      };
      if dup {
        if matches!(
          insert.on_conflict.as_ref().map(|oc| &oc.action),
          Some(ConflictAction::Nothing)
        ) {
          continue;
        }
        return Err(PlError::raise(
          "23505",
          format!("duplicate key value violates unique constraint on \"{name}\""),
        ));
      }

      if !ret_li.is_empty() {
        out_row_li.push(self.eval_insert_returning(InsertReturningReq {
          plan,
          meta: &meta,
          insert,
          ret_li: &ret_li,
          old_row: None,
          new_row: &full_row,
          slot,
        })?);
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
      affected = affected.saturating_add(1);
    }
    Ok((format!("INSERT 0 {affected}"), out_row_li))
  }

  fn build_insert_row(
    &mut self,
    meta: &TableMeta,
    target_col_li: &[ColId],
    src: &[OwnedDatum],
  ) -> PlResult<DataRow> {
    let mut full_row = Vec::with_capacity(meta.column_li.len());
    let mut has_generated = false;
    for col in &meta.column_li {
      if col.dropped {
        full_row.push(OwnedDatum::Null);
        continue;
      }
      if let Some(pos) = target_col_li.iter().rposition(|cid| *cid == col.col_id) {
        if col.attgenerated != GeneratedKind::None {
          return Err(PlError::raise(
            "428C9",
            format!(
              "cannot insert a non-DEFAULT value into column \"{}\"",
              col.name.as_str()
            ),
          ));
        }
        let raw = src.get(pos).cloned().unwrap_or(OwnedDatum::Null);
        full_row.push(coerce_col_datum(col, raw)?);
        continue;
      }
      if col.attgenerated != GeneratedKind::None {
        has_generated = true;
        full_row.push(OwnedDatum::Null);
        continue;
      }
      let val = match col.default_val.as_ref() {
        Some(OwnedDatum::Text(expr)) => {
          let raw = self.eval_row_expr(meta, expr.as_str(), None, None)?;
          coerce_col_datum(col, raw)?
        }
        Some(other) => coerce_col_datum(col, other.clone())?,
        None => OwnedDatum::Null,
      };
      full_row.push(val);
    }
    if has_generated {
      self.recompute_generated_row(meta, &mut full_row)?;
    }
    Ok(full_row)
  }

  /// Recomputes every stored generated column on `row` after base column mutations.
  pub(super) fn recompute_generated_row(
    &mut self,
    meta: &TableMeta,
    row: &mut DataRow,
  ) -> PlResult<()> {
    let has_generated = meta
      .column_li
      .iter()
      .any(|col| !col.dropped && col.attgenerated != GeneratedKind::None);
    if !has_generated {
      return Ok(());
    }
    let img = RowImage {
      val_li: row.clone(),
    };
    for (idx, col) in meta.column_li.iter().enumerate() {
      if col.dropped || col.attgenerated == GeneratedKind::None {
        continue;
      }
      if let Some(OwnedDatum::Text(gen_sql)) = col.default_val.as_ref() {
        let raw = self.eval_row_expr(meta, gen_sql.as_str(), None, Some(&img))?;
        if let Some(slot) = row.get_mut(idx) {
          *slot = coerce_col_datum(col, raw)?;
        }
      }
    }
    Ok(())
  }

  fn eval_insert_returning(&mut self, req: InsertReturningReq<'_>) -> PlResult<DataRow> {
    self.eval_returning_with(
      req.plan,
      ReturningRowSpec {
        meta: req.meta,
        ret_li: req.ret_li,
        returning_old_new: req.insert.returning_old_new.as_ref(),
        old_row: req.old_row.map(Vec::as_slice),
        new_row: req.new_row,
        sys_col_li: &req.insert.sys_col_li,
        extra: &[],
        default_to_old: false,
      },
      req.slot,
    )
  }

  /// Evaluates `RETURNING` projections for `INSERT`, `UPDATE`, or `DELETE`.
  pub(super) fn eval_returning_with(
    &mut self,
    plan: &PlanRef<'_>,
    spec: ReturningRowSpec<'_>,
    slot: &SlotValue,
  ) -> PlResult<DataRow> {
    let eval_row = returning_eval_row(&spec);
    let mut row = Vec::with_capacity(spec.ret_li.len());
    for &expr_id in spec.ret_li {
      row.push(self.eval_expr_in_host(plan, expr_id, &eval_row, slot)?);
    }
    Ok(row)
  }
}

pub(super) struct ReturningRowSpec<'a> {
  pub(super) meta: &'a TableMeta,
  pub(super) ret_li: &'a [ExprId],
  pub(super) returning_old_new: Option<&'a ReturningOldNew>,
  pub(super) old_row: Option<&'a [OwnedDatum]>,
  pub(super) new_row: &'a [OwnedDatum],
  pub(super) sys_col_li: &'a [SystemColumn],
  pub(super) extra: &'a [OwnedDatum],
  pub(super) default_to_old: bool,
}

struct InsertReturningReq<'a> {
  plan: &'a PlanRef<'a>,
  meta: &'a TableMeta,
  insert: &'a InsertNode,
  ret_li: &'a [ExprId],
  old_row: Option<&'a DataRow>,
  new_row: &'a DataRow,
  slot: &'a SlotValue,
}

pub(super) fn coerce_col_datum(col: &ColumnMeta, val: OwnedDatum) -> PlResult<OwnedDatum> {
  coerce_for_column(col, val).map_err(|diag| PlError::raise(diag.sqlstate, diag.message))
}

fn validate_not_null(meta: &TableMeta, row: &[OwnedDatum]) -> PlResult<()> {
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.not_null && !col.dropped && row.get(idx).is_none_or(OwnedDatum::is_null) {
      return Err(PlError::raise(
        "23502",
        format!(
          "null value in column \"{}\" violates not-null constraint",
          col.name
        ),
      ));
    }
  }
  Ok(())
}

pub(super) fn active_row(meta: &TableMeta, ord_row: &[OwnedDatum]) -> DataRow {
  let mut out = Vec::with_capacity(meta.column_li.len());
  for (idx, col) in meta.column_li.iter().enumerate() {
    if !col.dropped {
      out.push(ord_row.get(idx).cloned().unwrap_or(OwnedDatum::Null));
    }
  }
  out
}

fn returning_eval_row(spec: &ReturningRowSpec<'_>) -> DataRow {
  let meta = spec.meta;
  let new_active = active_row(meta, spec.new_row);
  if spec.returning_old_new.is_some_and(|cfg| cfg.explicit) {
    let mut combined = match spec.old_row {
      Some(old) => active_row(meta, old),
      None => vec![OwnedDatum::Null; new_active.len()],
    };
    append_sys_col(&mut combined, spec.sys_col_li, meta.pg_oid, 1, 0);
    combined.extend(new_active);
    append_sys_col(&mut combined, spec.sys_col_li, meta.pg_oid, 1, 0);
    combined
  } else {
    let mut row = if spec.default_to_old
      && let Some(old) = spec.old_row
    {
      active_row(meta, old)
    } else {
      new_active
    };
    append_sys_col(&mut row, spec.sys_col_li, meta.pg_oid, 1, 0);
    row.extend_from_slice(spec.extra);
    row
  }
}
