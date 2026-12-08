//! `PlSqlHost` implementation backing the PL/pgSQL virtual machine.

use super::*;

impl PlSqlHost for PlSessionHost {
  type Plan = u32;

  fn prepare(&mut self, sql: &str) -> PlResult<Self::Plan> {
    if let Some(&id) = self.plan_cache.get(sql) {
      return Ok(id);
    }
    let plan = bind_sql(&self.catalog, self.bind_ctx.clone(), self.role_ctx, sql)
      .map_err(|err| PlError::raise(err.sqlstate(), err.to_string()))?;
    let id = u32::try_from(self.plan_li.len()).unwrap_or(u32::MAX);
    self.plan_li.push(plan);
    self.plan_cache.insert(sql.to_owned(), id);
    Ok(id)
  }

  fn execute(&mut self, plan_id: Self::Plan, param_li: &[OwnedDatum]) -> PlResult<SqlOutcome> {
    let Some(plan) = self.plan_li.get(plan_id as usize).cloned() else {
      return Err(PlError::raise("XX000", "unknown PL/pgSQL prepared plan"));
    };
    let plan_ref = PlanIr::as_ref(&plan);
    let mut slot = SlotValue {
      param_li: param_li.to_vec(),
      ..SlotValue::default()
    };
    let col_li: Vec<ColumnDesc> = plan
      .output_li()
      .iter()
      .map(|out| ColumnDesc {
        name: plan
          .name_li()
          .get(out.name_id as usize)
          .map_or_else(String::new, |n| n.as_str().to_owned()),
        type_oid: OidMap::oid(out.sql_type).get(),
      })
      .collect();
    self.cte_stack.push(HashMap::default());
    let dml_id_li: Vec<PlanId> = plan.dml_cte_li.iter().map(|&(id, _)| id).collect();
    let res = (|| {
      if dml_id_li.is_empty() {
        slot.subquery_li = self.eval_subquery_li(&plan_ref, &slot)?;
      } else {
        slot.subquery_li =
          self.eval_subquery_li_filtered(&plan_ref, None, &slot, Vec::new(), |sub| {
            !nested::plan_uses_any_id(&plan_ref, sub, &dml_id_li)
          })?;
        for &cte_plan in &dml_id_li {
          let (_, row_li) = self.eval_node(&plan_ref, cte_plan, &slot)?;
          if let Some(frame) = self.cte_stack.last_mut() {
            frame.insert(cte_plan, row_li);
          }
        }
        let prev = take(&mut slot.subquery_li);
        slot.subquery_li = self.eval_subquery_li_filtered(&plan_ref, None, &slot, prev, |sub| {
          nested::plan_uses_any_id(&plan_ref, sub, &dml_id_li)
        })?;
      }
      self.eval_node(&plan_ref, plan.root(), &slot)
    })();
    let _ = self.cte_stack.pop();
    let (tag, row_li) = res?;
    if plan.stmt_kind() == StmtKind::Select && !col_li.is_empty() {
      Ok(SqlOutcome::result(col_li, row_li))
    } else if !row_li.is_empty() && !col_li.is_empty() {
      Ok(SqlOutcome {
        tag,
        column_li: col_li,
        row_li,
      })
    } else {
      Ok(SqlOutcome::tagged(tag))
    }
  }

  fn execute_sql(&mut self, sql: &str, param_li: &[OwnedDatum]) -> PlResult<SqlOutcome> {
    if is_pl_utility_ddl(sql) {
      self.pending_ddl_li.push(sql.to_owned());
      self.undo_li.push(PlUndo::Ddl);
      return Ok(SqlOutcome::tagged("DO"));
    }
    let plan = self.prepare(sql)?;
    self.execute(plan, param_li)
  }

  fn eval_expr(&mut self, sql: &str, param_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
    let wrapped = format!("SELECT ({sql})");
    let outcome = self.execute_sql(&wrapped, param_li)?;
    Ok(
      outcome
        .row_li
        .first()
        .and_then(|row| row.first())
        .cloned()
        .unwrap_or(OwnedDatum::Null),
    )
  }

  fn push_savepoint(&mut self) -> PlResult<()> {
    self.savepoint_li.push(self.undo_li.len());
    Ok(())
  }

  fn release_savepoint(&mut self) -> PlResult<()> {
    let _ = self.savepoint_li.pop();
    Ok(())
  }

  fn rollback_savepoint(&mut self) -> PlResult<()> {
    let target_len = self.savepoint_li.pop().unwrap_or(0);
    while self.undo_li.len() > target_len {
      let Some(op) = self.undo_li.pop() else {
        break;
      };
      match op {
        PlUndo::Insert { table, index } => {
          if let Some(tbl) = self.table_map.get_mut(&table)
            && index < tbl.row_li.len()
          {
            tbl.row_li.remove(index);
          }
        }
        PlUndo::Update {
          table,
          index,
          old_row,
        } => {
          if let Some(tbl) = self.table_map.get_mut(&table)
            && index < tbl.row_li.len()
          {
            tbl.row_li[index] = old_row;
          }
        }
        PlUndo::Delete {
          table,
          index,
          old_row,
        } => {
          if let Some(tbl) = self.table_map.get_mut(&table) {
            let pos = index.min(tbl.row_li.len());
            tbl.row_li.insert(pos, old_row);
          }
        }
        PlUndo::Ddl => {
          let _ = self.pending_ddl_li.pop();
        }
      }
    }
    Ok(())
  }

  fn savepoint_depth(&self) -> u32 {
    u32::try_from(self.savepoint_li.len()).unwrap_or(u32::MAX)
  }

  fn commit(&mut self) -> PlResult<()> {
    self.txn_commit = true;
    self.txn_rollback = false;
    self.savepoint_li.clear();
    self.undo_li.clear();
    Ok(())
  }

  fn rollback_txn(&mut self) -> PlResult<()> {
    self.txn_rollback = true;
    self.txn_commit = false;
    while !self.savepoint_li.is_empty() {
      self.rollback_savepoint()?;
    }
    self.savepoint_li.push(0);
    self.rollback_savepoint()?;
    Ok(())
  }

  fn notice(&mut self, notice: &Notice<'_>) {
    self
      .notice_li
      .push((notice.level, notice.message.to_owned()));
  }
}

/// Strips leading `--` and nested `/* ... */` comments before keyword scanning.
fn strip_leading_comment(mut sql: &str) -> &str {
  loop {
    sql = sql.trim_start();
    if let Some(rest) = sql.strip_prefix("--") {
      sql = rest.split_once('\n').map_or("", |(_, tail)| tail);
      continue;
    }
    if let Some(rest) = sql.strip_prefix("/*") {
      let mut depth = 1_u32;
      let mut idx = 0usize;
      let bytes = rest.as_bytes();
      while idx < bytes.len() && depth > 0 {
        if bytes[idx] == b'/' && bytes.get(idx + 1) == Some(&b'*') {
          depth = depth.saturating_add(1);
          idx += 2;
        } else if bytes[idx] == b'*' && bytes.get(idx + 1) == Some(&b'/') {
          depth -= 1;
          idx += 2;
        } else {
          idx += 1;
        }
      }
      sql = rest.get(idx..).unwrap_or("");
      continue;
    }
    return sql;
  }
}

fn is_pl_utility_ddl(sql: &str) -> bool {
  let trimmed = strip_leading_comment(sql);
  let kw_end = trimmed
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    .unwrap_or(trimmed.len());
  let kw = &trimmed[..kw_end];
  kw.eq_ignore_ascii_case("create")
    || kw.eq_ignore_ascii_case("alter")
    || kw.eq_ignore_ascii_case("drop")
    || kw.eq_ignore_ascii_case("grant")
    || kw.eq_ignore_ascii_case("revoke")
    || kw.eq_ignore_ascii_case("reassign")
    || kw.eq_ignore_ascii_case("truncate")
    || kw.eq_ignore_ascii_case("comment")
}
