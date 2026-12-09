//! Asynchronous `RoutineHostSpi` implementation backing the PL/pgSQL VM.
//!
//! The host stays on one `hio` reactor. Statement execution runs against the
//! session's table working copy; the trait is `!Send` RPITIT so the VM may await
//! those calls without an executor hop.

use anydb_sql_vm::{
  Diagnostic, Error, HostOp, Result as VmResult, RoutineCursorSpi, RoutineHostSpi,
};

use super::*;

/// One materialized cursor over rows produced by an embedded statement.
pub(crate) struct PlCursor {
  col_li: Vec<LocalHipStr<'static>>,
  row_li: Vec<Vec<OwnedDatum>>,
  index: usize,
}

impl PlCursor {
  fn from_outcome(outcome: SqlOutcome) -> Self {
    Self {
      col_li: outcome
        .column_li
        .iter()
        .map(|col| LocalHipStr::from(col.name.clone()))
        .collect(),
      row_li: outcome.row_li,
      index: 0,
    }
  }
}

impl RoutineCursorSpi for PlCursor {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    &self.col_li
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    Ok(row)
  }

  fn row_count(&self) -> u64 {
    u64::try_from(self.index).unwrap_or(u64::MAX)
  }
}

impl RoutineHostSpi for PlSessionHost {
  type Cursor = PlCursor;
  type Plan = u32;

  async fn prepare(&mut self, sql: &str, _arg_li: &[OwnedDatum]) -> VmResult<Self::Plan> {
    self.prepare_sql(sql).map_err(vm_error)
  }

  async fn exec_plan(&mut self, plan: &Self::Plan) -> VmResult<u64> {
    self
      .execute(*plan, &[])
      .map(|outcome| u64::try_from(outcome.row_count()).unwrap_or(u64::MAX))
      .map_err(vm_error)
  }

  async fn open_cursor_plan(&mut self, plan: Self::Plan) -> VmResult<Self::Cursor> {
    self
      .execute(plan, &[])
      .map(PlCursor::from_outcome)
      .map_err(vm_error)
  }

  async fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<u64> {
    self
      .execute_sql(sql, arg_li)
      .map(|outcome| u64::try_from(outcome.row_count()).unwrap_or(u64::MAX))
      .map_err(vm_error)
  }

  async fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> VmResult<Self::Cursor> {
    self
      .execute_sql(sql, arg_li)
      .map(PlCursor::from_outcome)
      .map_err(vm_error)
  }

  async fn close_cursor(&mut self, _cursor: Self::Cursor) -> VmResult<()> {
    Ok(())
  }

  async fn eval_host_op(&mut self, op: &HostOp, arg_li: &[OwnedDatum]) -> VmResult<OwnedDatum> {
    self.eval_host_op(op, arg_li).map_err(vm_error)
  }

  async fn push_savepoint(&mut self) -> VmResult<()> {
    self.push_sp().map_err(vm_error)
  }

  async fn release_savepoint(&mut self) -> VmResult<()> {
    self.release_sp().map_err(vm_error)
  }

  async fn rollback_savepoint(&mut self) -> VmResult<()> {
    self.rollback_sp().map_err(vm_error)
  }

  fn savepoint_depth(&self) -> usize {
    usize::try_from(self.savepoint_depth_cnt()).unwrap_or(usize::MAX)
  }

  async fn commit(&mut self) -> VmResult<()> {
    self.commit_txn().map_err(vm_error)
  }

  async fn rollback(&mut self) -> VmResult<()> {
    self.rollback_txn().map_err(vm_error)
  }

  async fn emit_notice(&mut self, diagnostic: Diagnostic) -> VmResult<()> {
    let level = anydb_plpgsql::notice_level(diagnostic.sqlstate.to_string().as_str());
    self
      .notice_li
      .push((level, diagnostic.message.as_str().to_owned()));
    Ok(())
  }

  async fn checkpoint(&mut self) -> VmResult<()> {
    Ok(())
  }
}

impl PlSessionHost {
  pub(crate) fn prepare_sql(&mut self, sql: &str) -> PlResult<u32> {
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

  fn check_plan_table_priv(&self, plan: &PlanIr) -> PlResult<()> {
    if self.role_ctx.is_superuser || !self.table_acl.strict {
      return Ok(());
    }
    for node in PlanIr::as_ref(plan).node_li {
      match node {
        PlanNode::Scan(scan) => self.check_table_id_priv(scan.table_id, PRIV_SELECT)?,
        PlanNode::IndexScan(scan) => self.check_table_id_priv(scan.table_id, PRIV_SELECT)?,
        PlanNode::Insert(insert) => {
          let mut req = PRIV_INSERT;
          if let Some(oc) = insert.on_conflict.as_ref() {
            match oc.action {
              ConflictAction::Update { .. } => req |= PRIV_SELECT | PRIV_UPDATE,
              ConflictAction::Select { lock_mode, .. } => {
                req |= PRIV_SELECT;
                if lock_mode.is_some() {
                  req |= PRIV_UPDATE;
                }
              }
              ConflictAction::Nothing => {}
            }
          }
          if !insert.returning_li.is_empty() {
            req |= PRIV_SELECT;
          }
          self.check_table_id_priv(insert.table_id, req)?;
        }
        PlanNode::Update(update) => {
          let mut req = PRIV_UPDATE;
          if update.filter.is_some() || !update.returning_li.is_empty() {
            req |= PRIV_SELECT;
          }
          self.check_table_id_priv(update.table_id, req)?;
        }
        PlanNode::Delete(delete) => {
          let mut req = PRIV_DELETE;
          if delete.filter.is_some() || !delete.returning_li.is_empty() {
            req |= PRIV_SELECT;
          }
          self.check_table_id_priv(delete.table_id, req)?;
        }
        PlanNode::Copy(copy) => {
          if let Some(table_id) = copy.table_id {
            let req = if copy.from_stdin {
              PRIV_INSERT
            } else {
              PRIV_SELECT
            };
            self.check_table_id_priv(table_id, req)?;
          }
        }
        PlanNode::Merge(merge) => {
          self.check_table_id_priv(
            merge.table_id,
            PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE,
          )?;
        }
        _ => {}
      }
    }
    Ok(())
  }

  fn check_table_id_priv(&self, table_id: TableId, required: u16) -> PlResult<()> {
    if required == 0 || self.transition_table_id_set.contains(&table_id) {
      return Ok(());
    }
    let Some(snap) = self.catalog.table_by_id(table_id) else {
      return Ok(());
    };
    if self.table_acl.effective_role_set.contains(&snap.meta.owner) {
      return Ok(());
    }
    let granted = self
      .table_acl
      .grant_map
      .get(&table_id)
      .copied()
      .unwrap_or(0);
    if (granted & required) == required {
      return Ok(());
    }
    Err(PlError::raise(
      "42501",
      format!("permission denied for table {}", snap.meta.name.as_str()),
    ))
  }

  pub(crate) fn execute(&mut self, plan_id: u32, param_li: &[OwnedDatum]) -> PlResult<SqlOutcome> {
    let Some(plan) = self.plan_li.get(plan_id as usize).cloned() else {
      return Err(PlError::raise("XX000", "unknown PL/pgSQL prepared plan"));
    };
    self.check_plan_table_priv(&plan)?;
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
      let mut evaluated_sub = HashSet::default();
      if dml_id_li.is_empty() {
        slot.subquery_li = self.eval_subquery_li(&plan_ref, &slot)?;
      } else {
        self.eval_ready_subquery_li(&plan_ref, &mut slot, &mut evaluated_sub, &dml_id_li)?;
        for (idx, &cte_plan) in dml_id_li.iter().enumerate() {
          let (_, row_li) = self.eval_node(&plan_ref, cte_plan, &slot)?;
          if let Some(frame) = self.cte_stack.last_mut() {
            frame.insert(cte_plan, row_li);
          }
          self.eval_ready_subquery_li(
            &plan_ref,
            &mut slot,
            &mut evaluated_sub,
            &dml_id_li[idx + 1..],
          )?;
        }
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

  pub(crate) fn execute_sql(&mut self, sql: &str, param_li: &[OwnedDatum]) -> PlResult<SqlOutcome> {
    if is_pl_utility_ddl(sql) {
      self.pending_ddl_li.push(sql.to_owned());
      self.undo_li.push(PlUndo::Ddl);
      return Ok(SqlOutcome::tagged("DO"));
    }
    let plan = self.prepare_sql(sql)?;
    self.execute(plan, param_li)
  }

  pub(crate) fn eval_expr(&mut self, sql: &str, param_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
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

  pub(crate) fn eval_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> PlResult<OwnedDatum> {
    match op {
      HostOp::Sql(sql) => self.eval_expr(sql.as_str(), arg_li),
      HostOp::Like {
        case_insensitive,
        negated,
      } => eval_like(*case_insensitive, *negated, arg_li),
      HostOp::Concat => eval_concat(arg_li),
      HostOp::Format => eval_format(arg_li),
      HostOp::CollectionGet => eval_array_get(arg_li),
      HostOp::CollectionSet => eval_array_set(arg_li),
      HostOp::RecordGet(field) => {
        if let Some(OwnedDatum::Bool(true)) = arg_li.first() {
          Ok(arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null))
        } else {
          Err(PlError::raise(
            "42703",
            format!("record variable is not assigned: {field}"),
          ))
        }
      }
      _ => Err(PlError::raise(
        "XX000",
        format!("unsupported host operation: {op:?}"),
      )),
    }
  }

  pub(crate) fn push_sp(&mut self) -> PlResult<()> {
    self.savepoint_li.push(self.undo_li.len());
    Ok(())
  }

  pub(crate) fn release_sp(&mut self) -> PlResult<()> {
    let _ = self.savepoint_li.pop();
    Ok(())
  }

  pub(crate) fn rollback_sp(&mut self) -> PlResult<()> {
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

  pub(crate) fn savepoint_depth_cnt(&self) -> u32 {
    u32::try_from(self.savepoint_li.len()).unwrap_or(u32::MAX)
  }

  pub(crate) fn commit_txn(&mut self) -> PlResult<()> {
    self.txn_commit = true;
    self.txn_rollback = false;
    self.savepoint_li.clear();
    self.undo_li.clear();
    Ok(())
  }

  pub(crate) fn rollback_txn(&mut self) -> PlResult<()> {
    self.txn_rollback = true;
    self.txn_commit = false;
    while !self.savepoint_li.is_empty() {
      self.rollback_sp()?;
    }
    self.savepoint_li.push(0);
    self.rollback_sp()?;
    Ok(())
  }
}

/// Expands the `%` placeholders of one runtime `RAISE` format.
fn eval_format(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let template = match arg_li.first() {
    Some(OwnedDatum::Text(text)) => text.as_str().to_owned(),
    _ => String::from("raised condition"),
  };
  let value_li = arg_li.get(1..).unwrap_or(&[]);
  let mut out = String::new();
  let mut rest = template.as_str();
  let mut index = 0usize;
  while let Some(position) = rest.find('%') {
    out.push_str(&rest[..position]);
    let tail = &rest[position + 1..];
    if let Some(tail) = tail.strip_prefix('%') {
      out.push('%');
      rest = tail;
    } else if let Some(value) = value_li.get(index) {
      if value.is_null() {
        out.push_str("<NULL>");
      } else {
        out.push_str(&anydb_plpgsql::format_datum(value));
      }
      index += 1;
      rest = tail;
    } else {
      out.push('%');
      rest = tail;
    }
  }
  out.push_str(rest);
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

/// Upper bound on one PL/pgSQL array subscript.
const ARRAY_ELEM_CAP: usize = 1_048_576;

/// Reads one one-based array element, returning `NULL` outside the bounds.
fn eval_array_get(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  if arg_li.len() == 1 {
    return match array {
      OwnedDatum::Null => Ok(OwnedDatum::Int4(0)),
      OwnedDatum::Array(array) => Ok(OwnedDatum::Int4(
        i32::try_from(array.as_ref().len()).unwrap_or(i32::MAX),
      )),
      _ => Err(PlError::raise(
        "42804",
        "cannot iterate over non-array value",
      )),
    };
  }
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if array.is_null() || index.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Array(array) = array else {
    return Err(PlError::raise(
      "42804",
      "cannot subscript a non-array value",
    ));
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(PlError::raise(
      "42804",
      "array subscript must be an integer",
    ));
  };
  if position < 1 {
    return Ok(OwnedDatum::Null);
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Ok(OwnedDatum::Null);
  };
  Ok(
    array
      .as_ref()
      .get_owned(position)
      .unwrap_or(OwnedDatum::Null),
  )
}

/// Rebuilds one array with a single element replaced, extending with `NULL`s.
fn eval_array_set(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let array = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let index = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  let value = arg_li.get(2).cloned().unwrap_or(OwnedDatum::Null);
  let (mut item_li, elem_ty) = match &array {
    OwnedDatum::Null => (Vec::new(), value.sql_type().unwrap_or(SqlType::Text)),
    OwnedDatum::Array(array) => {
      let reader = array.as_ref();
      let item_li = (0..reader.len())
        .map(|idx| reader.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect();
      (item_li, reader.elem_type())
    }
    _ => {
      return Err(PlError::raise(
        "42804",
        "cannot subscript a non-array value",
      ));
    }
  };
  let Some(position) = scalar_i64(&index) else {
    return Err(PlError::raise(
      "42804",
      "array subscript must be an integer",
    ));
  };
  if position < 1 {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  }
  let Ok(position) = usize::try_from(position - 1) else {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  };
  if position >= ARRAY_ELEM_CAP {
    return Err(PlError::raise("2202E", "array subscript out of range"));
  }
  if item_li.len() <= position {
    item_li.resize(position + 1, OwnedDatum::Null);
  }
  item_li[position] = value;
  SqlArray::from_owned_slice(elem_ty, &item_li)
    .map(OwnedDatum::Array)
    .map_err(|_| PlError::raise("42804", "cannot build array value"))
}

/// Converts one integer datum into an `i64` subscript.
fn scalar_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int8(inner) => Some(*inner),
    OwnedDatum::Uint1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint8(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Int128(inner) => i64::try_from(inner.get()).ok(),
    OwnedDatum::Uint128(inner) => i64::try_from(inner.get()).ok(),
    _ => None,
  }
}

fn eval_concat(arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let left = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let right = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if left.is_null() || right.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let array = matches!(left, OwnedDatum::Array(_)) || matches!(right, OwnedDatum::Array(_));
  let text = matches!(left, OwnedDatum::Text(_)) || matches!(right, OwnedDatum::Text(_));
  if array || !text {
    return Err(PlError::raise("42804", "cannot concatenate these types"));
  }
  let mut out = anydb_plpgsql::format_datum(&left);
  out.push_str(&anydb_plpgsql::format_datum(&right));
  Ok(OwnedDatum::Text(LocalHipStr::from(out)))
}

fn eval_like(case_insensitive: bool, negated: bool, arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
  let value = arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
  let pattern = arg_li.get(1).cloned().unwrap_or(OwnedDatum::Null);
  if value.is_null() || pattern.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let text = anydb_plpgsql::format_datum(&value);
  let pattern = anydb_plpgsql::format_datum(&pattern);
  Ok(OwnedDatum::Bool(
    anydb_plpgsql::like(&text, &pattern, case_insensitive) != negated,
  ))
}

fn vm_error(error: PlError) -> anydb_sql_vm::Error {
  match error {
    PlError::SequenceRefill => Error::raised(Diagnostic::new("25P04", "sequence refill required")),
    other => Error::raised(other.to_diag()),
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
