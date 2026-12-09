//! Small bridges between the DML executor and the shared engine helpers.

use core::ops::Range;

use anydb_exec::unnest_item_li;

use super::*;

/// Evaluates one expression, reserving distributed sequence values on demand.
pub(super) async fn eval_expr_with_refill(
  engine: &EngineCtx,
  sequence: &Rc<RefCell<SequenceState>>,
  budget: TimeoutBudget,
  mut eval_fn: impl FnMut() -> Result<OwnedDatum, AnyDbExecError>,
) -> Result<OwnedDatum, AnyDbExecError> {
  sequence.borrow_mut().begin_eval();
  let outcome = loop {
    match eval_fn() {
      Ok(value) => break Ok(value),
      Err(AnyDbExecError::SequenceRefill) => {
        if let Err(err) = engine.refill_sequence_pending_for(sequence, budget).await {
          break Err(AnyDbExecError::SysView {
            sqlstate: "XX000",
            message: err.to_string(),
          });
        }
        // The retried expression replays the values already handed out, so
        // `nextval('s') + nextval('s')` consumes one fresh value per call.
        sequence.borrow_mut().reset_eval_cursor();
      }
      Err(err) => break Err(err),
    }
  };
  sequence.borrow_mut().finish_eval();
  outcome
}

/// Evaluates one `VALUES` source, expanding set-returning columns.
///
/// Scalar columns repeat across every expanded row while a set-returning
/// column spreads its elements and pads shorter columns with `NULL`.
pub(super) async fn value_row_li(
  ctx: &DmlExecCtx<'_>,
  source: (Range<u32>, u32),
) -> PgResult<Vec<DataRow>> {
  let DmlExecCtx {
    bridge,
    plan_ref,
    slot,
    sys_host,
    ..
  } = *ctx;
  let (source_li, row_len) = source;
  let expr_li = expr_ref_li(plan_ref, source_li)?;
  let width = row_len.max(1) as usize;
  let mut row_li = Vec::with_capacity(expr_li.len() / width);
  let mut scratch = EvalScratch::new(plan_ref);
  let env = EvalEnv {
    host: sys_host,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(bridge.stmt_now_micro),
    effect: sys_host.and_then(|host| host.effect()),
  };
  let subquery_li = subquery_value_li(ctx, &expr_li, None).await?;
  let mut value_slot = slot.clone();
  value_slot.subquery_li = subquery_li;
  for chunk in expr_li.chunks(width) {
    let mut column_li: Vec<InsertColumn> = Vec::with_capacity(chunk.len());
    let mut has_srf = false;
    let mut row_cnt = 0usize;
    for expr in chunk {
      let srf = match plan_ref.expr.node(*expr) {
        Some(ExprNode::FuncCall {
          id: FuncId::Unnest,
          arg_li,
        }) => plan_ref
          .expr
          .arg_slice(arg_li.clone())
          .and_then(|slice| slice.first().copied()),
        Some(ExprNode::FuncCall {
          id: FuncId::JsonbArrayElements | FuncId::JsonbArrayElementsText,
          ..
        }) => Some(*expr),
        _ => None,
      };
      if let Some(inner) = srf {
        has_srf = true;
        let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
          eval_expr_with_env(plan_ref, inner, &[], &value_slot, &mut scratch, env)
        })
        .await
        .map_err(exec_diag)?;
        let item_li = unnest_item_li(value);
        row_cnt = row_cnt.max(item_li.len());
        column_li.push(InsertColumn::Spread(item_li));
        continue;
      }
      let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
        eval_expr_with_env(plan_ref, *expr, &[], &value_slot, &mut scratch, env)
      })
      .await
      .map_err(exec_diag)?;
      column_li.push(InsertColumn::Scalar(value));
    }
    // A `VALUES` row without a set-returning column produces exactly one row;
    // an empty or NULL SRF expansion produces none.
    if !has_srf {
      row_cnt = 1;
    }
    for index in 0..row_cnt {
      row_li.push(
        column_li
          .iter()
          .map(|column| match column {
            InsertColumn::Scalar(value) => value.clone(),
            InsertColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          })
          .collect(),
      );
    }
  }
  Ok(row_li)
}

/// One `VALUES` column: repeated for every expanded row, or spread across them.
enum InsertColumn {
  Scalar(OwnedDatum),
  Spread(Vec<OwnedDatum>),
}

pub(super) fn store_lock_strength(strength: ParserLockStrength) -> StoreLockStrength {
  match strength {
    ParserLockStrength::Update | ParserLockStrength::NoKeyUpdate => StoreLockStrength::Update,
    ParserLockStrength::Share | ParserLockStrength::KeyShare => StoreLockStrength::Share,
  }
}

pub(super) fn check_abort(abort: &AbortToken) -> PgResult<()> {
  if abort.is_aborted() {
    Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"))
  } else {
    Ok(())
  }
}

pub(super) fn needs_pl_host(engine: &EngineCtx, table: &TableMeta) -> bool {
  engine.tier2.has_trigger(table.table_id.get())
}

pub(super) fn table_identity(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  table_id: TableId,
) -> Option<ColId> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .and_then(|table| table.identity_col)
}

pub(super) fn table_fk_li(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  table_id: TableId,
) -> Vec<ForeignKey> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|table| table.fk_li.clone())
    .unwrap_or_default()
}

pub(super) fn command_tag(prefix: &str, count: usize) -> String {
  let mut tag = String::with_capacity(prefix.len() + 8);
  tag.push_str(prefix);
  tag.push(' ');
  tag.push_str(Buffer::new().format(count));
  tag
}
