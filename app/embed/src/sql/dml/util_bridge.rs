//! Small bridges between the DML executor and the shared engine helpers.

use super::*;

/// Evaluates one expression, reserving distributed sequence values on demand.
pub(super) async fn eval_expr_with_refill(
  engine: &EngineCtx,
  budget: TimeoutBudget,
  mut eval_fn: impl FnMut() -> Result<OwnedDatum, AnyDbExecError>,
) -> Result<OwnedDatum, AnyDbExecError> {
  engine.sequence.borrow_mut().begin_eval();
  let outcome = loop {
    match eval_fn() {
      Ok(value) => break Ok(value),
      Err(AnyDbExecError::SequenceRefill) => {
        if let Err(err) = engine.refill_sequence_pending(budget).await {
          break Err(AnyDbExecError::SysView {
            sqlstate: "XX000",
            message: err.to_string(),
          });
        }
        // The retried expression replays the values already handed out, so
        // `nextval('s') + nextval('s')` consumes one fresh value per call.
        engine.sequence.borrow_mut().reset_eval_cursor();
      }
      Err(err) => break Err(err),
    }
  };
  engine.sequence.borrow_mut().finish_eval();
  outcome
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
