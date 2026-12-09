//! Distributed identity allocation used by `INSERT`.

use super::*;

/// Allocates one identity value from the shared watermark.
pub(super) async fn alloc_auto_id(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  col: ColId,
) -> PgResult<AutoIdAlloc> {
  let (key, kind) =
    auto_id_key_for_column(table, col).map_err(|err| pg_error("XX000", err.to_string()))?;
  // A serial column owns a PostgreSQL sequence. Both implicit allocation and
  // an explicit `nextval` reserve through the same distributed watermark, so
  // two nodes never hand out the same identifier. The watermark timestamp comes
  // from PD TSO rather than the local wall clock, so clock skew between nodes
  // cannot reorder allocation.
  let now_ms = Tso::new(bridge.engine.tso.tso().await.map_err(store_diag)?).physical_ms();
  let value = bridge
    .engine
    .auto_id
    .alloc_one_budget(key, kind, now_ms, bridge.budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  if let Some(meta) = table.column(col) {
    let seq_name = format!("{}_{}_seq", table.name.as_str(), meta.name.as_str());
    if bridge
      .engine
      .dir
      .borrow()
      .sequence_in(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        table.schema_id,
        &seq_name,
      )
      .is_some()
    {
      bridge.sequence.borrow_mut().setval_local(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        table.schema_id,
        &seq_name,
        value,
      );
      bridge.engine.sequence.borrow_mut().setval_local(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        table.schema_id,
        &seq_name,
        value,
      );
    }
  }
  Ok(AutoIdAlloc { key, kind, value })
}

pub(super) fn rollback_auto_id(engine: &EngineCtx, alloc: &AutoIdAlloc) -> bool {
  engine.auto_id.try_rollback_last(alloc.key, alloc.value)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct AutoIdAlloc {
  pub(super) key: AutoIdKey,
  pub(super) kind: AutoIdKind,
  pub(super) value: i64,
}

pub(super) fn value_of_kind(kind: AutoIdKind, value: i64) -> OwnedDatum {
  match kind {
    AutoIdKind::Int2 => match i16::try_from(value) {
      Ok(value) => OwnedDatum::Int2(value),
      Err(_) => OwnedDatum::Int8(value),
    },
    AutoIdKind::Int4 => match i32::try_from(value) {
      Ok(value) => OwnedDatum::Int4(value),
      Err(_) => OwnedDatum::Int8(value),
    },
    _ => OwnedDatum::Int8(value),
  }
}
