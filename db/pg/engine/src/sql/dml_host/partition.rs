//! Partition child enumeration and row routing for DML statements.

use anydb_kv::KvClient;

use super::*;

type TargetStoreSpec = (String, TableMeta, TableStore);

/// Every leaf store a statement may read or write, including partition children.
pub(super) fn collect_target_store_li<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  if bridge
    .engine
    .tier2
    .is_partitioned(table.tenant_id, table.db_id, table.name.as_str())
  {
    let mut out = Vec::new();
    let mut stack =
      bridge
        .engine
        .tier2
        .partition_child_li(table.tenant_id, table.db_id, table.name.as_str());
    let dir = bridge.engine.catalog.dir.borrow();
    while let Some(route) = stack.pop() {
      if bridge
        .engine
        .tier2
        .is_partitioned(table.tenant_id, table.db_id, &route.child_name)
      {
        stack.extend(bridge.engine.tier2.partition_child_li(
          table.tenant_id,
          table.db_id,
          &route.child_name,
        ));
        continue;
      }
      if let Some(child_embed) =
        dir.table(bridge.auth.tenant_id, bridge.auth.db_id, &route.child_name)
      {
        let store = TableStore::new(child_embed.meta.clone(), handle_col(&child_embed.meta))
          .map_err(store_error_diag)?;
        out.push((route.child_name, child_embed.meta.clone(), store));
      }
    }
    return Ok(out);
  }
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  Ok(vec![(table.name.as_str().to_owned(), table.clone(), store)])
}

/// Routes one row down to its leaf partition and returns that child's store.
pub(super) fn resolve_target_partition<B: KvClient>(
  bridge: &BridgeCtx<'_, B>,
  parent: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<(TableMeta, TableStore)> {
  let mut current_meta = parent.clone();
  // Each level addresses its own `ColId`s, so a deeper level routes with the
  // row remapped by column name instead of reusing the parent identifiers.
  let mut current_row = row.to_vec();
  loop {
    let key_col_li = bridge
      .engine
      .tier2
      .partition_key_col_li(
        current_meta.tenant_id,
        current_meta.db_id,
        current_meta.name.as_str(),
      )
      .unwrap_or_default();
    let mut tuple: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
    for cid in key_col_li {
      let val = col_value(&current_row, cid);
      // A NOT NULL partition key must report the column violation instead of
      // failing the route as a check violation. PostgreSQL reports `23502`
      // before it tries to place the row.
      if val.is_null()
        && let Some(column) = current_meta.column(cid)
        && column.not_null
      {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_NOT_NULL_VIOLATION,
            format!(
              "null value in column \"{}\" violates not-null constraint",
              column.name.as_str()
            ),
          )
          .with_table(current_meta.name.as_str())
          .with_column(column.name.as_str()),
        ));
      }
      let pv = datum_to_part_value(&val).ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "no partition of relation \"{}\" found for row",
            current_meta.name.as_str()
          ),
        )
      })?;
      tuple.push(pv);
    }
    let route = bridge
      .engine
      .tier2
      .route_partition_row(
        current_meta.tenant_id,
        current_meta.db_id,
        current_meta.name.as_str(),
        &[tuple],
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!(
            "partition directory for \"{}\" missing",
            current_meta.name.as_str()
          ),
        )
      })?
      .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err))?;
    let child_meta = bridge
      .engine
      .catalog
      .dir
      .borrow()
      .table(bridge.auth.tenant_id, bridge.auth.db_id, &route.child_name)
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("child partition \"{}\" does not exist", route.child_name),
        )
      })?;
    if bridge.engine.tier2.is_partitioned(
      child_meta.tenant_id,
      child_meta.db_id,
      child_meta.name.as_str(),
    ) {
      current_row = remap_row_if_needed(&current_meta, &child_meta, &current_row);
      current_meta = child_meta;
      continue;
    }
    let handle = handle_col(&child_meta);
    let child_store = TableStore::new(child_meta.clone(), handle).map_err(store_error_diag)?;
    return Ok((child_meta, child_store));
  }
}
