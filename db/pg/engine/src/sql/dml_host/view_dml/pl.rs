//! View `INSTEAD OF` DML invoked inside PL/pgSQL.

use super::{
  resolve::{ResolvedView, ViewResolveCtx, resolve_view_target},
  *,
};

/// Handles view `INSTEAD OF` DML invoked inside PL/pgSQL.
pub(crate) async fn try_exec_pl_view_dml<'a, B, P>(
  host: &'a mut EmbedRoutineHost<B, P>,
  bridge: &'a BridgeCtx<'a, B, P>,
  catalog: &'a Rc<EmbedCatalog>,
  sql: &'a str,
  param_li: &'a [OwnedDatum],
) -> PgResult<Option<SqlOutcome>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  let Ok(parsed) = anydb_pg_parser::parse(sql) else {
    return Ok(None);
  };
  let Some(&stmt_id) = parsed.stmt_li.first().filter(|_| parsed.stmt_li.len() == 1) else {
    return Ok(None);
  };
  let (event, relation, alias, returning_li) = match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => (
      Event::Insert,
      insert.relation,
      insert.alias.as_ref(),
      insert.returning_li,
    ),
    Stmt::Update(update) => (
      Event::Update,
      update.relation,
      update.alias.as_ref(),
      update.returning_li,
    ),
    Stmt::Delete(delete) => (
      Event::Delete,
      delete.relation,
      delete.alias.as_ref(),
      delete.returning_li,
    ),
    _ => return Ok(None),
  };
  let resolve_ctx = ViewResolveCtx::new(bridge.engine, catalog, bridge.auth, bridge.guc);
  let Some(view) = resolve_view_target(&resolve_ctx, &parsed.arena, relation, alias) else {
    return Ok(None);
  };
  let ResolvedView {
    entry_meta,
    meta,
    from_sql,
    ..
  } = view;
  let org_id = OrgId::new(bridge.auth.tenant_id.get());
  let db_id = DatabaseId::new(bridge.auth.db_id.get());
  let rel_id = view_trigger_rel_id(org_id, db_id, entry_meta.view_id);
  let Some(trigger_set) = bridge.engine.tier2.trigger_set(rel_id) else {
    return Ok(None);
  };
  if !trigger_set.mask().has(Timing::InsteadOf, Level::Row, event) {
    return Ok(None);
  }
  let required = view_required_priv(&parsed, stmt_id, &meta, event);
  let priv_req = ObjPrivReq {
    kind: ObjAclKind::View,
    obj_id: u64::from(entry_meta.view_id),
    schema_id: entry_meta.schema_id,
    required,
    name: entry_meta.name.as_str(),
    kind_label: "view",
  };
  check_obj_priv(
    bridge.engine,
    bridge.auth,
    Some(catalog.as_ref()),
    &priv_req,
    u32::try_from(bridge.backend_pid)
      .ok()
      .filter(|pid| *pid != 0),
  )?;
  let returning = ReturningPlan::new(&parsed, &meta, returning_li);
  let mut rows: Vec<DataRow> = Vec::new();
  let mut affected = 0usize;
  {
    let mut write_ctx = ViewWriteCtx {
      bridge,
      catalog,
      meta: &meta,
      relation_sql: &from_sql,
      parsed: &parsed,
      sql,
      trigger_set: &trigger_set,
      host,
      returning: &returning,
      out_rows: &mut rows,
      affected: &mut affected,
      budget: bridge.budget,
      abort: bridge.abort,
    };
    match parsed.stmt(stmt_id) {
      Stmt::Insert(insert) => view_insert(&mut write_ctx, insert).await?,
      Stmt::Update(update) => view_update(&mut write_ctx, update).await?,
      Stmt::Delete(delete) => view_delete(&mut write_ctx, delete).await?,
      _ => {}
    }
  }
  let _ = param_li;
  let tag = match event {
    Event::Insert => command_tag("INSERT 0", affected),
    Event::Update => command_tag("UPDATE", affected),
    Event::Delete => command_tag("DELETE", affected),
    _ => String::new(),
  };
  if returning.is_empty() {
    return Ok(Some(SqlOutcome::tagged(tag)));
  }
  let (name_li, ty_li, _) = returning.layout(&rows);
  let column_li = name_li
    .into_iter()
    .zip(ty_li)
    .map(|(name, ty)| ColumnDesc {
      name,
      type_oid: OidMap::oid(ty).get(),
    })
    .collect();
  Ok(Some(SqlOutcome {
    tag,
    column_li,
    row_li: rows,
  }))
}
