//! View target resolution and prepared `SELECT` describe probes.

use super::*;

/// Shared inputs of one view target lookup.
pub(super) struct ViewResolveCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) auth: &'a SessionIdentity,
  pub(super) guc: &'a HashMap<String, String>,
}

impl<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ViewResolveCtx<'a, B, P> {
  pub(super) fn new(
    engine: &'a EngineCtx<B, P>,
    catalog: &'a EmbedCatalog,
    auth: &'a SessionIdentity,
    guc: &'a HashMap<String, String>,
  ) -> Self {
    Self {
      engine,
      catalog,
      auth,
      guc,
    }
  }
}

/// Builds a binder-compatible `SELECT` probe for a prepared DML statement on a view.
pub(crate) fn view_dml_describe_sql<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  catalog: &EmbedCatalog,
  auth: &SessionIdentity,
  guc: &HashMap<String, String>,
  sql: &str,
) -> Option<(String, bool)> {
  let parsed = anydb_pg_parser::parse(sql).ok()?;
  let &stmt_id = parsed
    .stmt_li
    .first()
    .filter(|_| parsed.stmt_li.len() == 1)?;
  let (event, relation, alias, returning_li, where_clause) = match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => (
      Event::Insert,
      insert.relation,
      insert.alias.as_ref(),
      insert.returning_li,
      None,
    ),
    Stmt::Update(update) => (
      Event::Update,
      update.relation,
      update.alias.as_ref(),
      update.returning_li,
      update.where_clause,
    ),
    Stmt::Delete(delete) => (
      Event::Delete,
      delete.relation,
      delete.alias.as_ref(),
      delete.returning_li,
      delete.where_clause,
    ),
    _ => return None,
  };
  let resolve_ctx = ViewResolveCtx::new(engine, catalog, auth, guc);
  let view = resolve_view_target(&resolve_ctx, &parsed.arena, relation, alias)?;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  #[cfg(feature = "cron")]
  let cron_delete = event == Event::Delete && view.entry_meta.view_id == CRON_RUN_DETAILS_VIEW_ID;
  #[cfg(not(feature = "cron"))]
  let cron_delete = false;
  let rel_id = view_trigger_rel_id(org_id, db_id, view.entry_meta.view_id);
  let has_instead = engine
    .tier2
    .trigger_set(rel_id)
    .is_some_and(|set| set.mask().has(Timing::InsteadOf, Level::Row, event));
  if !cron_delete && !has_instead {
    return None;
  }
  let has_returning = !returning_li.is_empty();
  let select_list = if has_returning {
    parsed
      .arena
      .list_slice(returning_li)
      .iter()
      .map(|&id| parsed.arena.node(id).span().slice(sql))
      .collect::<Vec<_>>()
      .join(", ")
  } else {
    String::from("NULL::bigint")
  };
  let target = format!(
    "{}.{}",
    anydb_gen::quote_ident::<PgDialect>(&view.schema_name),
    anydb_gen::quote_ident::<PgDialect>(view.entry_meta.name.as_str())
  );
  let alias_part = alias.map_or_else(String::new, |alias| {
    format!(
      " AS {}",
      anydb_gen::quote_ident::<PgDialect>(alias.name.as_str())
    )
  });
  let where_part = where_clause.map_or_else(String::new, |where_id| {
    format!(" WHERE {}", parsed.expr(where_id).span().slice(sql))
  });
  Some((
    format!("SELECT {select_list} FROM {target}{alias_part}{where_part}"),
    has_returning,
  ))
}

/// Resolves one view target through the binder namespace rules.
pub(crate) fn resolve_view_target<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  resolve_ctx: &ViewResolveCtx<'_, B, P>,
  arena: &AstArena<'_>,
  relation: NodeList,
  alias: Option<&Alias<'_>>,
) -> Option<ResolvedView> {
  let engine = resolve_ctx.engine;
  let catalog = resolve_ctx.catalog;
  let auth = resolve_ctx.auth;
  let guc = resolve_ctx.guc;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let search_li = effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  let bind_ctx = BindContext::new(
    org_id,
    db_id,
    auth.db_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz);
  let target = resolve_relation_target(catalog, bind_ctx, arena, relation).ok()?;
  if target.kind != ResolvedRelationKind::View {
    return None;
  }
  let view_id = target.view_id?;
  let schema_name = catalog
    .schema_by_id(target.schema_id)?
    .name
    .as_str()
    .to_owned();
  let entry = {
    let dir = engine.catalog.dir.borrow();
    dir
      .view_in(org_id, db_id, target.schema_id, &target.name)
      .cloned()
  }
  .or_else(|| {
    cron_view_entries()
      .into_iter()
      .chain(mail_view_entries())
      .find(|entry| entry.meta.view_id == view_id)
  })?;
  if entry.materialized {
    return None;
  }
  let meta = view_table_meta(&entry, org_id, db_id, RoleId::new(auth.principal_id.get()));
  let query_sql = entry.query_sql.trim().trim_end_matches(';').trim();
  let from_sql = if query_sql.is_empty() || entry.meta.col_li.is_empty() {
    format!(
      "{}.{}",
      anydb_gen::quote_ident::<PgDialect>(&schema_name),
      anydb_gen::quote_ident::<PgDialect>(entry.meta.name.as_str())
    )
  } else {
    // Read rows through the view definition so the internal row fetch does
    // not impose SELECT on every view column.
    let alias_name = alias.map_or_else(|| entry.meta.name.as_str(), |alias| alias.name.as_str());
    let col_sql = entry
      .meta
      .col_li
      .iter()
      .map(|col| anydb_gen::quote_ident::<PgDialect>(col.name.as_str()))
      .collect::<Vec<_>>()
      .join(", ");
    format!(
      "({query_sql}) AS {}({col_sql})",
      anydb_gen::quote_ident::<PgDialect>(alias_name)
    )
  };
  Some(ResolvedView {
    entry_meta: entry.meta.clone(),
    meta,
    from_sql,
    #[cfg(feature = "cron")]
    query_sql: query_sql.to_owned(),
    schema_name,
  })
}

/// Resolved view metadata paired with its SQL target text.
pub(super) struct ResolvedView {
  pub(super) entry_meta: ViewMeta,
  pub(super) meta: TableMeta,
  pub(super) from_sql: String,
  #[cfg(feature = "cron")]
  pub(super) query_sql: String,
  pub(super) schema_name: String,
}

/// Builds a view-shaped table descriptor for row-expression binding.
fn view_table_meta(
  entry: &ViewEntry,
  org_id: OrgId,
  db_id: DatabaseId,
  owner: RoleId,
) -> TableMeta {
  let column_li = entry
    .meta
    .col_li
    .iter()
    .enumerate()
    .map(|(idx, col)| {
      let ty = if col.sql_type == SqlType::Unknown {
        SqlType::Text
      } else {
        col.sql_type
      };
      ColumnMeta::new(
        ColId::new(u32::try_from(idx + 1).unwrap_or(u32::MAX)),
        col.name.as_str(),
        ty,
      )
    })
    .collect();
  TableMeta {
    org_id,
    db_id,
    schema_id: entry.meta.schema_id,
    table_id: TableId::new(u64::from(entry.meta.view_id)),
    name: entry.meta.name.clone(),
    pg_oid: 0,
    phys_table_id: i64::from(entry.meta.view_id),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner,
  }
}
