//! `REASSIGN OWNED` and `DROP OWNED` execution.

use anydb_base::EngineKind;
use anydb_kv::KvClient;

use super::{
  acl_owner::{find_kw_pos, first_ident_token, resolve_role_by_name_or_session},
  prelude::*,
  storage::drop_one_table_in,
};

/// Reassigns all schemas and tables owned by `old_role` in the current DB to `new_role`.
pub(super) async fn exec_reassign_owned<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (old_name_li, new_name) = parse_reassign_owned(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid REASSIGN OWNED BY syntax"))?;
  let mut old_id_li = Vec::with_capacity(old_name_li.len());
  for old_name in &old_name_li {
    let role_id = resolve_role_by_name_or_session(engine, auth, old_name, budget).await?;
    require_role_membership(engine, auth, role_id, old_name, budget).await?;
    old_id_li.push(role_id);
  }
  let new_owner = resolve_role_by_name_or_session(engine, auth, &new_name, budget).await?;
  require_role_membership(engine, auth, new_owner, &new_name, budget).await?;
  reassign_schema_and_table_li(engine, auth, &old_id_li, new_owner, budget).await
}

/// Drops objects owned by the named role(s) in the current database.
pub(super) async fn exec_drop_owned<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (old_name_li, cascade) = parse_drop_owned(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid DROP OWNED BY syntax"))?;
  let mut old_id_li = Vec::with_capacity(old_name_li.len());
  for name in &old_name_li {
    let role_id = resolve_role_by_name_or_session(engine, auth, name, budget).await?;
    require_role_membership(engine, auth, role_id, name, budget).await?;
    old_id_li.push(role_id);
  }
  drop_owned_table_li(engine, auth, &old_id_li, budget).await?;
  drop_owned_view_li(engine, auth, &old_id_li, cascade, budget).await?;
  drop_owned_sequence_li(engine, auth, &old_id_li, budget).await?;
  drop_owned_schema_li(engine, auth, &old_id_li, cascade, budget).await?;
  Ok(())
}

/// Requires a superuser, or membership in the named role, for a role-wide
/// `REASSIGN OWNED` / `DROP OWNED` operation.
async fn require_role_membership<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: RoleId,
  target_name: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if auth.is_superuser || auth.role_id == target {
    return Ok(());
  }
  let store = engine.tenant_store().map_err(store_diag)?;
  let member_li = store
    .list_role_member_li(auth.tenant_id, budget)
    .await
    .map_err(store_diag)?;
  let mut visited = HashSet::default();
  visited.insert(auth.role_id);
  let mut frontier = vec![auth.role_id];
  while let Some(current) = frontier.pop() {
    for member in &member_li {
      if member.engine == EngineKind::Pg
        && member.member_id == current
        && visited.insert(member.role_id)
      {
        if member.role_id == target {
          return Ok(());
        }
        frontier.push(member.role_id);
      }
    }
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied to reassign objects of role \"{target_name}\""),
  ))
}

async fn drop_owned_table_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let drop_target_li: Vec<(SchemaId, String)> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, embed)| old_id_li.contains(&embed.meta.owner))
      .map(|(name, embed)| (embed.meta.schema_id, name.to_owned()))
      .collect()
  };
  for (schema_id, table_name) in drop_target_li {
    // Detach children before their parent so no dangling partition route
    // survives the drop.
    let mut child_route_li = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, &table_name);
    while let Some(route) = stack.pop() {
      if engine
        .tier2
        .is_partitioned(auth.tenant_id, auth.db_id, &route.child_name)
      {
        stack.extend(engine.tier2.partition_child_li(
          auth.tenant_id,
          auth.db_id,
          &route.child_name,
        ));
      }
      child_route_li.push(route);
    }
    for route in child_route_li {
      let child = {
        engine
          .catalog
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, TableId::new(route.table_id))
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()))
      };
      if let Some((child_schema, child_name)) = child {
        let _ = drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await?;
    engine
      .tier2
      .drop_partition_scheme(auth.tenant_id, auth.db_id, &table_name);
    engine
      .tier2
      .detach_partition_child_parent(auth.tenant_id, auth.db_id, &table_name);
  }
  Ok(())
}

async fn drop_owned_view_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let owned_schema_li: Vec<SchemaId> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .schema_li(auth.tenant_id, auth.db_id)
      .filter(|schema| old_id_li.contains(&schema.owner_role_id))
      .map(|schema| schema.schema_id)
      .collect()
  };
  if owned_schema_li.is_empty() {
    return Ok(());
  }
  let view_li: Vec<(SchemaId, u32, String)> = engine
    .catalog
    .dir
    .borrow()
    .view_li(auth.tenant_id, auth.db_id)
    .filter(|entry| owned_schema_li.contains(&entry.meta.schema_id))
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.view_id,
        entry.meta.name.to_string(),
      )
    })
    .collect();
  if !cascade && !view_li.is_empty() {
    return Err(pg_error(
      "2BP01",
      "cannot drop owned objects because other objects depend on them",
    ));
  }
  for (schema_id, view_id, view_name) in view_li {
    catalog_store::delete_view_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      view_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .drop_view_in(auth.tenant_id, auth.db_id, schema_id, &view_name);
  }
  Ok(())
}

async fn drop_owned_sequence_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  budget: TimeoutBudget,
) -> PgResult<()> {
  let owned_schema_li: Vec<SchemaId> = {
    let dir = engine.catalog.dir.borrow();
    dir
      .schema_li(auth.tenant_id, auth.db_id)
      .filter(|schema| old_id_li.contains(&schema.owner_role_id))
      .map(|schema| schema.schema_id)
      .collect()
  };
  let seq_li: Vec<(SchemaId, u32, String)> = engine
    .catalog
    .dir
    .borrow()
    .sequence_li(auth.tenant_id, auth.db_id)
    .filter(|entry| owned_schema_li.contains(&entry.meta.schema_id))
    .map(|entry| {
      (
        entry.meta.schema_id,
        entry.meta.pg_oid.get(),
        entry.meta.name.to_string(),
      )
    })
    .collect();
  for (schema_id, pg_oid, seq_name) in seq_li {
    catalog_store::delete_sequence_row(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      pg_oid,
      budget,
    )
    .await
    .map_err(store_diag)?;
    engine.catalog.dir.borrow_mut().drop_sequence_in(
      auth.tenant_id,
      auth.db_id,
      schema_id,
      &seq_name,
    );
  }
  Ok(())
}

async fn drop_owned_schema_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  cascade: bool,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(auth.tenant_id, auth.db_id)
    .filter(|schema| old_id_li.contains(&schema.owner_role_id) && schema.name.as_str() != "public")
    .cloned()
    .collect();
  for schema in schema_li {
    let empty = {
      let dir = engine.catalog.dir.borrow();
      !dir
        .table_li(auth.tenant_id, auth.db_id)
        .any(|(_, embed)| embed.meta.schema_id == schema.schema_id)
        && !dir
          .view_li(auth.tenant_id, auth.db_id)
          .any(|entry| entry.meta.schema_id == schema.schema_id)
        && !dir
          .sequence_li(auth.tenant_id, auth.db_id)
          .any(|entry| entry.meta.schema_id == schema.schema_id)
    };
    if !empty {
      if !cascade {
        return Err(pg_error(
          "2BP01",
          format!(
            "cannot drop schema \"{}\" because other objects depend on it",
            schema.name
          ),
        ));
      }
      continue;
    }
    engine
      .catalog
      .kv
      .delete_schema(auth.tenant_id, auth.db_id, schema.schema_id, budget)
      .await
      .map_err(store_diag)?;
    engine
      .tier2
      .drop_schema_routine_li(auth.tenant_id, auth.db_id, schema.schema_id);
    engine
      .catalog
      .dir
      .borrow_mut()
      .drop_schema(auth.tenant_id, auth.db_id, schema.name.as_str());
  }
  Ok(())
}

async fn reassign_schema_and_table_li<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  old_id_li: &[RoleId],
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(auth.tenant_id, auth.db_id)
    .filter(|schema| old_id_li.contains(&schema.owner_role_id))
    .cloned()
    .collect();
  for mut schema in schema_li {
    schema.owner_role_id = new_owner;
    catalog_store::persist_schema_row(&engine.catalog.kv, auth.tenant_id, &schema, budget)
      .await
      .map_err(store_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_schema(auth.tenant_id, schema);
  }
  let table_li: Vec<EmbedTable> = engine
    .catalog
    .dir
    .borrow()
    .table_li(auth.tenant_id, auth.db_id)
    .filter(|(_, embed)| old_id_li.contains(&embed.meta.owner))
    .map(|(_, embed)| embed.clone())
    .collect();
  for mut embed in table_li {
    embed.meta.owner = new_owner;
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    let part_entry =
      engine
        .tier2
        .part_snapshot_for_table(auth.tenant_id, auth.db_id, embed.meta.table_id.get());
    engine
      .persist_table_meta_with_part(
        auth.tenant_id,
        auth.db_id,
        &embed.meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
    if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
      auth.tenant_id,
      auth.db_id,
      embed.meta.schema_id,
      embed.meta.name.as_str(),
    ) {
      slot.meta = embed.meta;
    }
  }
  Ok(())
}
fn parse_reassign_owned(sql: &str) -> Option<(Vec<String>, String)> {
  let masked = super::role_sql::mask_sql_literals(sql);
  let by_pos = find_kw_pos(&masked.to_ascii_uppercase(), "OWNED BY")?;
  // Keep both slices untrimmed so byte offsets stay aligned.
  let after_by = &sql[by_pos + "OWNED BY".len()..];
  let after_masked = &masked[by_pos + "OWNED BY".len()..];
  let to_pos = find_kw_pos(&after_masked.to_ascii_uppercase(), "TO")?;
  let old_li = split_role_name_li(after_by[..to_pos].trim());
  let new_role = first_ident_token(after_by[to_pos + 2..].trim());
  if old_li.is_empty() || new_role.is_empty() {
    return None;
  }
  Some((old_li, new_role))
}

fn parse_drop_owned(sql: &str) -> Option<(Vec<String>, bool)> {
  let masked = super::role_sql::mask_sql_literals(sql);
  let upper = masked.to_ascii_uppercase();
  let by_pos = find_kw_pos(&upper, "OWNED BY")?;
  let mut rest = sql[by_pos + "OWNED BY".len()..]
    .trim()
    .trim_end_matches(';')
    .trim();
  let rest_upper = masked[by_pos + "OWNED BY".len()..]
    .trim()
    .trim_end_matches(';')
    .trim()
    .to_ascii_uppercase();
  let mut cascade = false;
  for (suffix, flag) in [(" CASCADE", true), (" RESTRICT", false)] {
    if rest_upper.ends_with(suffix) {
      rest = rest[..rest.len() - suffix.len()].trim();
      cascade = flag;
      break;
    }
  }
  let role_name_li = split_role_name_li(rest);
  (!role_name_li.is_empty()).then_some((role_name_li, cascade))
}

fn split_role_name_li(raw: &str) -> Vec<String> {
  split_top_level(raw, ',')
    .into_iter()
    .map(clean_ident)
    .filter(|name| !name.is_empty())
    .collect()
}
