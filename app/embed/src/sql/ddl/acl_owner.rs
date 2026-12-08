//! `GRANT` / `REVOKE`, `OWNER TO`, `REASSIGN OWNED`, and `DROP OWNED` DDL handlers.

use anydb_base::EngineKind;
use anydb_parser::{GrantObject, GrantStmt};
use anydb_tenant::RoleMember;

use super::{
  database_role::require_tenant_admin, db_clone::resolve_role_by_name, parse_util::node_name,
  prelude::*, storage::drop_one_table_in,
};

/// Executes `GRANT` or `REVOKE` statements for role memberships, database
/// `CONNECT` scope, schemas, tables, sequences, and routines.
pub(super) async fn exec_grant_stmt(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  grant: &GrantStmt,
  budget: TimeoutBudget,
) -> PgResult<&'static str> {
  let tag = if grant.revoke { "REVOKE" } else { "GRANT" };
  let role_li = collect_name_li(arena, grant.role_li);

  if grant.object.is_none() {
    require_tenant_admin(
      auth,
      if grant.revoke {
        "revoke role"
      } else {
        "grant role"
      },
    )?;
    let granted_li = collect_name_li(arena, grant.privilege_li);
    for granted_name in &granted_li {
      if granted_name.eq_ignore_ascii_case("public") {
        continue;
      }
      let target = resolve_role_by_name(engine, auth.tenant_id, granted_name, budget).await?;
      for member_name in &role_li {
        if member_name.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut member = resolve_role_by_name(engine, auth.tenant_id, member_name, budget).await?;
        if grant.revoke {
          engine
            .revoke_role_member(auth.tenant_id, target.role_id, member.role_id, budget)
            .await
            .map_err(store_diag)?;
        } else {
          let edge = RoleMember {
            tenant_id: auth.tenant_id,
            engine: EngineKind::Pg,
            role_id: target.role_id,
            member_id: member.role_id,
            admin_option: grant.grant_option,
            inherit_option: true,
            set_option: true,
          };
          engine
            .grant_role_member(&edge, budget)
            .await
            .map_err(store_diag)?;
          // Propagate the granted role's database isolation boundary to new
          // non-superuser members so sub-roles created on control DBs connect
          // to their site database directly.
          if member.scope != RoleScope::ClusterSuperuser
            && target.allowed_db_id.is_some()
            && target.allowed_db_id != member.allowed_db_id
          {
            member.allowed_db_id = target.allowed_db_id;
            engine
              .alter_role_budget(&member, budget)
              .await
              .map_err(store_diag)?;
          }
        }
      }
    }
    return Ok(tag);
  }

  if grant.object == Some(GrantObject::Database) && !grant.revoke {
    let obj_li = collect_name_li(arena, grant.object_li);
    if let Some(db_name) = obj_li.last() {
      let db_id = engine
        .dir
        .borrow()
        .database(auth.tenant_id, db_name)
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_DATABASE,
            format!("database \"{db_name}\" does not exist"),
          )
        })?;
      for grantee in &role_li {
        if grantee.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
        if role.scope != RoleScope::ClusterSuperuser && role.allowed_db_id != Some(db_id) {
          role.allowed_db_id = Some(db_id);
          engine
            .alter_role_budget(&role, budget)
            .await
            .map_err(store_diag)?;
        }
      }
    }
    return Ok(tag);
  }

  for grantee in &role_li {
    if grantee.eq_ignore_ascii_case("public") {
      continue;
    }
    let _ = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
  }
  Ok(tag)
}

/// Transfers schema ownership on `ALTER SCHEMA <name> OWNER TO <role>`.
pub(super) async fn exec_alter_schema_owner(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let mut schema = engine
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, schema_name)
    .cloned()
    .ok_or_else(|| PgDiag::new("3F000", format!("schema \"{schema_name}\" does not exist")))?;
  if !auth.is_superuser && schema.owner_role_id != auth.role_id {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of schema {schema_name}"),
    ));
  }
  schema.owner_role_id = new_owner;
  catalog_store::persist_schema_row(&engine.catalog, auth.tenant_id, &schema, budget)
    .await
    .map_err(store_diag)?;
  engine
    .dir
    .borrow_mut()
    .insert_schema(auth.tenant_id, schema);
  Ok(())
}

/// Transfers table ownership on `ALTER TABLE <name> OWNER TO <role>`.
pub(super) async fn exec_alter_table_owner(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  table_name: &str,
  action_text: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(action_text) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  let Some(mut embed) = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, table_name)
    .cloned()
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("relation \"{table_name}\" does not exist"),
    ));
  };
  if !auth.is_superuser && embed.meta.owner != auth.role_id {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of table {table_name}"),
    ));
  }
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
  if let Some(slot) =
    engine
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, table_name)
  {
    slot.meta = embed.meta;
  }
  Ok(())
}

/// Validates and accepts `OWNER TO <role>` on views, materialized views, sequences,
/// functions, procedures, and aggregates (also updating materialized view backing tables).
pub(super) async fn exec_owner_to_validated(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  sql: &str,
  backing_table: Option<TableId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(new_owner_name) = parse_owner_to_role(sql) else {
    return Ok(());
  };
  let new_owner = resolve_owner_target(engine, auth, &new_owner_name, budget).await?;
  if let Some(table_id) = backing_table {
    let target = engine
      .dir
      .borrow()
      .table_by_id(auth.tenant_id, auth.db_id, table_id)
      .map(|e| (e.meta.schema_id, e.meta.name.as_str().to_owned()));
    if let Some((schema_id, table_name)) = target {
      let mut updated = engine
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
        .cloned();
      if let Some(embed) = updated.as_mut() {
        embed.meta.owner = new_owner;
        engine
          .persist_table_meta_with_part(auth.tenant_id, auth.db_id, &embed.meta, None, budget)
          .await
          .map_err(store_diag)?;
        if let Some(slot) =
          engine
            .dir
            .borrow_mut()
            .table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
        {
          slot.meta = embed.meta.clone();
        }
      }
    }
  }
  Ok(())
}

/// Reassigns all schemas and tables owned by `old_role` in the current DB to `new_role`.
pub(super) async fn exec_reassign_owned(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let (old_names, new_name) = parse_reassign_owned(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid REASSIGN OWNED BY syntax"))?;
  let new_owner = resolve_role_by_name_or_session(engine, auth, &new_name, budget).await?;
  let mut old_ids = Vec::with_capacity(old_names.len());
  for old_name in &old_names {
    old_ids.push(resolve_role_by_name_or_session(engine, auth, old_name, budget).await?);
  }
  reassign_schemas_and_tables(engine, auth, &old_ids, new_owner, budget).await
}

/// Drops objects owned by the named role(s) in the current database.
pub(super) async fn exec_drop_owned(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let old_names = parse_drop_owned(sql)
    .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid DROP OWNED BY syntax"))?;
  let mut old_ids = Vec::with_capacity(old_names.len());
  for name in &old_names {
    old_ids.push(resolve_role_by_name_or_session(engine, auth, name, budget).await?);
  }
  let drop_targets: Vec<(SchemaId, String)> = {
    let dir = engine.dir.borrow();
    dir
      .table_li(auth.tenant_id, auth.db_id)
      .filter(|(_, embed)| old_ids.contains(&embed.meta.owner))
      .map(|(name, embed)| (embed.meta.schema_id, name.to_owned()))
      .collect()
  };
  for (schema_id, table_name) in drop_targets {
    let _ = drop_one_table_in(engine, auth, schema_id, &table_name, budget).await?;
  }
  Ok(())
}

async fn reassign_schemas_and_tables(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  old_ids: &[RoleId],
  new_owner: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schemas: Vec<SchemaMeta> = engine
    .dir
    .borrow()
    .schema_li(auth.tenant_id, auth.db_id)
    .filter(|schema| old_ids.contains(&schema.owner_role_id))
    .cloned()
    .collect();
  for mut schema in schemas {
    schema.owner_role_id = new_owner;
    catalog_store::persist_schema_row(&engine.catalog, auth.tenant_id, &schema, budget)
      .await
      .map_err(store_diag)?;
    engine
      .dir
      .borrow_mut()
      .insert_schema(auth.tenant_id, schema);
  }
  let tables: Vec<EmbedTable> = engine
    .dir
    .borrow()
    .table_li(auth.tenant_id, auth.db_id)
    .filter(|(_, embed)| old_ids.contains(&embed.meta.owner))
    .map(|(_, embed)| embed.clone())
    .collect();
  for mut embed in tables {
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
    if let Some(slot) = engine.dir.borrow_mut().table_mut_in(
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

pub(super) fn parse_owner_to_role(sql: &str) -> Option<String> {
  let upper = sql.to_ascii_uppercase();
  let pos = find_kw_pos(&upper, "OWNER TO")?;
  let rest = sql[pos + "OWNER TO".len()..].trim();
  let ident = first_ident_token(rest);
  (!ident.is_empty()).then_some(ident)
}

pub(super) async fn resolve_owner_target(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<RoleId> {
  resolve_role_by_name_or_session(engine, auth, target, budget).await
}

async fn resolve_role_by_name_or_session(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<RoleId> {
  if target.eq_ignore_ascii_case("CURRENT_USER")
    || target.eq_ignore_ascii_case("CURRENT_ROLE")
    || target.eq_ignore_ascii_case("SESSION_USER")
  {
    return Ok(auth.role_id);
  }
  resolve_role_by_name(engine, auth.tenant_id, target, budget)
    .await
    .map(|role| role.role_id)
}

fn parse_reassign_owned(sql: &str) -> Option<(Vec<String>, String)> {
  let upper = sql.to_ascii_uppercase();
  let by_pos = find_kw_pos(&upper, "OWNED BY")?;
  let after_by = sql[by_pos + "OWNED BY".len()..].trim();
  let after_upper = after_by.to_ascii_uppercase();
  let to_pos = find_kw_pos(&after_upper, "TO")?;
  let old_li = split_role_list(&after_by[..to_pos]);
  let new_role = first_ident_token(after_by[to_pos + 2..].trim());
  if old_li.is_empty() || new_role.is_empty() {
    return None;
  }
  Some((old_li, new_role))
}

fn parse_drop_owned(sql: &str) -> Option<Vec<String>> {
  let upper = sql.to_ascii_uppercase();
  let by_pos = find_kw_pos(&upper, "OWNED BY")?;
  let mut rest = sql[by_pos + "OWNED BY".len()..]
    .trim()
    .trim_end_matches(';')
    .trim();
  let rest_upper = rest.to_ascii_uppercase();
  for suffix in [" CASCADE", " RESTRICT"] {
    if rest_upper.ends_with(suffix) {
      rest = rest[..rest.len() - suffix.len()].trim();
      break;
    }
  }
  let roles = split_role_list(rest);
  (!roles.is_empty()).then_some(roles)
}

fn split_role_list(raw: &str) -> Vec<String> {
  split_top_level(raw, ',')
    .into_iter()
    .map(clean_ident)
    .filter(|name| !name.is_empty())
    .collect()
}

pub(super) fn first_ident_token(raw: &str) -> String {
  let trimmed = raw.trim().trim_end_matches(';').trim();
  if let Some(stripped) = trimmed.strip_prefix('"') {
    let mut out = String::new();
    let mut chars = stripped.chars().peekable();
    while let Some(ch) = chars.next() {
      if ch == '"' {
        if chars.peek() == Some(&'"') {
          let _ = chars.next();
          out.push('"');
        } else {
          break;
        }
      } else {
        out.push(ch);
      }
    }
    return out;
  }
  let end = trimmed
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_' && *b != b'$')
    .unwrap_or(trimmed.len());
  trimmed[..end].to_ascii_lowercase()
}

fn find_kw_pos(upper: &str, pattern: &str) -> Option<usize> {
  let bytes = upper.as_bytes();
  let pat = pattern.as_bytes();
  if bytes.len() < pat.len() {
    return None;
  }
  for start in 0..=bytes.len() - pat.len() {
    if &bytes[start..start + pat.len()] != pat {
      continue;
    }
    let before_ok =
      start == 0 || !bytes[start - 1].is_ascii_alphanumeric() && bytes[start - 1] != b'_';
    let after_ok = bytes
      .get(start + pat.len())
      .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
    if before_ok && after_ok {
      return Some(start);
    }
  }
  None
}

fn collect_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}
