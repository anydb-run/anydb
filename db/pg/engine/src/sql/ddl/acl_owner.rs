//! `GRANT` / `REVOKE` DDL dispatch and shared identity helpers, plus the
//! re-exports of role-wide `REASSIGN OWNED` / `DROP OWNED` helpers.

use anydb_base::{DatabaseId, EngineKind, TableId, TenantId};
use anydb_kv::KvClient;
use anydb_parser::{GrantFamily, GrantObject, GrantStmt};
use anydb_tenant::RoleMember;

pub(super) use super::acl_owned::{exec_drop_owned, exec_reassign_owned};
use super::{
  acl_owner_to::require_object_owner,
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  database_role::require_tenant_admin,
  db_clone::{resolve_database_id, resolve_role_by_name},
  default_acl::{mark_db_acl_strict, parse_table_priv_bits},
  parse_util::node_name,
  prelude::*,
  routine::parse_drop_func_sig,
};
use crate::{
  engine::{PUBLIC_ROLE_ID, PgAclState, TableAclDelta, TableAclGrant, TableAclUpdate},
  tier2::{PRIV_EXECUTE, apply_execute_delta, require_routine_owner},
};

/// Executes `GRANT` or `REVOKE` statements for role memberships, database
/// `CONNECT` scope, schemas, tables, sequences, and routines.
pub(super) async fn exec_grant_stmt<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> PgResult<&'static str> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li: _,
    budget,
    temp_owner: _,
  } = *ctx;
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
      // Membership in a cluster superuser role is itself a cluster privilege,
      // so a tenant administrator may never hand it out.
      if target.scope == RoleScope::ClusterSuperuser && !auth.is_superuser {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied to grant role \"{granted_name}\""),
        ));
      }
      for member_name in &role_li {
        if member_name.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut member = resolve_role_by_name(engine, auth.tenant_id, member_name, budget).await?;
        if grant.revoke {
          engine
            .revoke_role_member(auth.tenant_id, target.role_id, member.role_id, budget)
            .await
            .map_err(engine_diag)?;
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
            .map_err(engine_diag)?;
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
              .map_err(engine_diag)?;
          }
        }
      }
    }
    return Ok(tag);
  }

  if grant.object == Some(GrantObject::Database) {
    let obj_li = collect_name_li(arena, grant.object_li);
    for db_name in &obj_li {
      let db_id = resolve_database_id(engine, auth.tenant_id, db_name, budget)
        .await?
        .ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_UNDEFINED_DATABASE,
            format!("database \"{db_name}\" does not exist"),
          )
        })?;
      require_database_grantor(engine, auth, db_id, db_name)?;
      mark_db_acl_strict(engine, auth.tenant_id, db_id, budget).await?;
      for grantee in &role_li {
        if grantee.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
        if role.scope == RoleScope::ClusterSuperuser {
          continue;
        }
        // The role row stores one database boundary, so a multi-database
        // grant keeps the last validated database. A revocation only clears
        // the boundary when it names the database the role currently holds;
        // revoking another database must never wipe an unrelated grant.
        let next = if grant.revoke {
          if role.allowed_db_id == Some(db_id) {
            None
          } else {
            role.allowed_db_id
          }
        } else {
          Some(db_id)
        };
        if role.allowed_db_id != next {
          role.allowed_db_id = next;
          engine
            .alter_role_budget(&role, budget)
            .await
            .map_err(engine_diag)?;
        }
      }
    }
    return Ok(tag);
  }

  validate_object_grant(ctx, grant).await?;
  mark_db_acl_strict(engine, auth.tenant_id, auth.db_id, budget).await?;
  let mut grantee_id_li = Vec::with_capacity(role_li.len());
  for grantee in &role_li {
    if grantee.eq_ignore_ascii_case("public") {
      grantee_id_li.push(PUBLIC_ROLE_ID);
    } else {
      let role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
      grantee_id_li.push(role.role_id);
    }
  }

  let priv_li = collect_name_li(arena, grant.privilege_li);
  let routine_sig_li = resolve_grant_target_routine_li(ctx, grant)?;
  if !routine_sig_li.is_empty() {
    let execute = !priv_li.is_empty()
      && priv_li.iter().all(|token| {
        token.eq_ignore_ascii_case("execute")
          || token.eq_ignore_ascii_case("all")
          || token.eq_ignore_ascii_case("all privileges")
      });
    if !execute {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "invalid privilege type for function",
      ));
    }
    for sig_text in &routine_sig_li {
      let owner = engine
        .tier2
        .routine_owner_of(auth.tenant_id, auth.db_id, sig_text);
      require_routine_owner(engine, auth, sig_text, owner, budget).await?;
    }
    let delta_li: Vec<TableAclDelta> = grantee_id_li
      .iter()
      .map(|&role_id| TableAclDelta {
        role_id,
        grant_bits: if grant.revoke { 0 } else { PRIV_EXECUTE },
        revoke_bits: if grant.revoke { PRIV_EXECUTE } else { 0 },
      })
      .collect();
    for sig_text in &routine_sig_li {
      apply_execute_delta(
        engine,
        auth.tenant_id,
        auth.db_id,
        sig_text,
        delta_li.clone(),
        budget,
      )
      .await?;
    }
  }
  let target_table_li = resolve_grant_target_table_li(ctx, grant);
  if !target_table_li.is_empty() {
    let priv_bits = parse_table_priv_bits(&priv_li)?;
    if priv_bits != 0 {
      for table_id in target_table_li {
        // One table ACL record holds every grantee, so the whole statement
        // commits as a single CAS instead of one read-modify-write per grantee.
        // The delta composes with the latest committed bitmap, so a concurrent
        // statement of another session or node never overwrites this one.
        let delta_li = grantee_id_li
          .iter()
          .map(|&role_id| TableAclDelta {
            role_id,
            grant_bits: if grant.revoke { 0 } else { priv_bits },
            revoke_bits: if grant.revoke { priv_bits } else { 0 },
          })
          .collect();
        let merged_li = catalog_store::persist_table_acl(
          &engine.catalog.kv,
          auth.tenant_id,
          auth.db_id,
          table_id,
          TableAclUpdate::DeltaList(delta_li),
          budget,
        )
        .await
        .map_err(engine_diag)?;
        let mut acl = engine.catalog.acl.borrow_mut();
        sync_table_acl(&mut acl, auth.tenant_id, auth.db_id, table_id, &merged_li);
      }
    }
  }
  engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
  Ok(tag)
}

/// Rewrites the local ACL cache of one table to the committed record.
///
/// The committed bitmap is authoritative: a grantee removed by a concurrent
/// statement on another core disappears locally, and every surviving grantee
/// keeps exactly the bits the record stores.
fn sync_table_acl(
  acl: &mut PgAclState,
  tenant_id: TenantId,
  db_id: DatabaseId,
  table_id: TableId,
  merged_li: &[TableAclGrant],
) {
  for (role_id, _) in acl.table_acl_entry_li(tenant_id, db_id, table_id) {
    if merged_li.iter().all(|grant| grant.role_id != role_id) {
      acl.revoke_table_priv(tenant_id, db_id, table_id, role_id, u16::MAX);
    }
  }
  for grant in merged_li {
    let local_bits = acl.table_priv_bits(tenant_id, db_id, table_id, grant.role_id);
    let missing = grant.bits & !local_bits;
    let stale = local_bits & !grant.bits;
    if missing != 0 {
      acl.grant_table_priv(tenant_id, db_id, table_id, grant.role_id, missing);
    }
    if stale != 0 {
      acl.revoke_table_priv(tenant_id, db_id, table_id, grant.role_id, stale);
    }
  }
}

/// Resolves the routine signatures named by `GRANT`/`REVOKE ... ON FUNCTION`.
///
/// An unqualified overload set that cannot be ranked is rejected with `42725`
/// instead of granting an arbitrary candidate.
fn resolve_grant_target_routine_li<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> PgResult<Vec<String>> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    ..
  } = *ctx;
  if grant.object == Some(GrantObject::Generic)
    && matches!(
      grant.all_in_schema,
      Some(GrantFamily::Function | GrantFamily::Routine)
    )
  {
    let mut out = Vec::new();
    for schema_name in collect_name_li(arena, grant.object_li) {
      let schema_id = engine
        .catalog
        .dir
        .borrow()
        .schema(auth.tenant_id, auth.db_id, &schema_name)
        .map(|schema| schema.schema_id);
      let Some(schema_id) = schema_id else {
        continue;
      };
      out.extend(
        engine
          .tier2
          .routine_meta_li_for_schema(auth.tenant_id, auth.db_id, schema_id)
          .into_iter()
          .map(|(sig_text, ..)| sig_text),
      );
    }
    return Ok(out);
  }
  if grant.object != Some(GrantObject::Function) {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for &id in arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(arena, id);
    let name = part_li.last().map(String::as_str).unwrap_or_default();
    let raw = match arena.node(id) {
      Node::Name { span, .. } => span.slice(sql),
      _ => name,
    };
    let arg_sig = parse_drop_func_sig(engine, auth, search_li, raw)?;
    let schema = part_li
      .len()
      .checked_sub(2)
      .map(|idx| part_li[idx].as_str());
    out.extend(
      engine
        .tier2
        .matching_function_sig_li(auth.tenant_id, auth.db_id, schema, name, arg_sig.as_deref())
        .map_err(|err| pg_error("42725", err))?,
    );
  }
  Ok(out)
}

fn resolve_grant_target_table_li<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> Vec<TableId> {
  let DdlCtx {
    engine,
    auth,
    arena,
    search_li,
    ..
  } = *ctx;
  if matches!(grant.object, Some(GrantObject::Generic))
    && grant.all_in_schema == Some(GrantFamily::Table)
  {
    let obj_li = collect_name_li(arena, grant.object_li);
    let dir = engine.catalog.dir.borrow();
    let mut table_id_li = Vec::new();
    for schema_name in &obj_li {
      if let Some(schema) = dir.schema(auth.tenant_id, auth.db_id, schema_name) {
        for (_, embed) in dir.table_li(auth.tenant_id, auth.db_id) {
          if embed.meta.schema_id == schema.schema_id {
            table_id_li.push(embed.meta.table_id);
          }
        }
      }
    }
    return table_id_li;
  }
  if matches!(grant.object, Some(GrantObject::Table))
    || (matches!(grant.object, Some(GrantObject::Generic)) && grant.all_in_schema.is_none())
  {
    let mut table_id_li = Vec::new();
    for id in arena.list_slice(grant.object_li) {
      let part_li = node_id_part_li(arena, *id);
      if let Some((schema_id, tname)) =
        resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
          engine
            .catalog
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, name)
            .is_some()
        })
        && let Some(embed) =
          engine
            .catalog
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, &tname)
      {
        table_id_li.push(embed.meta.table_id);
      }
    }
    return table_id_li;
  }
  Vec::new()
}

/// Requires a grantor to be a superuser, a tenant administrator or the owner of
/// the database named by `db_id`.
fn require_database_grantor<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  db_id: anydb_base::DatabaseId,
  db_name: &str,
) -> PgResult<()> {
  if auth.is_superuser || auth.scope != RoleScope::DatabaseScoped {
    return Ok(());
  }
  let owned = engine
    .catalog
    .dir
    .borrow()
    .database_meta(auth.tenant_id, db_id)
    .is_some_and(|meta| meta.owner_role_id == auth.role_id);
  if owned {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for database \"{db_name}\""),
  ))
}

/// Validates the target object and grantor privilege of an object-level grant.
async fn validate_object_grant<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let masked = super::role_sql::mask_sql_literals(sql);
  let name_li = collect_name_li(arena, grant.object_li);
  // `GRANT ... ON ALL TABLES/SEQUENCES/ROUTINES IN SCHEMA <schema>` carries
  // the schema name in `object_li`; the schema must exist and the grantor must
  // own it.
  if grant.object == Some(GrantObject::Generic) && super::role_sql::has_word_ci(&masked, "all") {
    for name in &name_li {
      let _ = require_schema_owner(engine, auth, name)?;
    }
    return Ok(());
  }
  for id in arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(arena, *id);
    let name = part_li.last().map(String::as_str).unwrap_or_default();
    match grant.object {
      Some(GrantObject::Table) => {
        let owner = resolve_object_schema(engine, auth, &part_li, search_li, |sid, tname| {
          engine
            .catalog
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, sid, tname)
            .is_some()
        })
        .and_then(|(sid, tname)| {
          engine
            .catalog
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, sid, &tname)
            .map(|embed| embed.meta.owner)
        });
        let Some(owner) = owner else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("relation \"{name}\" does not exist"),
          ));
        };
        if !auth.is_superuser && owner != auth.role_id {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            format!("must be owner of table {name}"),
          ));
        }
      }
      Some(GrantObject::Sequence) => {
        let schema_id = resolve_object_schema(engine, auth, &part_li, search_li, |sid, sname| {
          engine
            .catalog
            .dir
            .borrow()
            .sequence_in(auth.tenant_id, auth.db_id, sid, sname)
            .is_some()
        })
        .map(|(sid, _)| sid);
        let Some(schema_id) = schema_id else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("sequence \"{name}\" does not exist"),
          ));
        };
        require_schema_id_owner(engine, auth, schema_id, name)?;
      }
      Some(GrantObject::Schema) => {
        let _ = require_schema_owner(engine, auth, name)?;
      }
      Some(GrantObject::Type | GrantObject::Domain) => {
        let schema_id = resolve_object_schema(engine, auth, &part_li, search_li, |sid, ename| {
          engine
            .catalog
            .dir
            .borrow()
            .enum_in(auth.tenant_id, auth.db_id, sid, ename)
            .is_some()
        })
        .map(|(sid, _)| sid);
        let Some(schema_id) = schema_id else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
          ));
        };
        require_schema_id_owner(engine, auth, schema_id, name)?;
      }
      _ => {}
    }
    // Built-in function names have no routine catalog row, so a function
    // grant is accepted once the grantee roles themselves resolve.
  }
  let _ = budget;
  Ok(())
}

/// Requires `schema_name` to exist and be owned by the caller, returning its id.
fn require_schema_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_name: &str,
) -> PgResult<SchemaId> {
  let found = {
    let dir = engine.catalog.dir.borrow();
    dir
      .schema(auth.tenant_id, auth.db_id, schema_name)
      .map(|schema| (schema.schema_id, schema.owner_role_id))
  };
  let Some((schema_id, owner)) = found else {
    return Err(pg_error(
      "3F000",
      format!("schema \"{schema_name}\" does not exist"),
    ));
  };
  require_object_owner(auth, owner, schema_name)?;
  Ok(schema_id)
}

/// Requires the caller to own the schema that contains one object.
pub(super) fn require_schema_id_owner<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  schema_id: SchemaId,
  object_name: &str,
) -> PgResult<()> {
  let owner = engine
    .catalog
    .dir
    .borrow()
    .schema_by_id(auth.tenant_id, auth.db_id, schema_id)
    .map(|schema| schema.owner_role_id);
  let Some(owner) = owner else {
    return Err(pg_error(
      "3F000",
      format!("schema of object \"{object_name}\" does not exist"),
    ));
  };
  require_object_owner(auth, owner, object_name)
}

pub(super) fn parse_owner_to_role(sql: &str) -> Option<String> {
  let upper = super::role_sql::mask_sql_literals(sql).to_ascii_uppercase();
  let pos = find_kw_pos(&upper, "OWNER TO")?;
  let rest = sql[pos + "OWNER TO".len()..].trim();
  let ident = first_ident_token(rest);
  (!ident.is_empty()).then_some(ident)
}

pub(super) async fn resolve_owner_target<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  target: &str,
  budget: TimeoutBudget,
) -> PgResult<RoleId> {
  resolve_role_by_name_or_session(engine, auth, target, budget).await
}

pub(super) async fn resolve_role_by_name_or_session<B: KvClient>(
  engine: &EngineCtx<B>,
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

pub(super) fn find_kw_pos(upper: &str, pattern: &str) -> Option<usize> {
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
