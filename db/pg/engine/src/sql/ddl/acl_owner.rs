//! `GRANT` / `REVOKE` DDL dispatch and shared identity helpers, plus the
//! re-exports of role-wide `REASSIGN OWNED` / `DROP OWNED` helpers.

use anydb_base::EngineKind;
use anydb_kv::KvClient;
use anydb_parser::{GrantFamily, GrantObject, GrantStmt};
use anydb_tenant::RoleMember;

pub(super) use super::acl_owned::{exec_drop_owned, exec_reassign_owned};
use super::{
  acl_object::{caller_effective_role_id_li, exec_non_routine_object_grant},
  context::{DdlCtx, node_id_part_li},
  database_role::require_tenant_admin,
  db_clone::{resolve_database_id, resolve_role_by_name},
  default_acl::mark_db_acl_strict,
  parse_util::node_name,
  prelude::*,
  routine::parse_drop_func_sig,
};
use crate::{
  engine::{
    ObjAclKind, ObjAclTarget, PRIV_DB_ALL, PRIV_DB_CONNECT, PRIV_DB_CREATE, PRIV_DB_TEMP,
    PRIV_SEQ_ALL, PRIV_SEQ_SELECT, PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE,
    PUBLIC_ROLE_ID, TableAclDelta, TableAclUpdate,
  },
  tier2::{PRIV_EXECUTE, apply_execute_delta, require_routine_owner},
};

/// Default `USAGE` privilege bit granted to `PUBLIC` for user-defined types.
pub(super) const PRIV_TYPE_USAGE_DEFAULT: u16 = PRIV_TYPE_USAGE;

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
    exec_database_grant(ctx, grant, &role_li).await?;
    return Ok(tag);
  }

  let grantee_id_li = resolve_grant_target_li_roles(engine, auth, &role_li, budget).await?;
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
    mark_db_acl_strict(engine, auth.tenant_id, auth.db_id, budget).await?;
    for sig_text in &routine_sig_li {
      let owner = engine
        .tier2
        .routine_owner_of(auth.tenant_id, auth.db_id, sig_text);
      require_routine_owner(engine, auth, sig_text, owner, budget).await?;
    }
    let delta_li = build_acl_delta_li(&grantee_id_li, auth.role_id, PRIV_EXECUTE, grant, true);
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
  exec_non_routine_object_grant(ctx, grant, &grantee_id_li, &priv_li).await?;
  engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
  Ok(tag)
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

/// Resolves grantee role names (including `PUBLIC`) into `RoleId` values.
pub(super) async fn resolve_grant_target_li_roles<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  role_li: &[String],
  budget: TimeoutBudget,
) -> PgResult<Vec<RoleId>> {
  let mut grantee_id_li = Vec::with_capacity(role_li.len());
  for grantee in role_li {
    if grantee.eq_ignore_ascii_case("public") {
      grantee_id_li.push(PUBLIC_ROLE_ID);
    } else {
      let role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
      grantee_id_li.push(role.role_id);
    }
  }
  Ok(grantee_id_li)
}

pub(super) fn collect_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

/// Builds per-grantee `TableAclDelta` entries preserving `WITH GRANT OPTION`,
/// `REVOKE GRANT OPTION FOR`, `grantor`, and owner wildcard revocation.
pub(super) fn build_acl_delta_li(
  grantee_id_li: &[RoleId],
  grantor: RoleId,
  priv_bits: u16,
  grant: &GrantStmt,
  match_any_grantor: bool,
) -> Vec<TableAclDelta> {
  grantee_id_li
    .iter()
    .map(|&role_id| {
      if !grant.revoke {
        TableAclDelta {
          role_id,
          grantor,
          grant_bits: priv_bits,
          grant_option_bits: if grant.grant_option { priv_bits } else { 0 },
          revoke_bits: 0,
          revoke_grant_option_bits: 0,
          match_any_grantor: false,
        }
      } else if grant.grant_option {
        TableAclDelta {
          role_id,
          grantor,
          grant_bits: 0,
          grant_option_bits: 0,
          revoke_bits: 0,
          revoke_grant_option_bits: priv_bits,
          match_any_grantor,
        }
      } else {
        TableAclDelta {
          role_id,
          grantor,
          grant_bits: 0,
          grant_option_bits: 0,
          revoke_bits: priv_bits,
          revoke_grant_option_bits: priv_bits,
          match_any_grantor,
        }
      }
    })
    .collect()
}

/// Executes `GRANT`/`REVOKE ... ON DATABASE ...` with persisted multi-database
/// `ObjAclKind::Database` ACLs plus legacy `allowed_db_id` compatibility.
async fn exec_database_grant<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  grant: &GrantStmt,
  role_li: &[String],
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  let priv_li = collect_name_li(arena, grant.privilege_li);
  let priv_bits = parse_db_priv_bits(&priv_li)?;
  let obj_li = collect_name_li(arena, grant.object_li);
  let grantee_id_li = resolve_grant_target_li_roles(engine, auth, role_li, budget).await?;
  let caller_role_li = caller_effective_role_id_li(engine, auth, budget).await;

  for db_name in &obj_li {
    let db_id = resolve_database_id(engine, auth.tenant_id, db_name, budget)
      .await?
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{db_name}\" does not exist"),
        )
      })?;
    let db_owner = engine
      .catalog
      .dir
      .borrow()
      .database_meta(auth.tenant_id, db_id)
      .map_or(RoleId::new(0), |meta| meta.owner_role_id);
    let is_admin_or_owner = auth.is_superuser
      || auth.scope != RoleScope::DatabaseScoped
      || caller_role_li.contains(&db_owner);
    if !is_admin_or_owner {
      let acl = engine.catalog.acl.borrow();
      let grant_opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
        acc
          | acl.obj_grant_option_bits(
            auth.tenant_id,
            db_id,
            ObjAclKind::Database,
            db_id.get(),
            rid,
          )
      });
      let granted_any = grant.revoke
        && acl
          .obj_acl_grant_li(auth.tenant_id, db_id, ObjAclKind::Database, db_id.get())
          .iter()
          .any(|item| caller_role_li.contains(&item.grantor) && (item.bits & priv_bits) != 0);
      let ok = if grant.revoke {
        (grant_opt & priv_bits) != 0 || granted_any
      } else {
        (grant_opt & priv_bits) == priv_bits
      };
      if !ok {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied for database \"{db_name}\""),
        ));
      }
    }
    mark_db_acl_strict(engine, auth.tenant_id, db_id, budget).await?;
    if priv_bits != 0 && !grantee_id_li.is_empty() {
      let delta_li = build_acl_delta_li(
        &grantee_id_li,
        auth.role_id,
        priv_bits,
        grant,
        is_admin_or_owner,
      );
      let target = ObjAclTarget {
        tenant_id: auth.tenant_id,
        db_id,
        kind: ObjAclKind::Database,
        obj_id: db_id.get(),
      };
      let merged_li = catalog_store::persist_obj_acl(
        &engine.catalog.kv,
        target,
        TableAclUpdate::DeltaList(delta_li),
        false,
        budget,
      )
      .await
      .map_err(engine_diag)?;
      engine
        .catalog
        .acl
        .borrow_mut()
        .set_obj_acl(target, &merged_li, !merged_li.is_empty());
    }
    if (priv_bits & PRIV_DB_CONNECT) != 0 && !(grant.revoke && grant.grant_option) {
      for grantee in role_li {
        if grantee.eq_ignore_ascii_case("public") {
          continue;
        }
        let mut role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
        if role.scope == RoleScope::ClusterSuperuser {
          continue;
        }
        let next = if grant.revoke {
          if role.allowed_db_id == Some(db_id) {
            None
          } else {
            role.allowed_db_id
          }
        } else if role.allowed_db_id.is_none() {
          Some(db_id)
        } else {
          role.allowed_db_id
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
    engine.bump_catalog_epoch(auth.tenant_id, db_id, None);
  }
  engine.invalidate_tenant_cache(auth.tenant_id);
  Ok(())
}

fn parse_db_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_DB_ALL),
    "create" => Some(PRIV_DB_CREATE),
    "temp" | "temporary" => Some(PRIV_DB_TEMP),
    "connect" => Some(PRIV_DB_CONNECT),
    _ => None,
  })
}

pub(super) fn parse_seq_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_SEQ_ALL),
    "usage" => Some(PRIV_SEQ_USAGE),
    "select" => Some(PRIV_SEQ_SELECT),
    "update" => Some(PRIV_SEQ_UPDATE),
    _ => None,
  })
}

pub(super) fn parse_type_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  parse_priv_bitmap(priv_li, |name| match name {
    "all" | "all privileges" => Some(PRIV_TYPE_ALL),
    "usage" => Some(PRIV_TYPE_USAGE),
    _ => None,
  })
}

pub(super) fn parse_priv_bitmap(priv_li: &[String], map: fn(&str) -> Option<u16>) -> PgResult<u16> {
  let mut bits = 0_u16;
  for name in priv_li {
    let lower = name.to_ascii_lowercase();
    let Some(bit) = map(lower.as_str()) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("unrecognized privilege type \"{name}\""),
      ));
    };
    bits |= bit;
  }
  Ok(bits)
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
