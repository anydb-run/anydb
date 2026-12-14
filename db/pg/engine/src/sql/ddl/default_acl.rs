//! `ALTER DEFAULT PRIVILEGES`, DB strict-ACL marking, role default GUC
//! persistence, and operator-class validation.

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_tenant::TenantRole;

use super::{
  acl_owner::{find_kw_pos, first_ident_token, parse_seq_priv_bits, resolve_owner_target},
  db_clone::resolve_role_by_name,
  prelude::*,
};
use crate::{
  auth::role_member_pair_li,
  engine::{
    DefaultAclKey, DefaultAclPayload, PRIV_ALL_TABLE, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES,
    PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, PUBLIC_ROLE_ID, RoleDefaultPayload,
  },
};

/// Inputs for persisting or clearing one `ALTER ROLE ... SET role` default.
pub(super) struct RoleDefaultSyncReq<'a> {
  pub role: &'a TenantRole,
  pub db_id: Option<DatabaseId>,
  pub target_role: &'a str,
}

/// Persists `ALTER DEFAULT PRIVILEGES ... GRANT|REVOKE ... ON TABLES|SEQUENCES|ROUTINES`.
pub(super) async fn exec_alter_default_priv<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let Some(parsed) = parse_alter_default_priv(sql) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "unrecognized ALTER DEFAULT PRIVILEGES syntax",
    ));
  };
  let owner_id = match parsed.owner_name {
    Some(name) => resolve_owner_target(engine, auth, &name, budget).await?,
    None => auth.role_id,
  };
  let schema_id = match &parsed.schema_name {
    Some(name) => {
      let found = engine
        .catalog
        .dir
        .borrow()
        .schema(auth.tenant_id, auth.db_id, name)
        .map(|schema| (schema.schema_id, schema.owner_role_id));
      let Some((schema_id, owner)) = found else {
        return Err(pg_error(
          "3F000",
          format!("schema \"{name}\" does not exist"),
        ));
      };
      if !auth.is_superuser && owner != auth.role_id {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of schema {name}"),
        ));
      }
      schema_id
    }
    None => DEFAULT_SCHEMA_ID,
  };
  let mut grantee_id_li = Vec::with_capacity(parsed.grantee_li.len());
  for grantee in &parsed.grantee_li {
    if grantee.eq_ignore_ascii_case("public") {
      grantee_id_li.push(PUBLIC_ROLE_ID);
    } else {
      let role = resolve_role_by_name(engine, auth.tenant_id, grantee, budget).await?;
      grantee_id_li.push(role.role_id);
    }
  }
  mark_db_acl_strict(engine, auth.tenant_id, auth.db_id, budget).await?;
  let bits = match parsed.obj_kind {
    0 => parse_table_priv_bits(&parsed.priv_li)?,
    1 => parse_seq_priv_bits(&parsed.priv_li)?,
    _ => PRIV_ALL_TABLE,
  };
  for grantee_id in grantee_id_li {
    let key = DefaultAclKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      owner_id,
      schema_id,
      obj_kind: parsed.obj_kind,
      grantee_id,
    };
    let existing = engine.catalog.acl.borrow().default_priv_bits(key);
    let next_bits = if parsed.revoke {
      existing & !bits
    } else {
      existing | bits
    };
    let payload = DefaultAclPayload {
      owner_id,
      schema_id,
      obj_kind: parsed.obj_kind,
      grantee_id,
      bits: next_bits,
    };
    catalog_store::persist_default_acl(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      &payload,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    if parsed.revoke {
      engine
        .catalog
        .acl
        .borrow_mut()
        .revoke_default_priv(key, bits);
    } else {
      engine
        .catalog
        .acl
        .borrow_mut()
        .grant_default_priv(key, bits);
    }
  }
  engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
  Ok(())
}

/// Persists or clears a role's startup `SET role` target under tenant scope.
pub(super) async fn sync_role_default_guc<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  req: RoleDefaultSyncReq<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let RoleDefaultSyncReq {
    role,
    db_id,
    target_role,
  } = req;
  if target_role.eq_ignore_ascii_case("none") || target_role.eq_ignore_ascii_case("default") {
    catalog_store::persist_role_default_role(
      &engine.catalog.kv,
      auth.tenant_id,
      role.role_id,
      db_id,
      None,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine
      .catalog
      .acl
      .borrow_mut()
      .clear_role_default_role(auth.tenant_id, role.role_id, db_id);
  } else {
    let target = resolve_role_by_name(engine, auth.tenant_id, target_role, budget).await?;
    if !auth.is_superuser {
      if target.scope == RoleScope::ClusterSuperuser {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied to set role \"{target_role}\""),
        ));
      }
      let snapshot = engine
        .tenant_snapshot(auth.tenant_id, budget)
        .await
        .map_err(engine_diag)?;
      let member_li = role_member_pair_li(&snapshot);
      if !anydb_plan::resolve_role_member(member_li, role.name.as_str(), target.name.as_str()) {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied to set role \"{target_role}\""),
        ));
      }
    }
    if let Some(allowed) = target.allowed_db_id
      && let Some(scope_db) = db_id
      && allowed != scope_db
      && target.scope != RoleScope::ClusterSuperuser
    {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("cannot set role \"{target_role}\" in this database"),
      ));
    }
    let entry = RoleDefaultPayload {
      role_id: role.role_id,
      db_id,
      target_role_id: target.role_id,
      target_name: target.name.to_string(),
    };
    catalog_store::persist_role_default_role(
      &engine.catalog.kv,
      auth.tenant_id,
      role.role_id,
      db_id,
      Some(&entry),
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine.catalog.acl.borrow_mut().set_role_default_role(
      auth.tenant_id,
      role.role_id,
      db_id,
      target.role_id,
      target.name,
    );
  }
  engine.bump_catalog_epoch(auth.tenant_id, auth.db_id, None);
  Ok(())
}

/// Enables persisted strict ACL enforcement for `(tenant_id, db_id)`.
pub(super) async fn mark_db_acl_strict<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if engine
    .catalog
    .acl
    .borrow()
    .is_db_acl_strict(tenant_id, db_id)
  {
    return Ok(());
  }
  catalog_store::persist_db_acl_strict(&engine.catalog.kv, tenant_id, db_id, budget)
    .await
    .map_err(engine_diag)?;
  engine
    .catalog
    .acl
    .borrow_mut()
    .mark_db_strict(tenant_id, db_id);
  engine.bump_catalog_epoch(tenant_id, db_id, None);
  Ok(())
}

/// Maps one privilege name list onto a table privilege bitmap.
///
/// An unknown name is a syntax error instead of a silently dropped grant, so a
/// typo can never look like a successful `GRANT`.
pub(super) fn parse_table_priv_bits(priv_li: &[String]) -> PgResult<u16> {
  let mut bits = 0_u16;
  for name in priv_li {
    let lower = name.to_ascii_lowercase();
    let bit = match lower.as_str() {
      "all" | "all privileges" => PRIV_ALL_TABLE,
      "select" => PRIV_SELECT,
      "insert" => PRIV_INSERT,
      "update" => PRIV_UPDATE,
      "delete" => PRIV_DELETE,
      "truncate" => PRIV_TRUNCATE,
      "references" => PRIV_REFERENCES,
      "trigger" => PRIV_TRIGGER,
      _ => {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          format!("unrecognized privilege type \"{name}\""),
        ));
      }
    };
    bits |= bit;
  }
  Ok(bits)
}

struct ParsedDefaultPriv {
  owner_name: Option<String>,
  schema_name: Option<String>,
  revoke: bool,
  priv_li: Vec<String>,
  obj_kind: u8,
  grantee_li: Vec<String>,
}

fn parse_alter_default_priv(sql: &str) -> Option<ParsedDefaultPriv> {
  let upper = super::role_sql::mask_sql_literals(sql).to_ascii_uppercase();
  let owner_name = find_kw_pos(&upper, "FOR ROLE")
    .map(|pos| first_ident_token(&sql[pos + "FOR ROLE".len()..]))
    .filter(|s| !s.is_empty());
  let schema_name = find_kw_pos(&upper, "IN SCHEMA")
    .map(|pos| first_ident_token(&sql[pos + "IN SCHEMA".len()..]))
    .filter(|s| !s.is_empty());
  let (revoke, action_end) = if let Some(pos) = find_kw_pos(&upper, "GRANT") {
    (false, pos + "GRANT".len())
  } else {
    let pos = find_kw_pos(&upper, "REVOKE")?;
    (true, pos + "REVOKE".len())
  };
  let on_pos = find_kw_pos(&upper[action_end..], "ON")? + action_end;
  let priv_li: Vec<String> = sql[action_end..on_pos]
    .split(',')
    .map(|s| s.trim().to_ascii_lowercase())
    .filter(|s| !s.is_empty())
    .collect();
  let after_on = &sql[on_pos + "ON".len()..];
  let after_on_upper = &upper[on_pos + "ON".len()..];
  let obj_word = first_ident_token(after_on);
  let obj_kind = if obj_word.eq_ignore_ascii_case("tables") {
    0
  } else if obj_word.eq_ignore_ascii_case("sequences") {
    1
  } else if obj_word.eq_ignore_ascii_case("functions") || obj_word.eq_ignore_ascii_case("routines")
  {
    2
  } else {
    return None;
  };
  let target_kw = if revoke { "FROM" } else { "TO" };
  let role_pos = find_kw_pos(after_on_upper, target_kw)? + target_kw.len();
  let grantee_li: Vec<String> = after_on[role_pos..]
    .split(',')
    .map(first_ident_token)
    .filter(|s| !s.is_empty())
    .collect();
  // A missing privilege or grantee list is incomplete SQL, not an empty grant.
  if priv_li.is_empty() || grantee_li.is_empty() {
    return None;
  }
  Some(ParsedDefaultPriv {
    owner_name,
    schema_name,
    revoke,
    priv_li,
    obj_kind,
    grantee_li,
  })
}

/// Validates the schema-qualified name of `CREATE OPERATOR CLASS`.
pub(super) fn validate_operator_class<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  sql: &str,
) -> PgResult<()> {
  let masked = super::role_sql::mask_sql_literals(sql);
  let Some(pos) = super::role_sql::find_word_ci(&masked, "class") else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE OPERATOR CLASS requires a class name",
    ));
  };
  let rest = sql
    .get(pos + "class".len()..)
    .unwrap_or_default()
    .trim_start();
  let qualified = first_ident_token(rest);
  if qualified.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE OPERATOR CLASS requires a class name",
    ));
  }
  let schema_name = qualified
    .rsplit_once('.')
    .map_or("public", |(schema, _)| schema);
  let owner = engine
    .catalog
    .dir
    .borrow()
    .schema(auth.tenant_id, auth.db_id, schema_name)
    .map(|schema| schema.owner_role_id);
  let Some(owner) = owner else {
    return Err(pg_error(
      "3F000",
      format!("schema \"{schema_name}\" does not exist"),
    ));
  };
  if !auth.is_superuser && owner != auth.role_id {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of schema {schema_name}"),
    ));
  }
  Ok(())
}
