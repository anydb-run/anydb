//! `ALTER DEFAULT PRIVILEGES`, DB strict-ACL marking, role default GUC
//! persistence, and operator-class validation.

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::CatalogInvalidation;
use anydb_spi_kv::KvStore;

use super::{
  acl_owner::{parse_priv_bitmap, parse_seq_priv_bits, resolve_owner_target},
  context::node_list_part_li,
  db_clone::resolve_role_by_name,
  parse_util::{collect_ident_list, node_list_name},
  prelude::*,
  role_sql::RoleSettingStmt,
};
use crate::{
  auth::role_member_pair_li,
  engine,
  engine::{
    DefaultAclKey, DefaultAclPayload, PRIV_ALL_TABLE, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES,
    PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, PUBLIC_ROLE_ID, PgRoleRecord, RoleId,
  },
};

/// A change to the login defaults of one role and database scope.
pub(super) struct RoleDefaultSyncReq<'a> {
  pub role: &'a PgRoleRecord,
  pub db_id: Option<DatabaseId>,
  pub setting: RoleSettingStmt,
}

/// Persists `ALTER DEFAULT PRIVILEGES ... GRANT|REVOKE ... ON TABLES|SEQUENCES|ROUTINES`.
pub(super) async fn exec_alter_default_priv<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &AlterDefaultPrivileges,
  budget: TimeoutBudget,
) -> PgResult<()> {
  // The default ACL stores base rights only. Reject unsupported modifiers before any write.
  if def.grant_option || def.behavior.is_some() {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "grant options and explicit revoke behavior on default privileges are not supported",
    ));
  }
  let obj_kind = match def.object {
    DefaultPrivilegeObject::Table => 0,
    DefaultPrivilegeObject::Sequence => 1,
    DefaultPrivilegeObject::Routine => 2,
    DefaultPrivilegeObject::Schema
    | DefaultPrivilegeObject::Type
    | DefaultPrivilegeObject::LargeObject => {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "default privileges on schemas, types and large objects are not supported",
      ));
    }
  };
  let role_id = RoleId::new(auth.principal_id.get());
  let owner_id = match def.owner_role {
    Some(role_li) => {
      if arena.list_slice(role_li).len() != 1 {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "default privileges for multiple owners are not supported",
        ));
      }
      let name = node_list_name(arena, role_li)?;
      resolve_owner_target(engine, auth, &name, budget).await?
    }
    None => role_id,
  };
  if owner_id != role_id && !auth.is_superuser && !auth.is_system {
    let snapshot = engine
      .org_snapshot(OrgId::new(auth.tenant_id.get()), budget)
      .await
      .map_err(engine_diag)?;
    // Resolve both IDs in the same snapshot, even if the login name has changed.
    let allowed = snapshot
      .pg_role_of(role_id)
      .zip(snapshot.pg_role_of(owner_id))
      .is_some_and(|(caller, owner)| {
        anydb_plan::resolve_role_member(
          role_member_pair_li(&snapshot),
          caller.name.as_str(),
          owner.name.as_str(),
        )
      });
    if !allowed {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "permission denied to change default privileges",
      ));
    }
  }
  let schema_id = match def.schema {
    Some(schema_li) => {
      let name = node_list_name(arena, schema_li)?;
      if collect_ident_list(arena, schema_li)
        .iter()
        .any(|schema| schema != &name)
      {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "default privileges on multiple distinct schemas are not supported",
        ));
      }
      let found = engine
        .catalog
        .dir
        .borrow()
        .schema(
          engine::OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          &name,
        )
        .map(|schema| (schema.schema_id, schema.owner_role_id));
      let Some((schema_id, owner)) = found else {
        return Err(pg_error(
          "3F000",
          format!("schema \"{name}\" does not exist"),
        ));
      };
      if !auth.is_superuser && owner != RoleId::new(auth.principal_id.get()) {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of schema {name}"),
        ));
      }
      schema_id
    }
    None => DEFAULT_SCHEMA_ID,
  };
  let grantee_name_li = collect_ident_list(arena, def.grantee_li);
  let priv_li = collect_ident_list(arena, def.privilege_li);
  if priv_li.is_empty() || grantee_name_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "unrecognized ALTER DEFAULT PRIVILEGES syntax",
    ));
  }
  let mut grantee_id_li = Vec::with_capacity(grantee_name_li.len());
  for grantee in &grantee_name_li {
    if grantee.eq_ignore_ascii_case("public") {
      grantee_id_li.push(PUBLIC_ROLE_ID);
    } else {
      let role = resolve_role_by_name(
        engine,
        engine::OrgId::new(auth.tenant_id.get()),
        grantee,
        budget,
      )
      .await?;
      grantee_id_li.push(role.role_id);
    }
  }
  let bits = match obj_kind {
    0 => parse_table_priv_bits(&priv_li)?,
    1 => parse_seq_priv_bits(&priv_li)?,
    _ => parse_priv_bitmap(&priv_li, |name| match name {
      "execute" | "all" | "all privileges" => Some(PRIV_ALL_TABLE),
      _ => None,
    })?,
  };
  mark_db_acl_strict(
    engine,
    engine::OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    budget,
  )
  .await?;
  for grantee_id in grantee_id_li {
    let key = DefaultAclKey {
      org_id: engine::OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      owner_id,
      schema_id,
      obj_kind,
      grantee_id,
    };
    let existing = engine.catalog.acl.borrow().default_priv_bits(key);
    let next_bits = if def.revoke {
      existing & !bits
    } else {
      existing | bits
    };
    let payload = DefaultAclPayload {
      owner_id,
      schema_id,
      obj_kind,
      grantee_id,
      bits: next_bits,
    };
    catalog_store::persist_default_acl(
      &engine.catalog.kv,
      engine::OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &payload,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    if def.revoke {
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
  engine.bump_catalog_epoch(
    engine::OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    None,
  );
  Ok(())
}

/// Persist one role setting without replacing unrelated defaults.
pub(super) async fn sync_role_default_guc<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  req: RoleDefaultSyncReq<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let RoleDefaultSyncReq {
    role,
    db_id,
    setting,
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let target = if let RoleSettingStmt::Role(target_role) = &setting
    && !target_role.eq_ignore_ascii_case("none")
    && !target_role.eq_ignore_ascii_case("default")
  {
    let target = resolve_role_by_name(engine, org_id, target_role, budget).await?;
    if !auth.is_superuser {
      if target.superuser {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("permission denied to set role \"{target_role}\""),
        ));
      }
      let snapshot = engine
        .org_snapshot(org_id, budget)
        .await
        .map_err(engine_diag)?;
      let member_li = &snapshot.set_pair_li;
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
      && !target.superuser
    {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("cannot set role \"{target_role}\" in this database"),
      ));
    }
    Some((target.role_id, target.name.into()))
  } else {
    None
  };
  let stored = catalog_store::update_role_setting(
    &engine.catalog.kv,
    org_id,
    role.role_id,
    db_id,
    |entry| match &setting {
      RoleSettingStmt::Role(_) => entry.target = target.clone(),
      RoleSettingStmt::SearchPath(path) => entry.search_path = path.clone().map(Into::into),
      RoleSettingStmt::ResetAll => *entry = Default::default(),
    },
    budget,
  )
  .await
  .map_err(engine_diag)?;
  {
    let mut acl = engine.catalog.acl.borrow_mut();
    acl.bump_role_default_gen(org_id);
    acl.sync_role_setting(org_id, role.role_id, db_id, stored);
  }
  // Both global and database-specific settings live under (org, 0, 0).
  engine.forward_invalidation(CatalogInvalidation::schema(org_id.get(), 0, 0));
  Ok(())
}

/// Enables persisted strict ACL enforcement for `(org_id, db_id)`.
pub(super) async fn mark_db_acl_strict<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if engine.catalog.acl.borrow().is_db_acl_strict(org_id, db_id) {
    return Ok(());
  }
  catalog_store::persist_db_acl_strict(&engine.catalog.kv, org_id, db_id, budget)
    .await
    .map_err(engine_diag)?;
  engine
    .catalog
    .acl
    .borrow_mut()
    .mark_db_strict(org_id, db_id);
  engine.bump_catalog_epoch(org_id, db_id, None);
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

/// Validates the schema-qualified name of `CREATE OPERATOR CLASS`.
pub(super) fn validate_operator_class<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &OperatorClassDef,
) -> PgResult<()> {
  let Some(name_li) = def.name else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE OPERATOR CLASS requires a class name",
    ));
  };
  let part_li = node_list_part_li(arena, name_li);
  if part_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "CREATE OPERATOR CLASS requires a class name",
    ));
  }
  let schema_name = match part_li.as_slice() {
    [.., schema, _] => schema.as_str(),
    _ => "public",
  };
  let owner = engine
    .catalog
    .dir
    .borrow()
    .schema(
      engine::OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_name,
    )
    .map(|schema| schema.owner_role_id);
  let Some(owner) = owner else {
    return Err(pg_error(
      "3F000",
      format!("schema \"{schema_name}\" does not exist"),
    ));
  };
  if !auth.is_superuser && owner != RoleId::new(auth.principal_id.get()) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of schema {schema_name}"),
    ));
  }
  Ok(())
}
