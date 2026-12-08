//! Database and role DDL.

use anydb_base::EngineKind;
use anydb_catalog::TenantPolicy;

use super::{
  context::node_id_part_li,
  parse_util::{node_list_name, node_name},
  prelude::*,
  storage::drop_one_table_in,
};

/// Rejects a cluster-wide administrative command issued by a non-superuser.
pub(super) fn require_superuser(auth: &SessionIdentity, action: &str) -> PgResult<()> {
  if auth.is_superuser {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action}"),
    ))
  }
}

/// Rejects a tenant-level administrative command issued by a database-scoped role.
pub(super) fn require_tenant_admin(auth: &SessionIdentity, action: &str) -> PgResult<()> {
  if auth.scope == RoleScope::DatabaseScoped {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to {action}"),
    ))
  } else {
    Ok(())
  }
}

/// Rejects a policy or row-security change by a role that does not own `table`.
pub(super) fn require_table_owner(
  auth: &SessionIdentity,
  owner: RoleId,
  table: &str,
  action: &str,
) -> PgResult<()> {
  if auth.is_superuser || owner == auth.role_id {
    Ok(())
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("must be owner of table {table} to {action}"),
    ))
  }
}

pub(super) async fn exec_alter_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "alter database")?;
  let Some(db_id) = engine.dir.borrow().database(auth.tenant_id, name) else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_TABLE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  let Some(mut db_meta) = engine
    .catalog
    .get_database(auth.tenant_id, db_id, budget)
    .await
    .map_err(store_diag)?
  else {
    return Ok(());
  };
  apply_timeout_set(sql, &mut db_meta.timeout_ceiling);
  let tenant_policy = engine
    .tenant_store()
    .map_err(store_diag)?
    .get_tenant(auth.tenant_id, budget)
    .await
    .map_err(store_diag)?
    .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
  engine
    .catalog
    .update_database(auth.tenant_id, &db_meta, tenant_policy, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}

pub(super) async fn exec_alter_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let upper = sql.to_ascii_uppercase();
  let self_target = name.eq_ignore_ascii_case(auth.role_name.as_str());
  if !auth.is_superuser && !self_target {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to alter role \"{name}\""),
    ));
  }
  // Only a superuser may grant or revoke superuser and row-security bypass.
  if !auth.is_superuser && (upper.contains("SUPERUSER") || upper.contains("BYPASSRLS")) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to alter role attributes",
    ));
  }
  // A role's timeout ceiling bounds every later session of that role, so a
  // database-scoped role must not raise or lower its own ceiling. Only a
  // superuser or a tenant administrator may rewrite it.
  if touches_timeout_ceiling(&upper)
    && !auth.is_superuser
    && auth.scope == RoleScope::DatabaseScoped
  {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to alter role timeout",
    ));
  }
  let Ok(Some(mut role)) = engine
    .tenant_store()
    .map_err(store_diag)?
    .get_role_by_name(auth.tenant_id, EngineKind::Pg, name, budget)
    .await
  else {
    return Ok(());
  };
  if upper.contains("NOBYPASSRLS") {
    role.bypass_rls = false;
  } else if upper.contains("BYPASSRLS") {
    role.bypass_rls = true;
  }
  if upper.contains("NOSUPERUSER") {
    role.scope = RoleScope::DatabaseScoped;
  } else if upper.contains("SUPERUSER") {
    role.scope = RoleScope::ClusterSuperuser;
  }
  apply_timeout_set(sql, &mut role.timeout_ceiling);
  engine
    .alter_role_budget(&role, budget)
    .await
    .map_err(store_diag)?;
  Ok(())
}

/// Whether an `ALTER ROLE` statement changes one of the timeout ceilings.
fn touches_timeout_ceiling(upper: &str) -> bool {
  ["STATEMENT_TIMEOUT", "TRANSACTION_TIMEOUT", "LOCK_TIMEOUT"]
    .iter()
    .any(|guc| upper.contains(guc))
}

pub(super) fn apply_timeout_set(sql: &str, ceiling: &mut TimeoutCeiling) {
  let lower = sql.to_ascii_lowercase();
  for (guc, kind) in [
    ("statement_timeout", TimeoutKind::Statement),
    ("transaction_timeout", TimeoutKind::Transaction),
    ("lock_timeout", TimeoutKind::Lock),
  ] {
    if let Some(pos) = lower.find(guc) {
      let rest = lower[pos + guc.len()..].trim_start();
      let rest = rest
        .strip_prefix("to")
        .or_else(|| rest.strip_prefix('='))
        .map_or(rest, str::trim_start);
      if let Some(val_token) = rest.split_whitespace().next()
        && let Ok(ms) = parse_duration_ms(val_token.trim_end_matches(';'))
      {
        match kind {
          TimeoutKind::Statement => ceiling.statement_ms = ms,
          TimeoutKind::Transaction => ceiling.transaction_ms = ms,
          TimeoutKind::Lock => ceiling.lock_ms = ms,
          _ => {}
        }
      }
    }
  }
}

/// Drops every table, subscription, schema and catalog row of one database.
///
/// PostgreSQL refuses to drop the database the session is connected to, so the
/// wire connection keeps a stable namespace. Physical row ranges are queued for
/// the GC worker after the directory forgets them.
#[inline(never)]
pub(super) async fn exec_drop_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "drop database")?;
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(name) = parts.last().cloned() else {
      continue;
    };
    let db_id = engine
      .dir
      .borrow()
      .database(auth.tenant_id, &name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        )
      });
    let db_id = match db_id {
      Ok(db_id) => db_id,
      Err(_) if drop.if_exists => continue,
      Err(diag) => return Err(diag.into()),
    };
    if db_id == auth.db_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open database",
      ));
    }

    let (table_name_li, sub_name_li) = {
      let dir = engine.dir.borrow();
      let table_name_li: Vec<String> = dir
        .table_li(auth.tenant_id, db_id)
        .map(|(table_name, _)| table_name.to_owned())
        .collect();
      let sub_name_li: Vec<String> = dir
        .subscription_li(auth.tenant_id, db_id)
        .map(|entry| entry.name.clone())
        .collect();
      (table_name_li, sub_name_li)
    };
    for sub_name in &sub_name_li {
      engine.stop_subscription(auth.tenant_id, db_id, sub_name);
    }
    let db_auth = SessionIdentity {
      db_id,
      ..auth.clone()
    };
    for table_name in &table_name_li {
      let target = engine
        .dir
        .borrow()
        .table(auth.tenant_id, db_id, table_name)
        .map(|entry| entry.meta.schema_id);
      let Some(schema_id) = target else {
        continue;
      };
      let mut child_route_li = Vec::new();
      let mut stack = engine
        .tier2
        .partition_child_li(auth.tenant_id, db_id, table_name);
      while let Some(route) = stack.pop() {
        if engine
          .tier2
          .is_partitioned(auth.tenant_id, db_id, &route.child_name)
        {
          stack.extend(
            engine
              .tier2
              .partition_child_li(auth.tenant_id, db_id, &route.child_name),
          );
        }
        child_route_li.push(route);
      }
      for route in child_route_li {
        let child = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, db_id, TableId::new(route.table_id))
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
        if let Some((child_schema, child_name)) = child {
          let _ = drop_one_table_in(engine, &db_auth, child_schema, &child_name, budget).await?;
        }
      }
      let _ = drop_one_table_in(engine, &db_auth, schema_id, table_name, budget).await?;
      engine
        .tier2
        .drop_partition_scheme(auth.tenant_id, db_id, table_name);
      engine
        .tier2
        .detach_partition_child_parent(auth.tenant_id, db_id, table_name);
    }

    engine
      .catalog
      .delete_database(auth.tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;
    engine.dir.borrow_mut().drop_database(auth.tenant_id, db_id);
    // Evict every per-database cache after the durable rows are gone, so a
    // database recreated under the same name starts from empty state and the
    // shared extension registry releases installations no other DB references.
    engine.tier2.drop_db_state(auth.tenant_id, db_id);
    {
      let mut reg = engine.plugin_reg.borrow_mut();
      engine
        .plugin_host
        .drop_db_state(auth.tenant_id, db_id, &mut reg);
    }
    engine.sequence.borrow_mut().clear_db(auth.tenant_id, db_id);
  }
  Ok(())
}

/// Drops tenant roles; role names are not schema-qualified.
pub(super) async fn exec_drop_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "drop role")?;
  for id in arena.list_slice(drop.name_li) {
    let part_li = node_id_part_li(arena, *id);
    let Some(name) = part_li.last().cloned() else {
      continue;
    };
    let Some(role) = engine
      .tenant_store()
      .map_err(store_diag)?
      .get_role_by_name(auth.tenant_id, EngineKind::Pg, &name, budget)
      .await
      .map_err(store_diag)?
    else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      ));
    };
    if role.scope == RoleScope::ClusterSuperuser && !auth.is_superuser {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        format!("permission denied to drop role \"{name}\""),
      ));
    }
    engine
      .drop_role_budget(auth.tenant_id, role.role_id, budget)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

/// Creates one database-scoped or cluster-superuser role.
pub(super) async fn exec_create_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &RoleDef,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "create role")?;
  // `CREATEROLE` is an explicit catalog privilege; a tenant administrator
  // without the flag must not mint roles for the tenant.
  if !auth.is_superuser {
    let creator = engine
      .tenant_store()
      .map_err(store_diag)?
      .get_role(auth.tenant_id, EngineKind::Pg, auth.role_id, budget)
      .await
      .map_err(store_diag)?;
    if !creator.is_some_and(|role| role.can_create_role) {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "permission denied to create role",
      ));
    }
  }
  let option_li = arena.list_slice(def.option_li);
  let superuser = option_li
    .iter()
    .any(|id| node_name(arena, *id).is_some_and(|n| n.eq_ignore_ascii_case("superuser")));
  let bypass_rls = option_li
    .iter()
    .any(|id| node_name(arena, *id).is_some_and(|n| n.eq_ignore_ascii_case("bypassrls")));
  // A non-superuser must not mint a superuser or a row-security bypass role.
  if (superuser || bypass_rls) && !auth.is_superuser {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to create superuser role",
    ));
  }
  let scope = if superuser {
    RoleScope::ClusterSuperuser
  } else {
    RoleScope::DatabaseScoped
  };
  let name = node_list_name(arena, def.name)?;
  pinned(|| {
    engine.create_role_budget(
      CreateRoleSpec {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        name: &name,
        scope,
        scram_verifier: None,
      },
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  Ok(())
}
