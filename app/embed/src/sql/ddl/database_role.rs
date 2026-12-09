//! Database and role DDL.

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_catalog::{CancelReason, TenantPolicy};
use anydb_pg_proto::{ServerSecret, random_salt};
use anydb_sysview::{BackendSignal, BackendSignalKind};

use super::{
  acl_owner::{parse_owner_to_role, resolve_owner_target},
  context::node_id_part_li,
  db_clone::{clone_database_from_template, resolve_database_id, resolve_role_by_name},
  default_acl::{RoleDefaultSyncReq, sync_role_default_guc},
  parse_util::{node_list_name, node_name},
  prelude::*,
  role_sql::{
    has_word_ci, mask_sql_literals, parse_db_bool_opt, parse_db_ident_opt, parse_password_opt,
    parse_role_in_database, parse_role_set_guc, sql_has_with_force,
  },
  storage::drop_one_table_in,
};

const ROLE_PASSWORD_ITER: u32 = 4_096;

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

pub(super) async fn exec_create_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::DatabaseDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let name = node_list_name(arena, def.name)?;
  if resolve_database_id(engine, auth.tenant_id, &name, budget)
    .await?
    .is_some()
  {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_DATABASE,
      format!("database \"{name}\" already exists"),
    ));
  }
  let (template_name, owner_name) = parse_create_db_opt(sql);
  let mut owner_role = match owner_name.as_deref() {
    Some(owner) if !owner.eq_ignore_ascii_case("default") => {
      Some(resolve_role_by_name(engine, auth.tenant_id, owner, budget).await?)
    }
    _ => None,
  };
  let owner_role_id = owner_role
    .as_ref()
    .map_or(auth.role_id, |role| role.role_id);

  let template_db_id = match template_name.as_deref() {
    Some(tpl) => {
      let cached = resolve_database_id(engine, auth.tenant_id, tpl, budget).await?;
      if cached.is_none()
        && !tpl.eq_ignore_ascii_case("template0")
        && !tpl.eq_ignore_ascii_case("template1")
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("template database \"{tpl}\" does not exist"),
        ));
      }
      cached
    }
    None => None,
  };

  let created =
    pinned(|| engine.create_database_budget(auth.tenant_id, &name, owner_role_id, budget))
      .await
      .map_err(engine_diag)?;
  let prior_allowed_db_id = owner_role.as_ref().and_then(|role| role.allowed_db_id);
  if let Some(ref mut role) = owner_role
    && role.scope != RoleScope::ClusterSuperuser
  {
    role.allowed_db_id = Some(created.db_id);
    if let Err(err) = engine.alter_role_budget(role, budget).await {
      rollback_created_database(engine, auth, created.db_id, budget).await;
      return Err(engine_diag(err));
    }
  }
  if let Some(src_db_id) = template_db_id
    && let Err(err) = Box::pin(clone_database_from_template(
      engine,
      auth,
      src_db_id,
      created.db_id,
      owner_role_id,
      budget,
    ))
    .await
  {
    // A failed clone must not leave a half-populated database behind.
    rollback_created_database(engine, auth, created.db_id, budget).await;
    if let Some(ref mut role) = owner_role
      && role.allowed_db_id != prior_allowed_db_id
    {
      role.allowed_db_id = prior_allowed_db_id;
      let _ = engine.alter_role_budget(role, budget).await;
    }
    return Err(err);
  }
  Ok(())
}

/// Removes every catalog and in-memory artifact of a database whose creation
/// failed halfway, so `CREATE DATABASE` stays all-or-nothing.
async fn rollback_created_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let table_name_li: Vec<String> = engine
    .dir
    .borrow()
    .table_li(auth.tenant_id, db_id)
    .map(|(table_name, _)| table_name.to_owned())
    .collect();
  let db_auth = SessionIdentity {
    db_id,
    ..auth.clone()
  };
  for table_name in table_name_li {
    let schema_id = engine
      .dir
      .borrow()
      .table(auth.tenant_id, db_id, &table_name)
      .map(|entry| entry.meta.schema_id);
    if let Some(schema_id) = schema_id {
      let _ = drop_one_table_in(engine, &db_auth, schema_id, &table_name, budget).await;
    }
  }
  let _ = engine
    .catalog
    .delete_database(auth.tenant_id, db_id, budget)
    .await;
  engine.dir.borrow_mut().drop_database(auth.tenant_id, db_id);
  engine.invalidate_tenant_cache(auth.tenant_id);
  engine.evict_db_scope(auth.tenant_id, db_id);
  let _ = engine.bump_catalog_epoch(auth.tenant_id, db_id, None);
  engine.tier2.drop_db_state(auth.tenant_id, db_id);
  {
    let mut reg = engine.plugin_reg.borrow_mut();
    engine
      .plugin_host
      .drop_db_state(auth.tenant_id, db_id, &mut reg);
  }
  engine.sequence.borrow_mut().clear_db(auth.tenant_id, db_id);
  engine.acl.borrow_mut().clear_db(auth.tenant_id, db_id);
}

pub(super) async fn exec_alter_database(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "alter database")?;
  let Some(db_id) = resolve_database_id(engine, auth.tenant_id, name, budget).await? else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  let Some(mut db_meta) = engine
    .catalog
    .get_database(auth.tenant_id, db_id, budget)
    .await
    .map_err(store_diag)?
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  let prior_owner = db_meta.owner_role_id;
  let mut owner_role = None;
  if let Some(owner_name) = parse_owner_to_role(sql) {
    let new_owner = resolve_owner_target(engine, auth, &owner_name, budget).await?;
    db_meta.owner_role_id = new_owner;
    let store = engine.tenant_store().map_err(store_diag)?;
    let Some(mut role) = store
      .get_role(auth.tenant_id, EngineKind::Pg, new_owner, budget)
      .await
      .map_err(store_diag)?
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{owner_name}\" does not exist"),
      ));
    };
    if role.scope != RoleScope::ClusterSuperuser {
      role.allowed_db_id = Some(db_id);
    }
    owner_role = Some(role);
  }
  if let Some(val) = parse_db_bool_opt(sql, "is_template") {
    db_meta.is_template = val;
  }
  if let Some(val) = parse_db_bool_opt(sql, "allow_connections") {
    db_meta.allow_connections = val;
  }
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
  if let Some(role) = owner_role
    && let Err(err) = engine.alter_role_budget(&role, budget).await
  {
    // Restore the database owner if the role update cannot be persisted, so
    // the two stores never disagree about ownership.
    db_meta.owner_role_id = prior_owner;
    let _ = engine
      .catalog
      .update_database(auth.tenant_id, &db_meta, tenant_policy, budget)
      .await;
    return Err(engine_diag(err));
  }
  engine
    .dir
    .borrow_mut()
    .insert_database_meta(auth.tenant_id, db_meta.clone());
  engine.bump_catalog_epoch(auth.tenant_id, db_meta.db_id, None);
  engine.invalidate_tenant_cache(auth.tenant_id);
  Ok(())
}

pub(super) async fn exec_alter_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  name: &str,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  // Keywords are matched on literal-free text so a password value can never be
  // mistaken for `SUPERUSER`, `LOGIN` or another attribute.
  let upper = mask_sql_literals(sql).to_ascii_uppercase();
  let self_target = name.eq_ignore_ascii_case(auth.role_name.as_str());
  if !auth.is_superuser && !self_target {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied to alter role \"{name}\""),
    ));
  }
  // Only a superuser may grant or revoke superuser and row-security bypass.
  if !auth.is_superuser && (has_word_ci(&upper, "SUPERUSER") || has_word_ci(&upper, "BYPASSRLS")) {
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
  let Some(mut role) = engine
    .tenant_store()
    .map_err(store_diag)?
    .get_role_by_name(auth.tenant_id, EngineKind::Pg, name, budget)
    .await
    .map_err(store_diag)?
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("role \"{name}\" does not exist"),
    ));
  };
  if has_word_ci(&upper, "NOLOGIN") {
    role.can_login = false;
  } else if has_word_ci(&upper, "LOGIN") {
    role.can_login = true;
  }
  if has_word_ci(&upper, "NOCREATEDB") {
    role.can_create_db = false;
  } else if has_word_ci(&upper, "CREATEDB") {
    role.can_create_db = true;
  }
  if has_word_ci(&upper, "NOCREATEROLE") {
    role.can_create_role = false;
  } else if has_word_ci(&upper, "CREATEROLE") {
    role.can_create_role = true;
  }
  if has_word_ci(&upper, "NOREPLICATION") {
    role.can_replicate = false;
  } else if has_word_ci(&upper, "REPLICATION") {
    role.can_replicate = true;
  }
  if let Some(pw_opt) = parse_password_opt(sql) {
    let verifier = match pw_opt {
      Some(pw) => Some(password_verifier(pw.as_bytes())?),
      None => None,
    };
    role.set_scram_verifier(verifier);
  }
  if let Some(target_role) = parse_role_set_guc(sql) {
    let db_id = match parse_role_in_database(sql) {
      Some(db_name) => Some(
        resolve_database_id(engine, auth.tenant_id, &db_name, budget)
          .await?
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_DATABASE,
              format!("database \"{db_name}\" does not exist"),
            )
          })?,
      ),
      None => None,
    };
    let req = RoleDefaultSyncReq {
      role: &role,
      db_id,
      target_role: &target_role,
    };
    sync_role_default_guc(engine, auth, req, budget).await?;
  }
  if has_word_ci(&upper, "NOBYPASSRLS") {
    role.bypass_rls = false;
  } else if has_word_ci(&upper, "BYPASSRLS") {
    role.bypass_rls = true;
  }
  if has_word_ci(&upper, "NOSUPERUSER") {
    role.scope = RoleScope::DatabaseScoped;
  } else if has_word_ci(&upper, "SUPERUSER") {
    role.scope = RoleScope::ClusterSuperuser;
  }
  apply_timeout_set(sql, &mut role.timeout_ceiling);
  engine
    .alter_role_budget(&role, budget)
    .await
    .map_err(engine_diag)?;
  Ok(())
}

/// Whether an `ALTER ROLE` statement changes one of the timeout ceilings.
fn touches_timeout_ceiling(upper: &str) -> bool {
  ["STATEMENT_TIMEOUT", "TRANSACTION_TIMEOUT", "LOCK_TIMEOUT"]
    .iter()
    .any(|guc| has_word_ci(upper, guc))
}

pub(super) fn apply_timeout_set(sql: &str, ceiling: &mut TimeoutCeiling) {
  // Find the GUC on literal-free text so a password such as
  // `PASSWORD 'statement_timeout = 1ms'` can never rewrite the ceiling, while
  // still reading the value from the original text at the same byte offset.
  let masked = mask_sql_literals(sql).to_ascii_lowercase();
  let lower = sql.to_ascii_lowercase();
  for (guc, kind) in [
    ("statement_timeout", TimeoutKind::Statement),
    ("transaction_timeout", TimeoutKind::Transaction),
    ("lock_timeout", TimeoutKind::Lock),
  ] {
    if let Some(pos) = super::role_sql::find_word_ci(&masked, guc) {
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
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "drop database")?;
  let force = drop.force || sql_has_with_force(sql);
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(name) = parts.last().cloned() else {
      continue;
    };
    let db_id = resolve_database_id(engine, auth.tenant_id, &name, budget)
      .await?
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
    let active_cnt = active_db_session_cnt(engine, auth.tenant_id, db_id);
    if !force && active_cnt > 0 {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        format!("database \"{name}\" is being accessed by other users"),
      ));
    }
    if force && active_cnt > 0 {
      terminate_db_session_li(engine, auth.tenant_id, db_id, budget).await;
      drain_db_session_li(engine, auth.tenant_id, db_id, budget).await;
    }

    engine
      .ensure_db_loaded(auth.tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;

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
    engine.invalidate_tenant_cache(auth.tenant_id);
    engine.evict_db_scope(auth.tenant_id, db_id);
    let _ = engine.bump_catalog_epoch(auth.tenant_id, db_id, None);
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
    engine.acl.borrow_mut().clear_db(auth.tenant_id, db_id);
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
      .map_err(engine_diag)?;
  }
  Ok(())
}

/// Creates one database-scoped or cluster-superuser role.
pub(super) async fn exec_create_role(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &RoleDef,
  sql: &str,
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
  let option_contains = |word: &str| {
    option_li
      .iter()
      .any(|id| node_name(arena, *id).is_some_and(|n| n.eq_ignore_ascii_case(word)))
  };
  let can_login = !option_contains("nologin");
  let can_create_db = superuser || option_contains("createdb");
  let can_create_role = superuser || option_contains("createrole");
  let can_replicate = !option_contains("noreplication");
  let scram_verifier = match parse_password_opt(sql).flatten() {
    Some(pw) => Some(password_verifier(pw.as_bytes())?),
    None => None,
  };
  let name = node_list_name(arena, def.name)?;
  pinned(|| {
    engine.create_role_budget(
      CreateRoleSpec {
        tenant_id: auth.tenant_id,
        allowed_db_id: None,
        name: &name,
        scope,
        can_login,
        can_create_db,
        can_create_role,
        bypass_rls,
        can_replicate,
        scram_verifier,
      },
      budget,
    )
  })
  .await
  .map_err(engine_diag)?;
  Ok(())
}

/// Counts live and parked local sessions attached to one database.
fn active_db_session_cnt(engine: &EngineCtx, tenant_id: TenantId, db_id: DatabaseId) -> usize {
  let active = engine
    .activity_map
    .borrow()
    .values()
    .filter(|activity| activity.tenant_id == tenant_id && activity.db_id == db_id)
    .count();
  active + engine.local_idle_db_session_cnt(tenant_id, db_id)
}

/// Delivers termination signals to every local and remote session of `db_id`.
async fn terminate_db_session_li(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let local_pid_li: Vec<u32> = engine
    .activity_map
    .borrow()
    .iter()
    .filter(|(_, activity)| activity.tenant_id == tenant_id && activity.db_id == db_id)
    .map(|(pid, _)| *pid)
    .collect();
  for pid in local_pid_li {
    if let Ok(raw) = i32::try_from(pid) {
      let _ = engine.cancel_backend_with(raw, CancelReason::Terminate);
    }
  }
  let _ = engine.terminate_local_idle_db_sessions(tenant_id, db_id);
  let remote_li = engine.cluster_activity_li(tenant_id, db_id);
  let mut staged = false;
  for item in remote_li {
    if item.tenant_id == tenant_id && item.db_id == db_id && item.pid > 0 {
      engine.signal_li.borrow_mut().push(BackendSignal {
        tenant_id,
        db_id,
        pid: item.pid,
        kind: BackendSignalKind::Terminate,
      });
      staged = true;
    }
  }
  if staged {
    let _ = engine.flush_cancel_signal_li(budget).await;
  }
}

/// Briefly waits for terminated local sessions to disappear.
///
/// The wait is bounded by the statement budget and by a small poll count, so a
/// session that cannot observe its abort token never hangs the drop forever.
async fn drain_db_session_li(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  for _ in 0..16 {
    if active_db_session_cnt(engine, tenant_id, db_id) == 0 {
      return;
    }
    let wait = match budget.remaining_dur(Instant::now()) {
      Some(remaining) if remaining.is_zero() => return,
      Some(remaining) => remaining.min(Duration::from_millis(5)),
      None => Duration::from_millis(5),
    };
    sleep(wait).await;
  }
}

fn parse_create_db_opt(sql: &str) -> (Option<String>, Option<String>) {
  (
    parse_db_ident_opt(sql, "template"),
    parse_db_ident_opt(sql, "owner"),
  )
}

/// Derives the SCRAM verifier of one role password with a fresh random salt.
fn password_verifier(raw: &[u8]) -> PgResult<Vec<u8>> {
  let salt = random_salt().map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(
    ServerSecret::from_password(raw, &salt, ROLE_PASSWORD_ITER)
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
      .encode()
      .into_bytes(),
  )
}
