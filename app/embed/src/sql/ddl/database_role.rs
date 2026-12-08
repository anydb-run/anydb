//! Database and role DDL.

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_catalog::{CancelReason, TenantPolicy};
use anydb_pg_proto::ServerSecret;
use anydb_sysview::{BackendSignal, BackendSignalKind};

use super::{
  acl_owner::{first_ident_token, parse_owner_to_role, resolve_owner_target},
  context::node_id_part_li,
  db_clone::{clone_database_from_template, resolve_role_by_name},
  parse_util::{node_list_name, node_name},
  prelude::*,
  storage::drop_one_table_in,
};

const ROLE_PASSWORD_SALT: &[u8] = b"anydb-salt";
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
  if engine
    .dir
    .borrow()
    .database(auth.tenant_id, &name)
    .is_some()
  {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_DATABASE,
      format!("database \"{name}\" already exists"),
    ));
  }
  let (template_name, owner_name) = parse_create_db_opts(sql);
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
      let cached = engine.dir.borrow().database(auth.tenant_id, tpl);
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
      .map_err(store_diag)?;
  if let Some(ref mut role) = owner_role
    && role.scope != RoleScope::ClusterSuperuser
  {
    role.allowed_db_id = Some(created.db_id);
    engine
      .alter_role_budget(role, budget)
      .await
      .map_err(store_diag)?;
  }
  if let Some(src_db_id) = template_db_id {
    Box::pin(clone_database_from_template(
      engine,
      auth,
      src_db_id,
      created.db_id,
      owner_role_id,
      budget,
    ))
    .await?;
  }
  Ok(())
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
  if let Some(owner_name) = parse_owner_to_role(sql) {
    let new_owner = resolve_owner_target(engine, auth, &owner_name, budget).await?;
    db_meta.owner_role_id = new_owner;
    if let Ok(Some(mut owner_role)) = engine
      .tenant_store()
      .map_err(store_diag)?
      .get_role(auth.tenant_id, EngineKind::Pg, new_owner, budget)
      .await
      && owner_role.scope != RoleScope::ClusterSuperuser
    {
      owner_role.allowed_db_id = Some(db_id);
      engine
        .alter_role_budget(&owner_role, budget)
        .await
        .map_err(store_diag)?;
    }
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
  engine
    .dir
    .borrow_mut()
    .insert_database_meta(auth.tenant_id, db_meta);
  engine.bump_catalog_epoch();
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
  if has_word_ci(sql, "NOLOGIN") {
    role.can_login = false;
  } else if has_word_ci(sql, "LOGIN") {
    role.can_login = true;
  }
  if let Some(pw_opt) = parse_password_opt(sql) {
    let verifier = match pw_opt {
      Some(pw) => Some(
        ServerSecret::from_password(pw.as_bytes(), ROLE_PASSWORD_SALT, ROLE_PASSWORD_ITER)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
          .encode()
          .into_bytes(),
      ),
      None => None,
    };
    role.set_scram_verifier(verifier);
  }
  if let Some(target_role) = parse_role_set_guc(sql)
    && !target_role.eq_ignore_ascii_case("none")
    && !target_role.eq_ignore_ascii_case("default")
  {
    let _ = resolve_role_by_name(engine, auth.tenant_id, &target_role, budget).await?;
  }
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
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_tenant_admin(auth, "drop database")?;
  let force = sql_has_with_force(sql);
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
    if force {
      terminate_db_sessions(engine, auth.tenant_id, db_id, budget).await;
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
  let can_login = !option_li
    .iter()
    .any(|id| node_name(arena, *id).is_some_and(|n| n.eq_ignore_ascii_case("nologin")));
  let scram_verifier = match parse_password_opt(sql).flatten() {
    Some(pw) => Some(
      ServerSecret::from_password(pw.as_bytes(), ROLE_PASSWORD_SALT, ROLE_PASSWORD_ITER)
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?
        .encode()
        .into_bytes(),
    ),
    None => None,
  };
  let name = node_list_name(arena, def.name)?;
  let mut created = pinned(|| {
    engine.create_role_budget(
      CreateRoleSpec {
        tenant_id: auth.tenant_id,
        db_id: auth.db_id,
        name: &name,
        scope,
        scram_verifier,
      },
      budget,
    )
  })
  .await
  .map_err(store_diag)?;
  if !can_login {
    created.can_login = false;
    engine
      .alter_role_budget(&created, budget)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

async fn terminate_db_sessions(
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

fn parse_create_db_opts(sql: &str) -> (Option<String>, Option<String>) {
  (
    parse_db_ident_opt(sql, "template"),
    parse_db_ident_opt(sql, "owner"),
  )
}

fn parse_db_ident_opt(sql: &str, key: &str) -> Option<String> {
  let lower = sql.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let pat = key.as_bytes();
  for pos in 0..=bytes.len().saturating_sub(pat.len()) {
    if &bytes[pos..pos + pat.len()] != pat {
      continue;
    }
    let before_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric() && bytes[pos - 1] != b'_';
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
    if !before_ok || !after_ok {
      continue;
    }
    let mut rest = sql[pos + pat.len()..].trim_start();
    if let Some(after_eq) = rest.strip_prefix('=') {
      rest = after_eq.trim_start();
    }
    let ident = first_ident_token(rest);
    if !ident.is_empty() {
      return Some(ident);
    }
  }
  None
}

fn parse_db_bool_opt(sql: &str, key: &str) -> Option<bool> {
  let lower = sql.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let pat = key.as_bytes();
  for pos in 0..=bytes.len().saturating_sub(pat.len()) {
    if &bytes[pos..pos + pat.len()] != pat {
      continue;
    }
    let before_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric() && bytes[pos - 1] != b'_';
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
    if !before_ok || !after_ok {
      continue;
    }
    let mut rest = lower[pos + pat.len()..].trim_start();
    if let Some(after_eq) = rest.strip_prefix('=') {
      rest = after_eq.trim_start();
    }
    let val = first_ident_token(rest);
    return match val.as_str() {
      "true" | "on" | "yes" | "1" => Some(true),
      "false" | "off" | "no" | "0" => Some(false),
      _ => None,
    };
  }
  None
}

fn sql_has_with_force(sql: &str) -> bool {
  let upper = sql.to_ascii_uppercase();
  has_word_ci(&upper, "WITH") && has_word_ci(&upper, "FORCE")
}

fn has_word_ci(text: &str, word: &str) -> bool {
  let upper = text.to_ascii_uppercase();
  let target = word.to_ascii_uppercase();
  let bytes = upper.as_bytes();
  let pat = target.as_bytes();
  if bytes.len() < pat.len() {
    return false;
  }
  for pos in 0..=bytes.len() - pat.len() {
    if &bytes[pos..pos + pat.len()] != pat {
      continue;
    }
    let before_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric() && bytes[pos - 1] != b'_';
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
    if before_ok && after_ok {
      return true;
    }
  }
  false
}

fn parse_password_opt(sql: &str) -> Option<Option<String>> {
  let lower = sql.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let pat = b"password";
  for pos in 0..=bytes.len().saturating_sub(pat.len()) {
    if &bytes[pos..pos + pat.len()] != pat {
      continue;
    }
    let before_ok = pos == 0 || !bytes[pos - 1].is_ascii_alphanumeric() && bytes[pos - 1] != b'_';
    let after_ok = bytes
      .get(pos + pat.len())
      .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
    if !before_ok || !after_ok {
      continue;
    }
    let rest = sql[pos + pat.len()..].trim_start();
    if let Some(inner) = unquote_single_literal(rest) {
      return Some(Some(inner));
    }
    if rest
      .get(..4)
      .is_some_and(|head| head.eq_ignore_ascii_case("null"))
    {
      return Some(None);
    }
  }
  None
}

fn parse_role_set_guc(sql: &str) -> Option<String> {
  let lower = sql.to_ascii_lowercase();
  let pos = lower.find(" set ")?;
  let after_set = sql[pos + 5..].trim_start();
  let after_lower = after_set.to_ascii_lowercase();
  if !after_lower.starts_with("role") {
    return None;
  }
  let mut rest = after_set[4..].trim_start();
  if let Some(after_eq) = rest.strip_prefix('=') {
    rest = after_eq.trim_start();
  } else if rest
    .get(..2)
    .is_some_and(|head| head.eq_ignore_ascii_case("to"))
  {
    rest = rest[2..].trim_start();
  } else {
    return None;
  }
  if let Some(lit) = unquote_single_literal(rest) {
    return Some(lit);
  }
  let tok = first_ident_token(rest);
  (!tok.is_empty()).then_some(tok)
}

fn unquote_single_literal(raw: &str) -> Option<String> {
  let after = raw.strip_prefix('\'')?;
  let mut out = String::new();
  let mut chars = after.chars().peekable();
  while let Some(ch) = chars.next() {
    if ch == '\'' {
      if chars.peek() == Some(&'\'') {
        let _ = chars.next();
        out.push('\'');
      } else {
        return Some(out);
      }
    } else {
      out.push(ch);
    }
  }
  None
}
