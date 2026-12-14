//! Database and role DDL.

mod rollback;
mod tenant_drop;

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_catalog::{Error as CatalogError, TenantPolicy};
use anydb_kv::KvClient;
use anydb_net::pid_is_broadcast;
use anydb_pg_proto::{ServerSecret, random_salt};
use anydb_runtime::Error as EmbedError;
use anydb_sysview::{BackendSignal, BackendSignalKind};
use hio::{Either, select};
use rollback::rollback_created_database;
pub(super) use tenant_drop::{drop_database_by_id, exec_drop_tenant};

use super::{
  acl_owner::{parse_owner_to_role, resolve_owner_target},
  context::{DdlCtx, node_id_part_li},
  db_clone::{clone_database_from_template, resolve_database_id, resolve_role_by_name},
  default_acl::{RoleDefaultSyncReq, sync_role_default_guc},
  parse_util::{node_list_name, node_name},
  prelude::*,
  role_sql::{
    has_word_ci, mask_sql_literals, parse_db_bool_opt, parse_db_ident_opt, parse_password_opt,
    parse_role_in_database, parse_role_set_guc, sql_has_with_force,
  },
};
use crate::engine::normalize_db_name;

const ROLE_PASSWORD_ITER: u32 = 4_096;
/// Upper bound of the wait for terminated local sessions to unregister.
const DB_SESSION_DRAIN_MS: u64 = 500;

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

pub(super) async fn exec_create_database<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  def: &anydb_parser::DatabaseDef,
  sql: &str,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let raw_name = node_list_name(arena, def.name)?;
  let name = normalize_db_name(&raw_name).to_owned();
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
      .map_err(|err| map_database_err(err, &name))?;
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

pub(super) async fn exec_alter_database<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &anydb_parser::DatabaseDef,
  raw_name: &str,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    budget,
    ..
  } = *ctx;
  require_tenant_admin(auth, "alter database")?;
  let name = normalize_db_name(raw_name);
  let Some(db_id) = resolve_database_id(engine, auth.tenant_id, name, budget).await? else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_DATABASE,
      format!("database \"{name}\" does not exist"),
    ));
  };
  if let Some(raw_target) = parse_alter_db_rename(arena, def.option_li) {
    let target = normalize_db_name(&raw_target);
    if db_id == auth.db_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot rename the currently open database",
      ));
    }
    if target != name
      && resolve_database_id(engine, auth.tenant_id, target, budget)
        .await?
        .is_some()
    {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_DATABASE,
        format!("database \"{target}\" already exists"),
      ));
    }
    engine
      .rename_database_budget(auth.tenant_id, db_id, target, budget)
      .await
      .map_err(|err| map_database_err(err, target))?;
    return Ok(());
  }
  let Some(mut db_meta) = engine
    .catalog
    .kv
    .get_database(auth.tenant_id, db_id, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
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
    let store = engine.tenant_store().map_err(engine_diag)?;
    let Some(mut role) = store
      .get_role(auth.tenant_id, EngineKind::Pg, new_owner, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?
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
    .map_err(engine_diag)?
    .get_tenant(auth.tenant_id, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
    .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
  engine
    .catalog
    .kv
    .update_database(auth.tenant_id, &db_meta, tenant_policy, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?;
  if let Some(role) = owner_role
    && let Err(err) = engine.alter_role_budget(&role, budget).await
  {
    // Restore the database owner if the role update cannot be persisted, so
    // the two stores never disagree about ownership.
    db_meta.owner_role_id = prior_owner;
    let _ = engine
      .catalog
      .kv
      .update_database(auth.tenant_id, &db_meta, tenant_policy, budget)
      .await;
    return Err(engine_diag(err));
  }
  engine
    .catalog
    .dir
    .borrow_mut()
    .insert_database_meta(auth.tenant_id, db_meta.clone());
  engine.bump_catalog_epoch(auth.tenant_id, db_meta.db_id, None);
  engine.invalidate_tenant_cache(auth.tenant_id);
  Ok(())
}

pub(super) async fn exec_alter_role<B: KvClient>(
  engine: &EngineCtx<B>,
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
  // Role attributes gate login, database creation, role administration and
  // replication, so PostgreSQL refuses to let any role widen its own set: a
  // plain role and a `CREATEROLE` holder alike may only self-alter non-
  // privilege state such as a password or a session default.
  if !auth.is_superuser && self_target && touches_role_attr(&upper) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("role \"{name}\" cannot alter its own role attributes"),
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
    .map_err(engine_diag)?
    .get_role_by_name(auth.tenant_id, EngineKind::Pg, name, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?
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

/// Whether an `ALTER ROLE` statement grants or revokes one of the role
/// attributes that widen privileges or gate login.
fn touches_role_attr(upper: &str) -> bool {
  [
    "CREATEDB",
    "NOCREATEDB",
    "CREATEROLE",
    "NOCREATEROLE",
    "REPLICATION",
    "NOREPLICATION",
    "LOGIN",
    "NOLOGIN",
  ]
  .iter()
  .any(|attr| has_word_ci(upper, attr))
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
pub(super) async fn exec_drop_database<B: KvClient>(
  engine: &EngineCtx<B>,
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
    let Some(raw_name) = parts.last().cloned() else {
      continue;
    };
    let name = normalize_db_name(&raw_name);
    let db_id = resolve_database_id(engine, auth.tenant_id, name, budget)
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
    if !force && active_db_session_cnt(engine, auth.tenant_id, db_id, budget).await > 0 {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        format!("database \"{name}\" is being accessed by other users"),
      ));
    }
    if force {
      terminate_db_session_li(engine, auth.tenant_id, db_id, budget).await;
      drain_db_session_li(engine, auth.tenant_id, db_id, budget).await;
    }

    drop_database_by_id(engine, auth, db_id, budget).await?;
  }
  Ok(())
}

/// Drops tenant roles; role names are not schema-qualified.
pub(super) async fn exec_drop_role<B: KvClient>(
  engine: &EngineCtx<B>,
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
      .map_err(engine_diag)?
      .get_role_by_name(auth.tenant_id, EngineKind::Pg, &name, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?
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
pub(super) async fn exec_create_role<B: KvClient>(
  engine: &EngineCtx<B>,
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
      .map_err(engine_diag)?
      .get_role(auth.tenant_id, EngineKind::Pg, auth.role_id, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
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

/// Counts active and parked sessions on this core and sibling worker cores.
async fn active_db_session_cnt<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> usize {
  engine.local_db_session_cnt(tenant_id, db_id)
    + engine.peer_db_session_cnt(tenant_id, db_id, budget).await
}

/// Delivers termination signals to local, sibling-core, and remote sessions of `db_id`.
async fn terminate_db_session_li<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  engine.terminate_local_db_sessions(tenant_id, db_id);
  engine
    .terminate_peer_db_sessions(tenant_id, db_id, budget)
    .await;
  // The scoped view only returns real business sessions of `(tenant, db)`, so
  // a compute-node broadcast row can never be turned into a termination signal.
  let remote_li = engine.cluster_activity_li(tenant_id, db_id);
  let mut staged = false;
  for item in remote_li {
    let Ok(pid) = u32::try_from(item.pid) else {
      continue;
    };
    if item.tenant_id == tenant_id && item.db_id == db_id && pid != 0 && !pid_is_broadcast(pid) {
      engine.cluster.signal_li.borrow_mut().push(BackendSignal {
        tenant_id,
        db_id,
        pid: item.pid,
        kind: BackendSignalKind::Terminate,
      });
      staged = true;
    }
  }
  if staged && let Err(err) = engine.flush_cancel_signal_li(budget).await {
    // The drop already stopped every local session; a failed durable signal
    // only leaves remote peers to expire their rows with the shared TTL, so it
    // is reported instead of being silently discarded.
    log::warn!("anydb: failed to persist database termination signals: {err}");
  }
}

/// Briefly waits for terminated local sessions to disappear.
///
/// The wait is bounded by the statement budget and a short local cap, and wakes
/// as soon as a backend unregisters instead of polling a fixed retry count. A
/// session that cannot observe its abort token therefore never hangs the drop.
async fn drain_db_session_li<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let cap = Duration::from_millis(DB_SESSION_DRAIN_MS);
  let deadline = match budget.remaining_dur(Instant::now()) {
    Some(remaining) => Instant::now() + remaining.min(cap),
    None => Instant::now() + cap,
  };
  loop {
    if engine.local_db_session_cnt(tenant_id, db_id) == 0 {
      return;
    }
    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
      return;
    };
    if remaining.is_zero() {
      return;
    }
    match select(
      engine.cluster.session_drop_wake.notified(),
      sleep(remaining),
    )
    .await
    {
      Either::Left(()) => {}
      Either::Right(()) => return,
    }
  }
}

fn parse_create_db_opt(sql: &str) -> (Option<String>, Option<String>) {
  (
    parse_db_ident_opt(sql, "template"),
    parse_db_ident_opt(sql, "owner"),
  )
}

/// Extracts `new_name` from `ALTER DATABASE name RENAME TO new_name`.
fn parse_alter_db_rename(arena: &AstArena<'_>, option_li: NodeList) -> Option<String> {
  let id_li = arena.list_slice(option_li);
  if id_li.len() >= 3
    && node_name(arena, id_li[0]).is_some_and(|w| w.eq_ignore_ascii_case("rename"))
    && node_name(arena, id_li[1]).is_some_and(|w| w.eq_ignore_ascii_case("to"))
  {
    return node_name(arena, id_li[2]);
  }
  None
}

/// Maps database-level catalog conflicts onto native PostgreSQL SQLSTATEs.
fn map_database_err(err: EmbedError, name: &str) -> Box<PgDiag> {
  if let EmbedError::Catalog(ref cat) = err {
    match cat.as_ref() {
      CatalogError::DatabaseExists { .. } => {
        return pg_error(
          SQLSTATE_DUPLICATE_DATABASE,
          format!("database \"{name}\" already exists"),
        );
      }
      CatalogError::DatabaseNotFound { .. } => {
        return pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{name}\" does not exist"),
        );
      }
      _ => {}
    }
  }
  engine_diag(err)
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
