//! Role, membership and role-setting catalog rows.

use anydb_base::SqlArray;

use super::*;

pub(super) fn role_row_li<S: MetaSource>(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
  source: &S,
  scope_li: &[Scope],
) -> Vec<Row> {
  if matches!(kind, CatalogKind::AuthMember) {
    return auth_member_row_li(source, ctx, scope_li, lookup);
  }
  // `pg_authid` exposes password verifiers, so PostgreSQL restricts it to
  // superusers; other roles see an empty relation.
  if kind == CatalogKind::AuthId && !ctx.session.is_superuser {
    return Vec::new();
  }
  // `pg_user` exposes login roles only; `pg_roles` and `pg_authid` list every
  // role of the tenant.
  let login_only = kind == CatalogKind::Role && rel_name == "pg_user";
  let mut row_li = Vec::new();
  let mut has_meta = false;
  for tenant in role_tenant_li(ctx, source, scope_li) {
    if source.role_at(tenant, 0).is_none() {
      continue;
    }
    has_meta = true;
    if let Some(oid) = lookup.oid {
      if let Some(role) = source.role_by_oid(tenant, oid)
        && (!login_only || role.can_login)
      {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      continue;
    }
    let mut index = 0;
    while let Some(role) = source.role_at(tenant, index) {
      if !login_only || role.can_login {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      index += 1;
    }
  }
  // Fall back to the session role only when the source carries no role
  // metadata at all; a missing OID must stay empty rather than fabricate one.
  if has_meta {
    row_li
  } else {
    session_role_row_li(kind, rel_name, ctx, lookup)
  }
}

/// Tenants whose roles this session may list.
///
/// A cluster superuser enumerates every tenant even when it has no database
/// row yet; other scopes only see their own tenant.
pub(super) fn role_tenant_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope_li: &[Scope],
) -> Vec<TenantId> {
  if !matches!(ctx.session.scope, RoleScope::ClusterSuperuser) {
    return vec![ctx.session.tenant_id];
  }
  let mut tenant_li = Vec::new();
  let mut index = 0;
  while let Some(tenant) = source.tenant_at(index) {
    tenant_li.push(tenant);
    index += 1;
  }
  for scope in scope_li {
    if !tenant_li.contains(&scope.tenant) {
      tenant_li.push(scope.tenant);
    }
  }
  tenant_li
}

/// Builds one `pg_roles`, `pg_user` or `pg_authid` row from role metadata.
pub(super) fn role_row_for(kind: CatalogKind, rel_name: &str, role: &TenantRole) -> Row {
  let is_super = matches!(role.scope, RoleScope::ClusterSuperuser);
  let conn_limit = i64::from(role.conn_limit);
  let valid_until = role.valid_until_us.map_or(OwnedDatum::Null, |value| {
    OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
  });
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![
      datum::text(role.name.as_str()),
      datum::oid(role.pg_oid),
      datum::boolean(role.can_create_db),
      datum::boolean(is_super),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
      valid_until,
      OwnedDatum::Null,
    ],
    (CatalogKind::Role, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
    ],
    (CatalogKind::AuthId, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes the one role row the session is allowed to see when the source
/// carries no role metadata.
pub(super) fn session_role_row_li(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
) -> Vec<Row> {
  let role_id = ctx.session.role_id.get() as u32;
  if let Some(oid) = lookup.oid
    && oid != role_id
  {
    return Vec::new();
  }
  let user = ctx.session.user_name.clone();
  let is_super = ctx.session.is_superuser;
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![vec![
      datum::text(user),
      datum::oid(role_id),
      datum::boolean(false),
      datum::boolean(is_super),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]],
    (CatalogKind::Role, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
    ]],
    (CatalogKind::AuthId, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]],
    _ => Vec::new(),
  }
}

/// Projects the timeout ceilings of each visible database and role into
/// `pg_db_role_setting` rows.
///
/// A database-level setting carries the database OID with `setrole = 0`; a
/// role-level setting carries the role OID with `setdatabase = 0`. A reset
/// field (zero) produces no entry, matching "inherit the parent limit".
pub(super) fn db_role_setting_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  let mut tenant_li = Vec::new();
  for scope in scope_li {
    if tenant_li.contains(&scope.tenant) {
      continue;
    }
    tenant_li.push(scope.tenant);
    let mut db_index = 0;
    while let Some(db) = source.database_at(scope.tenant, db_index) {
      if ctx.session.admits(scope.tenant, db.db_id)
        && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
      {
        row_li.push(vec![
          datum::oid(db.pg_oid),
          datum::oid(0),
          text_array(&setting_li),
        ]);
      }
      db_index += 1;
    }
  }
  for tenant in role_tenant_li(ctx, source, scope_li) {
    let mut role_index = 0;
    while let Some(role) = source.role_at(tenant, role_index) {
      if let Some(setting_li) = ceiling_setting_li(&role.timeout_ceiling) {
        row_li.push(vec![
          datum::oid(0),
          datum::oid(role.pg_oid),
          text_array(&setting_li),
        ]);
      }
      role_index += 1;
    }
  }
  row_li
}

/// Renders the non-zero fields of one ceiling as a `pg_db_role_setting`
/// configuration list.
pub(super) fn ceiling_setting_li(ceiling: &TimeoutCeiling) -> Option<Vec<String>> {
  let mut setting_li = Vec::new();
  for (name, value) in [
    ("statement_timeout", ceiling.statement_ms),
    ("transaction_timeout", ceiling.transaction_ms),
    (
      "idle_in_transaction_session_timeout",
      ceiling.idle_in_txn_ms,
    ),
    ("lock_timeout", ceiling.lock_ms),
    ("idle_session_timeout", ceiling.idle_session_ms),
  ] {
    if value > 0 {
      setting_li.push(format!("{name}={value}"));
    }
  }
  (!setting_li.is_empty()).then_some(setting_li)
}

/// Packs one text list into a PostgreSQL `text[]` cell.
fn text_array(item_li: &[String]) -> OwnedDatum {
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// PostgreSQL OID of one catalog role, falling back to the role identifier.
pub(super) fn role_pg_oid<S: MetaSource>(
  source: &S,
  tenant: TenantId,
  role_id: anydb_base::RoleId,
) -> u32 {
  let mut index = 0;
  while let Some(role) = source.role_at(tenant, index) {
    if role.role_id == role_id {
      return role.pg_oid;
    }
    index += 1;
  }
  role_id.get() as u32
}
