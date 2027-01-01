//! Role, membership and role-setting catalog rows.

use anydb_base::SqlArray;

use super::*;
use crate::source::PgRoleMeta;

/// Orgs whose roles this session may list.
///
/// A cluster superuser enumerates every org even when it has no database
/// row yet; other scopes only see their own org.
pub(super) fn role_org_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope_li: &[Scope],
) -> Vec<OrgId> {
  if !ctx.session.is_superuser {
    return vec![ctx.session.org_id];
  }
  let mut org_li = Vec::new();
  let mut seen = HashSet::default();
  let mut index = 0;
  while let Some(org) = source.org_at(index) {
    if seen.insert(org) {
      org_li.push(org);
    }
    index += 1;
  }
  for scope in scope_li {
    if seen.insert(scope.org) {
      org_li.push(scope.org);
    }
  }
  org_li
}

/// Project a role under the same visibility and masking rules on every read path.
pub(super) fn role_row_for<S: MetaSource>(
  source: &S,
  name: &str,
  role: &PgRoleMeta,
  member_map: &HashMap<u32, Vec<u32>>,
) -> Result<Option<Row>> {
  let valid_until = role
    .valid_until_us
    .map_or(OwnedDatum::Null, OwnedDatum::Int8);
  let masked = || datum::text("********");
  Ok(Some(match name {
    "pg_group" if !role.can_login => vec![
      datum::text(&role.name),
      datum::oid(role.pg_oid),
      composite_row::oid_array(member_map.get(&role.pg_oid).map_or(&[], Vec::as_slice), 1)?,
    ],
    "pg_user" | "pg_shadow" if role.can_login => vec![
      datum::text(&role.name),
      datum::oid(role.pg_oid),
      datum::boolean(role.can_create_db),
      datum::boolean(role.superuser),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      // Authentication material is never copied into a catalog snapshot.
      if name == "pg_user" {
        masked()
      } else {
        OwnedDatum::Null
      },
      valid_until,
      role_global_config(source, role)?.unwrap_or(OwnedDatum::Null),
    ],
    "pg_roles" => vec![
      datum::text(&role.name),
      datum::boolean(role.superuser),
      datum::boolean(role.inherit),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      OwnedDatum::Int4(role.conn_limit),
      masked(),
      valid_until,
      datum::boolean(role.bypass_rls),
      role_global_config(source, role)?.unwrap_or(OwnedDatum::Null),
      datum::oid(role.pg_oid),
    ],
    "pg_authid" => vec![
      datum::oid(role.pg_oid),
      datum::text(&role.name),
      datum::boolean(role.superuser),
      datum::boolean(role.inherit),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      OwnedDatum::Int4(role.conn_limit),
      OwnedDatum::Null,
      valid_until,
    ],
    _ => return Ok(None),
  }))
}

/// Only the setdatabase = 0 settings participate in the public role views.
pub(super) fn role_global_config<S: MetaSource>(
  source: &S,
  role: &PgRoleMeta,
) -> Result<Option<OwnedDatum>> {
  let ceiling = ceiling_setting_li(&role.timeout_ceiling);
  let global = source
    .role_config(role.org_id, role.role_id)
    .map_or(&[][..], |config| config.global.as_slice());
  let item_li: Vec<&str> = ceiling
    .iter()
    .flatten()
    .chain(global)
    .map(String::as_str)
    .collect();
  if item_li.is_empty() {
    return Ok(None);
  }
  Ok(Some(OwnedDatum::Array(SqlArray::from_text_slice(
    &item_li,
  )?)))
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

/// PostgreSQL OID of one catalog role, or the invalid OID when absent.
pub(super) fn role_pg_oid<S: MetaSource>(
  source: &S,
  org: OrgId,
  role_id: anydb_base::RoleId,
) -> u32 {
  source
    .role_by_id(org, role_id)
    .map_or(0, |role| role.pg_oid)
}
