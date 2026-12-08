//! `pg_auth_members` row synthesis.

use super::*;

/// Synthesizes `pg_auth_members` rows from the tenant membership graph.
pub(super) fn auth_member_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  lookup: &Lookup,
) -> Vec<Row> {
  let mut row_li = Vec::new();
  for tenant in role_tenant_li(ctx, source, scope_li) {
    let pair_li = source.role_member_li(tenant);
    if pair_li.is_empty() {
      continue;
    }
    let mut role_li = Vec::new();
    let mut index = 0;
    while let Some(role) = source.role_at(tenant, index) {
      role_li.push(role);
      index += 1;
    }
    for (grant, member) in pair_li {
      let Some(grant_role) = role_li
        .iter()
        .find(|role| role.name.as_str() == grant.as_str())
      else {
        continue;
      };
      let Some(member_role) = role_li
        .iter()
        .find(|role| role.name.as_str() == member.as_str())
      else {
        continue;
      };
      let oid = grant_role
        .pg_oid
        .wrapping_mul(31)
        .wrapping_add(member_role.pg_oid);
      if lookup.oid.is_some_and(|want| want != oid) {
        continue;
      }
      row_li.push(vec![
        datum::oid(oid),
        datum::oid(grant_role.pg_oid),
        datum::oid(member_role.pg_oid),
        datum::oid(10),
        datum::boolean(false),
        datum::boolean(true),
        datum::boolean(true),
      ]);
    }
  }
  row_li
}
