//! `pg_auth_members` row synthesis.

use super::*;
use crate::PgRoleEdge;

/// Builds one `pg_auth_members` row using a pre-allocated collision-free OID (`GV6_96`).
pub(super) fn auth_member_row(edge: &PgRoleEdge, oid: u32, want_oid: Option<u32>) -> Option<Row> {
  if want_oid.is_some_and(|want| want != oid) {
    return None;
  }
  Some(vec![
    datum::oid(oid),
    datum::oid(edge.role),
    datum::oid(edge.member),
    edge.grantor.map_or(OwnedDatum::Null, datum::oid),
    datum::boolean(edge.admin),
    datum::boolean(edge.inherit),
    datum::boolean(edge.can_set),
  ])
}
