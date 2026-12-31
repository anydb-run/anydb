//! `pg_auth_members` row synthesis.

use super::*;
use crate::PgRoleEdge;

/// Builds a catalog row without traversing or filtering the privilege graph.
pub(super) fn auth_member_row(edge: &PgRoleEdge, want_oid: Option<u32>) -> Option<Row> {
  let oid = edge.role.wrapping_mul(31).wrapping_add(edge.member);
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
