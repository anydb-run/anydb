//! Reserved `<prefix>_sys` org tables and byte-comparable key layout.
//!
//! Every org row follows `b't' || encode_i64(sys_table_id) || b"_r"` and
//! leads with a one-byte row tag. Org and role names have globally unique
//! index rows so two stateless compute nodes can never commit the same name:
//! the KV store rejects the conflicting index write. The control-plane tables stay
//! inside the `[1, 64)` metadata window. Durable connection-quota leases use a
//! separate table above [`META_STREAM_END`] because a hot lease rewrite must
//! never invalidate the cached org snapshot.

mod access;
mod database;
mod lease;
mod org;
mod role;

pub use access::{
  grant_db_prefix, grant_key, grant_org_prefix, grant_rev_key, grant_rev_org_prefix,
  grant_user_prefix, parse_grant_key, parse_grant_rev_key, parse_user_key, parse_user_name_key,
  user_key, user_name_key, user_name_org_prefix, user_org_index_key, user_org_prefix,
};
use anydb_base::{KeyBound, KeyRange, OrgId, RoleId, Tso};
use anydb_catalog::{
  META_STREAM_END, SYS_META_VIEW, table_boundary, table_id_of, table_prefix_with,
};
use anydb_tuple::{ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP};
pub(crate) use database::{
  db_install_key, db_install_org_prefix, db_name_key, db_name_org_prefix, db_request_key,
  db_request_org_prefix,
};
pub use database::{
  db_org_index_key, db_resource_all_prefix, db_resource_key, db_resource_prefix,
  db_retire_all_prefix, db_retire_key, db_retire_prefix, parse_db_resource_key,
  parse_db_retire_key,
};
pub use lease::{
  ConnLeaseRow, ConnLeaseScope, conn_lease_fence_key, conn_lease_key, conn_lease_org_prefix,
  conn_lease_scope_prefix, parse_conn_lease_key,
};
pub use org::{
  engine_alloc_key, engine_alloc_prefix, org_destroy_all_prefix, org_destroy_key, org_key,
  org_name_key, org_prefix, parse_org_destroy_key,
};
pub(crate) use org::{
  org_binding_key, org_binding_org_key, org_binding_org_prefix, org_main_prefix,
  org_rbac_fence_key, parse_alloc_key, parse_org_binding_org_key, parse_org_name_key,
};
pub use role::{
  acl_doc_key, acl_doc_org_prefix, acl_doc_prefix, acl_key, acl_prefix, org_role_key,
  org_role_main_prefix, org_role_member_key, org_role_member_org_prefix, org_role_member_prefix,
  org_role_member_rev_key, org_role_member_rev_prefix, org_role_name_key, org_role_prefix,
  parse_acl_doc_key, parse_role_key, platform_binding_key, platform_binding_prefix,
};
pub(crate) use role::{
  parse_acl_key, parse_binding_key, parse_role_member_key, parse_role_name_key,
};

use crate::{
  cache::OrgInvalidation,
  error::{Error, Result},
};

/// Org metadata rows in `<prefix>_sys`.
pub const SYS_ORG: i64 = 16;
/// Per-engine allocation rows in `<prefix>_sys`.
pub const SYS_ORG_ALLOC: i64 = 17;
/// Org role rows (including credentials) in `<prefix>_sys`.
pub const SYS_ORG_ROLE: i64 = 18;
/// Org ACL rows (including credentials) in `<prefix>_sys`.
pub const SYS_ORG_ACL: i64 = 19;
/// Platform role bindings in `<prefix>_sys`.
pub const SYS_ORG_BINDING: i64 = 20;
/// Generic protocol ACL documents keyed by `(org, engine, kind, name)`.
pub const SYS_ORG_ACL_DOC: i64 = 21;
/// Durable per-engine org-destroy records in `<prefix>_sys`.
///
/// A record is written in the same transaction that removes the org directory,
/// so an offline or disabled engine still reclaims its allocated generation
/// after the cluster restarts.
pub const SYS_ORG_DESTROY: i64 = 22;
/// Database resource directory keyed by `(org, db_id)`.
///
/// The value only carries locator fields; the install record owns the physical
/// database, login and role identifiers.
pub const SYS_ORG_DB: i64 = 23;
/// Durable per-database retirement tasks keyed by `(org, engine, db_id, generation)`.
///
/// Slot `72` sits beside [`SYS_CONN_LEASE`] above the CDC metadata window, so a
/// retirement task write never shares a table id with a metadata table.
pub const SYS_ORG_DB_RETIRE: i64 = 72;
/// Durable per-node connection-quota slices in `<prefix>_sys`.
///
/// Slot `71` sits above the CDC metadata window, so a quota slice rewrite never
/// reaches [`org_stream_range`] or `anydb_catalog::meta_stream_range`.
pub const SYS_CONN_LEASE: i64 = 71;
/// Exclusive end of the org control-plane table range.
pub const ORG_TABLE_END: i64 = 24;

const _: () = assert!(ORG_TABLE_END <= META_STREAM_END);
const _: () = assert!(ORG_TABLE_END <= SYS_META_VIEW);
const _: () = assert!(SYS_CONN_LEASE >= META_STREAM_END);
const _: () = assert!(SYS_ORG_DB_RETIRE > META_STREAM_END);

/// Handle tag of one primary org row.
pub(super) const ORG_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique org-name index row.
pub(super) const ORG_NAME_TAG: u8 = b'n';
/// Handle tag of one primary org role row.
pub(super) const ROLE_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique engine-local role-name index row.
pub(super) const ROLE_NAME_TAG: u8 = b'n';
/// Handle tag of one forward role-membership edge (`role -> member`).
pub(super) const ROLE_MEMBER_TAG: u8 = b'm';
/// Handle tag of one reverse role-membership edge (`member -> role`).
pub(super) const ROLE_MEMBER_REV_TAG: u8 = b'x';
/// Handle tag of one org-owned source-binding index row.
pub(super) const ORG_BINDING_ORG_TAG: u8 = b'B';
/// Handle tag of one database claim request row.
pub(super) const DB_REQUEST_TAG: u8 = b'q';
/// Handle tag of one database install handoff row.
pub(super) const DB_INSTALL_TAG: u8 = b'i';
/// Handle tag of one database display-name unique index row.
pub(super) const DB_NAME_TAG: u8 = b'd';
/// Handle tag of one org user primary row.
pub(super) const USER_MAIN_TAG: u8 = b'u';
/// Handle tag of one org user-name unique index row.
pub(super) const USER_NAME_TAG: u8 = b'U';
/// Handle tag of one forward database grant row.
pub(super) const GRANT_FWD_TAG: u8 = b'g';
/// Handle tag of one reverse database grant index row.
pub(super) const GRANT_REV_TAG: u8 = b'G';
/// Handle tag of one org RBAC concurrency serialization fence row.
pub(super) const ORG_RBAC_FENCE_TAG: u8 = b'F';
/// Handle tag of one reverse `db_id -> org_id` lookup row.
pub(super) const DB_ORG_INDEX_TAG: u8 = b'D';
/// Handle tag of one reverse `user_id -> org_id` lookup row.
pub(super) const USER_ORG_INDEX_TAG: u8 = b'I';

/// Prefix covering one org-tagged directory row family.
fn org_tag_prefix(tag: u8, org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(tag);
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

/// Whether `key` belongs to the org control-plane table range.
#[inline]
pub fn is_org_key(key: &[u8]) -> bool {
  record_table_id_of(key).is_some_and(|table_id| {
    table_id == SYS_ORG_DB_RETIRE || (SYS_ORG..ORG_TABLE_END).contains(&table_id)
  })
}

/// Extracts the leading org id of one primary org-plane row.
///
/// The org-name index row carries its org id in the value, so it has no
/// key-embedded id and reports `None`.
pub fn org_id_of(key: &[u8]) -> Option<OrgId> {
  match record_table_id_of(key)? {
    SYS_ORG => {
      let tag = *key.get(PREFIX_LEN)?;
      if !matches!(
        tag,
        ORG_MAIN_TAG
          | ORG_BINDING_ORG_TAG
          | DB_REQUEST_TAG
          | DB_INSTALL_TAG
          | DB_NAME_TAG
          | USER_MAIN_TAG
          | USER_NAME_TAG
          | GRANT_FWD_TAG
          | GRANT_REV_TAG
          | ORG_RBAC_FENCE_TAG
      ) {
        return None;
      }
      fixed_org_id(key, PREFIX_LEN + 1)
    }
    SYS_ORG_ALLOC..ORG_TABLE_END | SYS_ORG_DB_RETIRE => fixed_org_id(key, PREFIX_LEN),
    _ => None,
  }
}

/// Half-open range covering every org control-plane row.
pub fn org_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(org_prefix()),
    KeyBound::Excluded(table_boundary(ORG_TABLE_END)),
  )
}

/// Kind of one persisted org-plane row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrgRowKind {
  /// Primary org metadata row.
  Org,
  /// Org-name unique index row.
  OrgName,
  /// User master record row.
  User,
  /// Organization-scoped unique user-name index row.
  UserName,
  /// Forward database grant row.
  Grant,
  /// Reverse database grant index row.
  GrantRev,
  /// Engine allocation row.
  Allocation,
  /// Primary role row.
  Role,
  /// Engine-local role-name unique index row.
  RoleName,
  /// Forward or reverse role-membership edge row.
  RoleMember,
  /// ACL row.
  Acl,
  /// Platform role binding row.
  Binding,
  /// Generic ACL document row.
  AclDoc,
}

/// Classifies one persisted org-plane key.
pub(crate) fn row_kind(key: &[u8]) -> Option<OrgRowKind> {
  match record_table_id_of(key)? {
    SYS_ORG => match *key.get(PREFIX_LEN)? {
      ORG_MAIN_TAG => Some(OrgRowKind::Org),
      ORG_NAME_TAG => Some(OrgRowKind::OrgName),
      USER_MAIN_TAG => Some(OrgRowKind::User),
      USER_NAME_TAG => Some(OrgRowKind::UserName),
      GRANT_FWD_TAG => Some(OrgRowKind::Grant),
      GRANT_REV_TAG => Some(OrgRowKind::GrantRev),
      _ => None,
    },
    SYS_ORG_ALLOC => Some(OrgRowKind::Allocation),
    SYS_ORG_ROLE => match *key.get(PREFIX_LEN + ID_LEN)? {
      ROLE_MAIN_TAG => Some(OrgRowKind::Role),
      ROLE_NAME_TAG => Some(OrgRowKind::RoleName),
      ROLE_MEMBER_TAG | ROLE_MEMBER_REV_TAG => Some(OrgRowKind::RoleMember),
      _ => None,
    },
    SYS_ORG_ACL => Some(OrgRowKind::Acl),
    SYS_ORG_BINDING => Some(OrgRowKind::Binding),
    SYS_ORG_ACL_DOC => Some(OrgRowKind::AclDoc),
    _ => None,
  }
}

/// Parses the org id of one primary org row.
pub fn parse_org_key(key: &[u8]) -> Option<OrgId> {
  match record_table_id_of(key)? {
    SYS_ORG => match *key.get(PREFIX_LEN)? {
      ORG_MAIN_TAG | USER_MAIN_TAG | USER_NAME_TAG | GRANT_FWD_TAG | GRANT_REV_TAG => {
        fixed_org_id(key, PREFIX_LEN + 1)
      }
      _ => None,
    },
    SYS_ORG_ROLE => parse_role_key(key).map(|(org_id, ..)| org_id),
    _ => None,
  }
}

/// Whether `key` is the primary org metadata row carrying the org gate.
///
/// User, user-name index, grant, role and allocation rows share the org CDC
/// stream for cache invalidation, but only the primary metadata row can
/// suspend or disable an organization.
pub fn is_org_meta_row_key(key: &[u8]) -> bool {
  record_table_id_of(key) == Some(SYS_ORG) && key.get(PREFIX_LEN) == Some(&ORG_MAIN_TAG)
}

/// Reads a big-endian org id at `offset` with an exact eight-byte bound.
fn fixed_org_id(key: &[u8], offset: usize) -> Option<OrgId> {
  Some(OrgId::new(read_u64(key, offset)?))
}

/// Reads a big-endian role id at `offset` with an exact eight-byte bound.
fn fixed_role_id(key: &[u8], offset: usize) -> Option<RoleId> {
  Some(RoleId::new(read_u64(key, offset)?))
}

/// Reads one big-endian `u64` at `offset` with an exact eight-byte bound.
fn read_u64(key: &[u8], offset: usize) -> Option<u64> {
  decode_u64_be(key.get(offset..offset + ID_LEN)?).ok()
}

/// Decodes one exact eight-byte big-endian `u64` shared by every org row
/// parser and codec.
pub(crate) fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let raw: [u8; ID_LEN] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(raw))
}

/// Physical table id encoded at the start of one record key.
///
/// The record separator is validated, so truncated keys, index keys and keys
/// with a malformed separator never reach the org classification above.
fn record_table_id_of(key: &[u8]) -> Option<i64> {
  let table_id = table_id_of(key)?;
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  Some(table_id)
}

/// CDC projection helper for the org control plane.
///
/// The shared `engine/cdc` layer feeds committed keys through
/// [`OrgStream::invalidation`]; the resulting `Copy` message is applied by
/// [`crate::OrgPlane::apply_invalidation`] on every worker core.
pub struct OrgStream;

impl OrgStream {
  /// Observed key range of every org control-plane table.
  #[inline]
  pub fn range() -> KeyRange {
    org_stream_range()
  }

  /// Projects one committed key into an org invalidation message.
  ///
  /// The routing-name index row invalidates the name hash and the primary or
  /// child rows invalidate the org. Connection-quota rows never invalidate an
  /// org snapshot.
  #[inline]
  pub fn invalidation(key: &[u8], commit_ts: Tso) -> Option<OrgInvalidation> {
    match record_table_id_of(key)? {
      SYS_ORG => match *key.get(PREFIX_LEN)? {
        ORG_MAIN_TAG => parse_org_key(key).map(|id| OrgInvalidation::org(id, commit_ts)),
        ORG_NAME_TAG => parse_org_name_key(key).map(|name| OrgInvalidation::name(name, commit_ts)),
        USER_MAIN_TAG | USER_NAME_TAG | GRANT_FWD_TAG | GRANT_REV_TAG => {
          parse_org_key(key).map(|id| OrgInvalidation::org(id, commit_ts))
        }
        _ => None,
      },
      SYS_ORG_ALLOC | SYS_ORG_ROLE | SYS_ORG_ACL | SYS_ORG_BINDING | SYS_ORG_ACL_DOC
      | SYS_ORG_DESTROY => org_id_of(key).map(|id| OrgInvalidation::org(id, commit_ts)),
      _ => None,
    }
  }
}
