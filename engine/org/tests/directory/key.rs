//! Reserved `<prefix>_sys` org key layout and CDC projection.

use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyspaceLayout, NodeId, OrgId, RoleId, Tso, UserId,
};
use anydb_catalog::{META_STREAM_END, is_meta_key};
use anydb_org::{
  ConnLeaseRow, ConnLeaseScope, ORG_TABLE_END, OrgInvalidationTarget, OrgMetaRow, OrgStream,
  SYS_CONN_LEASE, SYS_ORG, SYS_ORG_ACL, SYS_ORG_ACL_DOC, SYS_ORG_ALLOC, SYS_ORG_BINDING,
  SYS_ORG_DB, SYS_ORG_DB_RETIRE, SYS_ORG_DESTROY, SYS_ORG_ROLE, acl_doc_key, acl_key, acl_prefix,
  conn_lease_fence_key, conn_lease_key, conn_lease_org_prefix, conn_lease_scope_prefix,
  db_resource_key, db_resource_prefix, db_retire_key, db_retire_prefix, engine_alloc_key,
  engine_alloc_prefix, grant_key, is_org_key, is_org_meta_row_key, org_destroy_key, org_id_of,
  org_key, org_name_key, org_prefix, org_role_key, org_role_name_key, org_role_prefix,
  org_stream_range, parse_conn_lease_key, parse_db_resource_key, parse_db_retire_key,
  parse_org_destroy_key, platform_binding_key, platform_binding_prefix, user_key, user_name_key,
};
use ordkey::encode_i64_arr;

#[test]
fn org_key_leads_with_the_org_id() {
  let org_id = OrgId::new(42);
  for key in [
    org_key(org_id),
    engine_alloc_key(org_id, EngineKind::MariaDb),
    org_role_key(org_id, EngineKind::Oracle, RoleId::new(11)),
    acl_key(org_id, EngineKind::Valkey, RoleId::new(11), "~orders:*"),
    platform_binding_key(org_id, EngineKind::Pg, RoleId::new(11)),
    db_resource_key(org_id, DatabaseId::new(5)),
    db_retire_key(org_id, EngineKind::Pg, DatabaseId::new(5), 9),
  ] {
    assert!(is_org_key(&key));
    assert_eq!(org_id_of(&key), Some(org_id));
  }
  // A truncated key and a missing record separator are not org keys.
  assert!(!is_org_key(b"t\x80\x00\x00\x00\x00\x00\x00\x0f_r"));
  assert!(!is_org_key(b"t\x80\x00\x00\x00\x00\x00\x00\x0f_i\x00"));
  // The org-name index carries its owner in the value, not the key.
  assert!(is_org_key(&org_name_key("acme")));
  assert_eq!(org_id_of(&org_name_key("acme")), None);
}

#[test]
fn org_and_engine_key_never_collides() {
  let org_id = OrgId::new(7);
  let alloc = engine_alloc_key(org_id, EngineKind::Pg);
  let other_alloc = engine_alloc_key(org_id, EngineKind::MariaDb);
  assert_ne!(alloc, other_alloc);
  assert!(alloc.starts_with(&engine_alloc_prefix(org_id)));

  let role = org_role_key(org_id, EngineKind::Pg, RoleId::new(11));
  assert_ne!(role, org_role_key(org_id, EngineKind::Pg, RoleId::new(12)));
  assert_ne!(role, org_role_name_key(org_id, EngineKind::Pg, "app"));
  assert!(role.starts_with(&org_role_prefix(org_id)));

  let acl = acl_key(org_id, EngineKind::Valkey, RoleId::new(11), "~a:*");
  assert_ne!(
    acl,
    acl_key(org_id, EngineKind::Valkey, RoleId::new(11), "~b:*")
  );
  assert!(acl.starts_with(&acl_prefix(org_id)));

  let binding = platform_binding_key(org_id, EngineKind::Pg, RoleId::new(11));
  assert_ne!(
    binding,
    platform_binding_key(org_id, EngineKind::MariaDb, RoleId::new(11))
  );
  assert!(binding.starts_with(&platform_binding_prefix(org_id)));
}

#[test]
fn org_prefix_stays_inside_the_reserved_table_range() {
  assert_eq!(SYS_ORG, 16);
  assert_eq!(SYS_ORG_ALLOC, 17);
  assert_eq!(SYS_ORG_ROLE, 18);
  assert_eq!(SYS_ORG_ACL, 19);
  assert_eq!(SYS_ORG_BINDING, 20);
  assert_eq!(SYS_ORG_ACL_DOC, 21);
  assert_eq!(SYS_ORG_DESTROY, 22);
  assert_eq!(SYS_ORG_DB, 23);
  assert_eq!(SYS_ORG_DB_RETIRE, 72);
  assert_eq!(ORG_TABLE_END, 24);
  const { assert!(ORG_TABLE_END <= anydb_catalog::SYS_META_VIEW) };
  assert_eq!(SYS_CONN_LEASE, 71);
  assert_eq!(META_STREAM_END, 66);
  const { assert!(SYS_ORG_DB_RETIRE > META_STREAM_END) };
  for key in [
    org_prefix(),
    engine_alloc_prefix(OrgId::new(1)),
    org_destroy_key(OrgId::new(1)),
    db_resource_prefix(OrgId::new(1)),
    db_retire_prefix(OrgId::new(1)),
  ] {
    assert!(is_org_key(&key));
  }
  let destroy_key = org_destroy_key(OrgId::new(1));
  assert_eq!(parse_org_destroy_key(&destroy_key), Some(OrgId::new(1)));
  let resource_key = db_resource_key(OrgId::new(1), DatabaseId::new(5));
  assert_eq!(
    parse_db_resource_key(&resource_key),
    Some((OrgId::new(1), DatabaseId::new(5)))
  );
  let retire_key = db_retire_key(OrgId::new(1), EngineKind::Valkey, DatabaseId::new(5), 9);
  assert_eq!(
    parse_db_retire_key(&retire_key),
    Some((OrgId::new(1), EngineKind::Valkey, DatabaseId::new(5), 9))
  );
}

#[test]
fn org_key_stays_in_the_catalog_metadata_window() {
  let org_id = OrgId::new(7);
  for key in [
    org_key(org_id),
    org_name_key("acme"),
    engine_alloc_key(org_id, EngineKind::Pg),
    org_role_key(org_id, EngineKind::Pg, RoleId::new(11)),
    acl_key(org_id, EngineKind::Pg, RoleId::new(11), "~x"),
    platform_binding_key(org_id, EngineKind::Pg, RoleId::new(11)),
    acl_doc_key(org_id, EngineKind::Valkey, 2, "~b:*"),
    db_resource_key(org_id, DatabaseId::new(5)),
  ] {
    assert!(is_meta_key(&key));
  }
  assert!(!is_meta_key(&db_retire_key(
    org_id,
    EngineKind::Valkey,
    DatabaseId::new(5),
    9
  )));
  // A hot quota slice must stay outside the CDC metadata window.
  assert!(!is_meta_key(&conn_lease_key(
    ConnLeaseScope::Org { org_id },
    NodeId::new(1).expect("non-zero")
  )));
}

#[test]
fn org_stream_range_excludes_table_end_index_key() {
  let range = org_stream_range();
  let (begin, end) = match (&range.begin, &range.end) {
    (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin, end),
    _ => panic!("org stream must be a half-open range"),
  };
  let org = org_key(OrgId::new(7));
  let alloc = engine_alloc_key(OrgId::new(7), EngineKind::Oracle);
  let role = org_role_key(OrgId::new(7), EngineKind::Pg, RoleId::new(11));
  let acl = acl_key(OrgId::new(7), EngineKind::Valkey, RoleId::new(11), "~x");
  let binding = platform_binding_key(OrgId::new(7), EngineKind::Pg, RoleId::new(11));
  for key in [&org, &alloc, &role, &acl, &binding] {
    assert!(key.as_slice() >= begin.as_slice() && key.as_slice() < end.as_slice());
  }
  // Index keys of the exclusive end table sort above the nine-byte bound.
  let mut end_index = Vec::new();
  end_index.push(b't');
  end_index.extend_from_slice(&encode_i64_arr(ORG_TABLE_END));
  end_index.extend_from_slice(b"_i");
  assert!(end_index.as_slice() >= end.as_slice());
  let msg = OrgStream::invalidation(&role, Tso::new(99)).expect("org row must invalidate");
  assert_eq!(msg.target, OrgInvalidationTarget::Org(OrgId::new(7)));
  assert_eq!(msg.commit_ts, Tso::new(99));
  assert!(OrgStream::invalidation(b"foreign", Tso::new(1)).is_none());
}

#[test]
fn db_directory_and_retire_rows_do_not_invalidate_login_snapshot() {
  let org = OrgId::new(7);
  for key in [
    db_resource_key(org, DatabaseId::new(5)),
    db_retire_key(org, EngineKind::Valkey, DatabaseId::new(5), 9),
  ] {
    assert!(is_org_key(&key));
    assert_eq!(org_id_of(&key), Some(org));
    assert!(OrgStream::invalidation(&key, Tso::new(3)).is_none());
  }
}

#[test]
fn org_name_row_invalidates_its_name_hash() {
  let key = org_name_key("acme");
  let msg = OrgStream::invalidation(&key, Tso::new(7)).expect("name row must invalidate");
  assert_eq!(
    msg.target,
    OrgInvalidationTarget::NameHash(ihash::hash64(b"acme"))
  );
  assert_eq!(msg.commit_ts, Tso::new(7));
}

#[test]
fn org_child_row_invalidates_the_org() {
  let org_id = OrgId::new(7);
  for key in [
    engine_alloc_key(org_id, EngineKind::Pg),
    org_role_key(org_id, EngineKind::Pg, RoleId::new(1)),
    org_role_name_key(org_id, EngineKind::Pg, "app"),
    acl_key(org_id, EngineKind::Pg, RoleId::new(1), "~x"),
    platform_binding_key(org_id, EngineKind::Pg, RoleId::new(1)),
  ] {
    let msg = OrgStream::invalidation(&key, Tso::new(3)).expect("child row must invalidate");
    assert_eq!(msg.target, OrgInvalidationTarget::Org(org_id));
  }
}

#[test]
fn user_index_rows_invalidate_without_revoking_the_org() {
  let org = OrgId::new(7);
  assert!(is_org_meta_row_key(&org_key(org)));
  let raw = 42_u64.to_be_bytes();
  for key in [
    user_key(org, UserId::new(42)),
    user_name_key(org, "alice"),
    grant_key(org, DatabaseId::new(5), UserId::new(42)),
  ] {
    assert!(!is_org_meta_row_key(&key));
    let msg = OrgStream::invalidation(&key, Tso::new(3)).expect("child row must invalidate");
    assert_eq!(msg.target, OrgInvalidationTarget::Org(org));
    assert!(!OrgMetaRow::revokes(&key, Some(&raw), org, EngineKind::Pg));
    assert!(!OrgMetaRow::revokes(
      &key,
      Some(&raw),
      org,
      EngineKind::Valkey
    ));
    assert!(!OrgMetaRow::revokes(&key, None, org, EngineKind::Valkey));
  }
  // The primary metadata row still revokes when missing or corrupt.
  let meta_key = org_key(org);
  assert!(OrgMetaRow::revokes(
    &meta_key,
    Some(&raw),
    org,
    EngineKind::Pg
  ));
  assert!(OrgMetaRow::revokes(&meta_key, None, org, EngineKind::Pg));
}

#[test]
fn sys_keyspace_name_is_derived_from_the_configured_prefix() {
  let layout = KeyspaceLayout::new("prod_a").expect("valid prefix");
  assert_eq!(layout.sys_name().as_str(), "prod_a_sys");
}

fn scope_li() -> Vec<ConnLeaseScope> {
  let org_id = OrgId::new(7);
  vec![
    ConnLeaseScope::Org { org_id },
    ConnLeaseScope::Engine {
      org_id,
      engine: EngineKind::MariaDb,
    },
    ConnLeaseScope::Database {
      org_id,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(9),
    },
    ConnLeaseScope::Role {
      org_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(11),
    },
  ]
}

#[test]
fn connection_quota_key_round_trip_for_every_scope() {
  let node_id = NodeId::new(3).expect("non-zero");
  for scope in scope_li() {
    let prefix = conn_lease_scope_prefix(scope);
    let fence = conn_lease_fence_key(scope);
    assert!(fence.starts_with(&prefix));
    assert_eq!(
      parse_conn_lease_key(&fence),
      Some((scope, ConnLeaseRow::Fence))
    );
    let slice = conn_lease_key(scope, node_id);
    assert!(slice.starts_with(&prefix));
    assert_eq!(
      parse_conn_lease_key(&slice),
      Some((scope, ConnLeaseRow::Slice(node_id)))
    );
    assert!(!is_org_key(&prefix));
    assert_eq!(org_id_of(&slice), None);
  }
}

#[test]
fn connection_quota_prefix_covers_every_scope_of_a_org() {
  let org_id = OrgId::new(7);
  let org_prefix = conn_lease_org_prefix(org_id);
  for scope in scope_li() {
    assert!(conn_lease_scope_prefix(scope).starts_with(&org_prefix));
  }
  let other = conn_lease_org_prefix(OrgId::new(8));
  assert_ne!(org_prefix, other);
  assert!(!other.starts_with(&org_prefix));
}

#[test]
fn connection_quota_slice_stays_outside_the_org_stream_range() {
  let lease = conn_lease_key(
    ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    },
    NodeId::new(3).expect("non-zero"),
  );
  // A lease update must not invalidate the org snapshot cache.
  assert!(!is_org_key(&lease));
  assert_eq!(org_id_of(&lease), None);
  let range = org_stream_range();
  let end = match &range.end {
    KeyBound::Excluded(end) => end,
    _ => panic!("org stream must have an excluded end"),
  };
  assert!(lease.as_slice() >= end.as_slice());
  assert!(OrgStream::invalidation(&lease, Tso::new(1)).is_none());
}

#[test]
fn malformed_connection_quota_key_is_rejected() {
  let fence = conn_lease_fence_key(ConnLeaseScope::Org {
    org_id: OrgId::new(7),
  });
  let mut truncated = fence.clone();
  truncated.pop();
  assert_eq!(parse_conn_lease_key(&truncated), None);
  let mut bad_node = truncated;
  bad_node.push(b's');
  bad_node.extend_from_slice(&0_u64.to_be_bytes());
  assert_eq!(parse_conn_lease_key(&bad_node), None);
}

#[test]
fn sys_org_role_uses_fixed_tag_offset_and_rejects_trailing_bytes() {
  use anydb_org::{
    org_role_main_prefix, org_role_member_key, org_role_member_rev_key, parse_role_key,
  };
  use anydb_tuple::{ID_LEN, PREFIX_LEN};

  let org_id = OrgId::new(7);
  let role_id = RoleId::new(11);
  let member_id = RoleId::new(12);
  let tag_offset = PREFIX_LEN + ID_LEN;

  let role_main = org_role_key(org_id, EngineKind::Pg, role_id);
  let role_name = org_role_name_key(org_id, EngineKind::Pg, "app");
  let role_prefix = org_role_main_prefix(org_id, EngineKind::Pg);
  let fwd_member = org_role_member_key(org_id, EngineKind::Pg, role_id, member_id);
  let rev_member = org_role_member_rev_key(org_id, EngineKind::Pg, member_id, role_id);

  assert_eq!(role_main[tag_offset], b'r');
  assert_eq!(role_name[tag_offset], b'n');
  assert_eq!(role_prefix[tag_offset], b'r');
  assert_eq!(fwd_member[tag_offset], b'm');
  assert_eq!(rev_member[tag_offset], b'x');
  assert!(role_main.starts_with(&role_prefix));
  assert_eq!(role_main[tag_offset + 1], EngineKind::Pg as u8);
  assert_eq!(role_name[tag_offset + 1], EngineKind::Pg as u8);
  assert_eq!(fwd_member[tag_offset + 1], EngineKind::Pg as u8);
  assert_eq!(rev_member[tag_offset + 1], EngineKind::Pg as u8);

  assert_eq!(
    parse_role_key(&role_main),
    Some((org_id, EngineKind::Pg, role_id))
  );
  let mut dirty_role = role_main;
  dirty_role.push(0);
  assert_eq!(parse_role_key(&dirty_role), None);

  let mut dirty_destroy = org_destroy_key(org_id);
  dirty_destroy.push(0);
  assert_eq!(parse_org_destroy_key(&dirty_destroy), None);

  let mut dirty_db = db_resource_key(org_id, DatabaseId::new(5));
  dirty_db.push(0);
  assert_eq!(parse_db_resource_key(&dirty_db), None);

  let mut dirty_retire = db_retire_key(org_id, EngineKind::Pg, DatabaseId::new(5), 9);
  dirty_retire.push(0);
  assert_eq!(parse_db_retire_key(&dirty_retire), None);
}
