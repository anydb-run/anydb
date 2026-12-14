//! Reserved `<prefix>_sys` tenant key layout and CDC projection.

use anydb_base::{DatabaseId, EngineKind, KeyBound, KeyspaceLayout, NodeId, RoleId, TenantId, Tso};
use anydb_catalog::{META_STREAM_END, is_meta_key};
use anydb_tenant::{
  ConnLeaseRow, ConnLeaseScope, SYS_CONN_LEASE, SYS_TENANT, SYS_TENANT_ACL, SYS_TENANT_ACL_DOC,
  SYS_TENANT_ALLOC, SYS_TENANT_BINDING, SYS_TENANT_ROLE, TENANT_TABLE_END,
  TenantInvalidationTarget, TenantStream, acl_doc_key, acl_key, acl_prefix, conn_lease_fence_key,
  conn_lease_key, conn_lease_scope_prefix, conn_lease_tenant_prefix, engine_alloc_key,
  engine_alloc_prefix, is_tenant_key, parse_conn_lease_key, platform_binding_key,
  platform_binding_prefix, tenant_id_of, tenant_key, tenant_name_key, tenant_prefix,
  tenant_role_key, tenant_role_name_key, tenant_role_prefix, tenant_stream_range,
};

#[test]
fn tenant_key_leads_with_the_tenant_id() {
  let tenant_id = TenantId::new(42);
  for key in [
    tenant_key(tenant_id),
    engine_alloc_key(tenant_id, EngineKind::MariaDb),
    tenant_role_key(tenant_id, EngineKind::Oracle, RoleId::new(11)),
    acl_key(tenant_id, EngineKind::Valkey, RoleId::new(11), "~orders:*"),
    platform_binding_key(tenant_id, EngineKind::Pg, RoleId::new(11)),
  ] {
    assert!(is_tenant_key(&key));
    assert_eq!(tenant_id_of(&key), Some(tenant_id));
  }
  // A truncated key and a missing record separator are not tenant keys.
  assert!(!is_tenant_key(b"t\x80\x00\x00\x00\x00\x00\x00\x0f_r"));
  assert!(!is_tenant_key(b"t\x80\x00\x00\x00\x00\x00\x00\x0f_i\x00"));
  // The tenant-name index carries its owner in the value, not the key.
  assert!(is_tenant_key(&tenant_name_key("acme")));
  assert_eq!(tenant_id_of(&tenant_name_key("acme")), None);
}

#[test]
fn tenant_and_engine_key_never_collides() {
  let tenant_id = TenantId::new(7);
  let alloc = engine_alloc_key(tenant_id, EngineKind::Pg);
  let other_alloc = engine_alloc_key(tenant_id, EngineKind::MariaDb);
  assert_ne!(alloc, other_alloc);
  assert!(alloc.starts_with(&engine_alloc_prefix(tenant_id)));

  let role = tenant_role_key(tenant_id, EngineKind::Pg, RoleId::new(11));
  assert_ne!(
    role,
    tenant_role_key(tenant_id, EngineKind::Pg, RoleId::new(12))
  );
  assert_ne!(role, tenant_role_name_key(tenant_id, EngineKind::Pg, "app"));
  assert!(role.starts_with(&tenant_role_prefix(tenant_id)));

  let acl = acl_key(tenant_id, EngineKind::Valkey, RoleId::new(11), "~a:*");
  assert_ne!(
    acl,
    acl_key(tenant_id, EngineKind::Valkey, RoleId::new(11), "~b:*")
  );
  assert!(acl.starts_with(&acl_prefix(tenant_id)));

  let binding = platform_binding_key(tenant_id, EngineKind::Pg, RoleId::new(11));
  assert_ne!(
    binding,
    platform_binding_key(tenant_id, EngineKind::MariaDb, RoleId::new(11))
  );
  assert!(binding.starts_with(&platform_binding_prefix(tenant_id)));
}

#[test]
fn tenant_prefix_stays_inside_the_reserved_table_range() {
  assert_eq!(SYS_TENANT, 16);
  assert_eq!(SYS_TENANT_ALLOC, 17);
  assert_eq!(SYS_TENANT_ROLE, 18);
  assert_eq!(SYS_TENANT_ACL, 19);
  assert_eq!(SYS_TENANT_BINDING, 20);
  assert_eq!(SYS_TENANT_ACL_DOC, 21);
  assert_eq!(TENANT_TABLE_END, 22);
  assert_eq!(SYS_CONN_LEASE, 71);
  assert_eq!(META_STREAM_END, 66);
  for key in [tenant_prefix(), engine_alloc_prefix(TenantId::new(1))] {
    assert!(is_tenant_key(&key));
  }
}

#[test]
fn tenant_key_stays_in_the_catalog_metadata_window() {
  let tenant_id = TenantId::new(7);
  for key in [
    tenant_key(tenant_id),
    tenant_name_key("acme"),
    engine_alloc_key(tenant_id, EngineKind::Pg),
    tenant_role_key(tenant_id, EngineKind::Pg, RoleId::new(11)),
    acl_key(tenant_id, EngineKind::Pg, RoleId::new(11), "~x"),
    platform_binding_key(tenant_id, EngineKind::Pg, RoleId::new(11)),
    acl_doc_key(tenant_id, EngineKind::Valkey, 2, "~b:*"),
  ] {
    assert!(is_meta_key(&key));
  }
  // A hot quota slice must stay outside the CDC metadata window.
  assert!(!is_meta_key(&conn_lease_key(
    ConnLeaseScope::Tenant { tenant_id },
    NodeId::new(1).expect("non-zero")
  )));
}

#[test]
fn tenant_stream_range_excludes_table_end_index_key() {
  let range = tenant_stream_range();
  let (begin, end) = match (&range.begin, &range.end) {
    (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin, end),
    _ => panic!("tenant stream must be a half-open range"),
  };
  let tenant = tenant_key(TenantId::new(7));
  let alloc = engine_alloc_key(TenantId::new(7), EngineKind::Oracle);
  let role = tenant_role_key(TenantId::new(7), EngineKind::Pg, RoleId::new(11));
  let acl = acl_key(TenantId::new(7), EngineKind::Valkey, RoleId::new(11), "~x");
  let binding = platform_binding_key(TenantId::new(7), EngineKind::Pg, RoleId::new(11));
  for key in [&tenant, &alloc, &role, &acl, &binding] {
    assert!(key.as_slice() >= begin.as_slice() && key.as_slice() < end.as_slice());
  }
  // Index keys of the exclusive end table sort above the nine-byte bound.
  let mut end_index = Vec::new();
  end_index.push(b't');
  end_index.extend_from_slice(&anydb_tuple::encode_i64(TENANT_TABLE_END));
  end_index.extend_from_slice(b"_i");
  assert!(end_index.as_slice() >= end.as_slice());
  let msg = TenantStream::invalidation(&role, Tso::new(99)).expect("tenant row must invalidate");
  assert_eq!(
    msg.target,
    TenantInvalidationTarget::Tenant(TenantId::new(7))
  );
  assert_eq!(msg.commit_ts, Tso::new(99));
  assert!(TenantStream::invalidation(b"foreign", Tso::new(1)).is_none());
}

#[test]
fn tenant_name_row_invalidates_its_name_hash() {
  let key = tenant_name_key("acme");
  let msg = TenantStream::invalidation(&key, Tso::new(7)).expect("name row must invalidate");
  assert_eq!(
    msg.target,
    TenantInvalidationTarget::NameHash(ihash::hash64(b"acme"))
  );
  assert_eq!(msg.commit_ts, Tso::new(7));
}

#[test]
fn tenant_child_row_invalidates_the_tenant() {
  let tenant_id = TenantId::new(7);
  for key in [
    engine_alloc_key(tenant_id, EngineKind::Pg),
    tenant_role_key(tenant_id, EngineKind::Pg, RoleId::new(1)),
    tenant_role_name_key(tenant_id, EngineKind::Pg, "app"),
    acl_key(tenant_id, EngineKind::Pg, RoleId::new(1), "~x"),
    platform_binding_key(tenant_id, EngineKind::Pg, RoleId::new(1)),
  ] {
    let msg = TenantStream::invalidation(&key, Tso::new(3)).expect("child row must invalidate");
    assert_eq!(msg.target, TenantInvalidationTarget::Tenant(tenant_id));
  }
}

#[test]
fn sys_keyspace_name_is_derived_from_the_configured_prefix() {
  let layout = KeyspaceLayout::new("prod_a").expect("valid prefix");
  assert_eq!(layout.sys_name().as_str(), "prod_a_sys");
}

fn scope_li() -> Vec<ConnLeaseScope> {
  let tenant_id = TenantId::new(7);
  vec![
    ConnLeaseScope::Tenant { tenant_id },
    ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::MariaDb,
    },
    ConnLeaseScope::Database {
      tenant_id,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(9),
    },
    ConnLeaseScope::Role {
      tenant_id,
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
    assert!(!is_tenant_key(&prefix));
    assert_eq!(tenant_id_of(&slice), None);
  }
}

#[test]
fn connection_quota_prefix_covers_every_scope_of_a_tenant() {
  let tenant_id = TenantId::new(7);
  let tenant_prefix = conn_lease_tenant_prefix(tenant_id);
  for scope in scope_li() {
    assert!(conn_lease_scope_prefix(scope).starts_with(&tenant_prefix));
  }
  let other = conn_lease_tenant_prefix(TenantId::new(8));
  assert_ne!(tenant_prefix, other);
  assert!(!other.starts_with(&tenant_prefix));
}

#[test]
fn connection_quota_slice_stays_outside_the_tenant_stream_range() {
  let lease = conn_lease_key(
    ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    },
    NodeId::new(3).expect("non-zero"),
  );
  // A lease update must not invalidate the tenant snapshot cache.
  assert!(!is_tenant_key(&lease));
  assert_eq!(tenant_id_of(&lease), None);
  let range = tenant_stream_range();
  let end = match &range.end {
    KeyBound::Excluded(end) => end,
    _ => panic!("tenant stream must have an excluded end"),
  };
  assert!(lease.as_slice() >= end.as_slice());
  assert!(TenantStream::invalidation(&lease, Tso::new(1)).is_none());
}

#[test]
fn malformed_connection_quota_key_is_rejected() {
  let fence = conn_lease_fence_key(ConnLeaseScope::Tenant {
    tenant_id: TenantId::new(7),
  });
  let mut truncated = fence.clone();
  truncated.pop();
  assert_eq!(parse_conn_lease_key(&truncated), None);
  let mut bad_node = truncated;
  bad_node.push(b's');
  bad_node.extend_from_slice(&0_u64.to_be_bytes());
  assert_eq!(parse_conn_lease_key(&bad_node), None);
}
