//! Reserved `<prefix>_sys` tenant key layout and CDC projection.

use anydb_base::{EngineKind, KeyBound, KeyspaceLayout, TenantId};
use anydb_catalog::is_meta_key;
use anydb_tenant::{
  SYS_TENANT, SYS_TENANT_ACL, SYS_TENANT_ALLOC, SYS_TENANT_BINDING, SYS_TENANT_ROLE,
  TENANT_TABLE_END, TenantStream, acl_key, acl_prefix, engine_alloc_key, engine_alloc_prefix,
  is_tenant_key, platform_binding_key, platform_binding_prefix, tenant_id_of, tenant_key,
  tenant_prefix, tenant_role_key, tenant_role_prefix, tenant_stream_range,
};

#[test]
fn tenant_key_leads_with_the_tenant_id() {
  let tenant_id = TenantId::new(42);
  for key in [
    tenant_key(tenant_id),
    engine_alloc_key(tenant_id, EngineKind::MariaDb),
    tenant_role_key(tenant_id, EngineKind::Oracle, 11),
    acl_key(tenant_id, EngineKind::Valkey, 11, "~orders:*"),
    platform_binding_key(tenant_id, 11),
  ] {
    assert!(is_tenant_key(&key));
    assert_eq!(tenant_id_of(&key), Some(tenant_id));
  }
  assert!(!is_tenant_key(b"t\x80\x00\x00\x00\x00\x00\x00\x0f_r"));
}

#[test]
fn tenant_and_engine_key_never_collide() {
  let tenant_id = TenantId::new(7);
  let alloc = engine_alloc_key(tenant_id, EngineKind::Pg);
  let other_alloc = engine_alloc_key(tenant_id, EngineKind::MariaDb);
  assert_ne!(alloc, other_alloc);
  assert!(alloc.starts_with(&engine_alloc_prefix(tenant_id)));

  let role = tenant_role_key(tenant_id, EngineKind::Pg, 11);
  assert_ne!(role, tenant_role_key(tenant_id, EngineKind::Pg, 12));
  assert!(role.starts_with(&tenant_role_prefix(tenant_id)));

  let acl = acl_key(tenant_id, EngineKind::Valkey, 11, "~a:*");
  assert_ne!(acl, acl_key(tenant_id, EngineKind::Valkey, 11, "~b:*"));
  assert!(acl.starts_with(&acl_prefix(tenant_id)));

  let binding = platform_binding_key(tenant_id, 11);
  assert_ne!(binding, platform_binding_key(tenant_id, 12));
  assert!(binding.starts_with(&platform_binding_prefix(tenant_id)));
}

#[test]
fn tenant_prefix_stays_inside_the_reserved_table_range() {
  assert_eq!(SYS_TENANT, 16);
  assert_eq!(SYS_TENANT_ALLOC, 17);
  assert_eq!(SYS_TENANT_ROLE, 18);
  assert_eq!(SYS_TENANT_ACL, 19);
  assert_eq!(SYS_TENANT_BINDING, 20);
  assert_eq!(TENANT_TABLE_END, 21);
  for key in [tenant_prefix(), engine_alloc_prefix(TenantId::new(1))] {
    assert!(is_tenant_key(&key));
  }
}

#[test]
fn tenant_key_stays_in_the_catalog_metadata_window() {
  let tenant_id = TenantId::new(7);
  for key in [
    tenant_key(tenant_id),
    engine_alloc_key(tenant_id, EngineKind::Pg),
    tenant_role_key(tenant_id, EngineKind::Pg, 11),
    acl_key(tenant_id, EngineKind::Pg, 11, "~x"),
    platform_binding_key(tenant_id, 11),
  ] {
    assert!(is_meta_key(&key));
  }
}

#[test]
fn tenant_stream_range_and_invalidation_cover_the_tenant_table_range() {
  let range = tenant_stream_range();
  let (begin, end) = match (&range.begin, &range.end) {
    (KeyBound::Included(begin), KeyBound::Excluded(end)) => (begin, end),
    _ => panic!("tenant stream must be a half-open range"),
  };
  let tenant = tenant_key(TenantId::new(7));
  let alloc = engine_alloc_key(TenantId::new(7), EngineKind::Oracle);
  let role = tenant_role_key(TenantId::new(7), EngineKind::Pg, 11);
  let acl = acl_key(TenantId::new(7), EngineKind::Valkey, 11, "~x");
  let binding = platform_binding_key(TenantId::new(7), 11);
  for key in [&tenant, &alloc, &role, &acl, &binding] {
    assert!(key.as_slice() >= begin.as_slice() && key.as_slice() < end.as_slice());
  }
  assert_eq!(
    TenantStream::invalidation(&role).map(|msg| msg.tenant_id),
    Some(TenantId::new(7))
  );
  assert!(TenantStream::invalidation(b"foreign").is_none());
}

#[test]
fn sys_keyspace_name_is_derived_from_the_configured_prefix() {
  let layout = KeyspaceLayout::new("prod_a").expect("valid prefix");
  assert_eq!(layout.sys_name().as_str(), "prod_a_sys");
}
