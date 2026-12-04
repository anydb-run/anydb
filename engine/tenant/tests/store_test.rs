//! Whole-snapshot `<prefix>_sys` row encoding and reload.

use anydb_base::{AuthCredential, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_tenant::{
  AclRecord, EnabledEngineSet, EngineAllocation, PlatformRoleBinding, TenantMeta, TenantRole,
  TenantSnapshot, is_tenant_key, tenant_id_of, tenant_prefix, tenant_role_key,
};

fn snapshot() -> TenantSnapshot {
  let tenant_id = TenantId::new(7);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
      max_conn: 32,
      require_tls: true,
      enabled_engines: EnabledEngineSet::ALL,
    },
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Pg, 11, 16)],
    role_li: vec![TenantRole {
      tenant_id,
      role_id: RoleId::new(3),
      engine: EngineKind::Pg,
      name: "app".into(),
      credential: AuthCredential::ScramSha256(b"verifier".to_vec()),
      scope: RoleScope::TenantAdmin,
      can_login: true,
      bypass_rls: true,
      can_replicate: false,
      conn_limit: 8,
      timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
    }],
    acl_li: vec![AclRecord {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(3),
      pattern: "~orders:*".into(),
      flags: 7,
      credential: AuthCredential::ValkeySha256([9; 32]),
    }],
    binding_li: vec![PlatformRoleBinding {
      tenant_id,
      role_id: RoleId::new(3),
      scope: RoleScope::ClusterSuperuser,
      enabled: true,
    }],
  }
}

#[test]
fn every_snapshot_row_round_trips_through_one_keyspace_row() {
  let snapshot = snapshot();
  let row_li = snapshot.encode_row_li().expect("encode rows");
  assert_eq!(row_li.len(), 5);
  for (key, _) in &row_li {
    assert!(is_tenant_key(key));
    assert_eq!(tenant_id_of(key), Some(TenantId::new(7)));
  }
  assert_eq!(
    TenantSnapshot::decode_row_li(&row_li).expect("decode rows"),
    snapshot
  );
}

#[test]
fn a_foreign_key_is_rejected() {
  let row_li = vec![(b"not-a-tenant-row".to_vec(), Vec::new())];
  assert!(TenantSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_row_of_another_tenant_is_rejected() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  let mut foreign_role = snapshot.role_li[0].clone();
  foreign_role.tenant_id = TenantId::new(9);
  row_li.push((
    tenant_role_key(TenantId::new(9), EngineKind::Pg, foreign_role.role_id.get()),
    foreign_role.encode().expect("encode role"),
  ));
  assert!(TenantSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_row_whose_key_and_value_disagree_is_rejected() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  let role = &snapshot.role_li[0];
  row_li.push((
    tenant_role_key(TenantId::new(9), EngineKind::Pg, role.role_id.get()),
    role.encode().expect("encode role"),
  ));
  assert!(TenantSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_snapshot_without_a_tenant_row_is_rejected() {
  let row_li = snapshot()
    .encode_row_li()
    .expect("encode rows")
    .into_iter()
    .filter(|(key, _)| !key.starts_with(&tenant_prefix()))
    .collect::<Vec<_>>();
  assert!(TenantSnapshot::decode_row_li(&row_li).is_err());
}
