//! Whole-snapshot `<prefix>_sys` row encoding and reload.

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso};
use anydb_org::{
  AclRecord, EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot,
  PlatformRoleBinding, is_org_key, org_id_of, org_prefix, org_role_key, org_role_name_key,
};

fn snapshot() -> OrgSnapshot {
  let org_id = OrgId::new(7);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
      max_conn: 32,
      require_tls: true,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1_000),
    allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Pg, 11, 16)],
    role_li: vec![OrgRole {
      user_id: None,
      org_id,
      role_id: RoleId::new(3),
      engine: EngineKind::Pg,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: "app".into(),
      credential: AuthCredential::ScramSha256(b"verifier".to_vec()),
      scope: RoleScope::OrgAdmin,
      can_login: true,
      bypass_rls: true,
      can_replicate: false,
      conn_limit: 8,
      valid_until_us: Some(1_700_000_000_000_000),
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    }],
    acl_li: vec![AclRecord {
      org_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(3),
      pattern: "~orders:*".into(),
      flag: 7,
      credential: AuthCredential::ValkeySha256([9; 32]),
    }],
    binding_li: vec![PlatformRoleBinding {
      org_id,
      engine: EngineKind::Pg,
      role_id: RoleId::new(3),
      scope: RoleScope::ClusterSuperuser,
      enabled: true,
    }],
    user_li: Vec::new(),
    grant_li: Vec::new(),
  }
}

#[test]
fn every_snapshot_row_round_trip_through_one_keyspace_row() {
  let snapshot = snapshot();
  let row_li = snapshot.encode_row_li().expect("encode rows");
  // org main + org name + allocation + role main + role name + ACL + binding.
  assert_eq!(row_li.len(), 7);
  for (key, _) in &row_li {
    assert!(is_org_key(key));
    // The globally unique name index rows carry no org id in the key.
    if org_id_of(key).is_some() {
      assert_eq!(org_id_of(key), Some(OrgId::new(7)));
    }
  }
  assert_eq!(
    OrgSnapshot::decode_row_li(&row_li).expect("decode rows"),
    snapshot
  );
}

#[test]
fn a_foreign_key_is_rejected() {
  let row_li = vec![(b"not-a-org-row".to_vec(), Vec::new())];
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_row_of_another_org_is_rejected() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  let mut foreign_role = snapshot.role_li[0].clone();
  foreign_role.org_id = OrgId::new(9);
  row_li.push((
    org_role_key(OrgId::new(9), EngineKind::Pg, foreign_role.role_id),
    foreign_role.encode().expect("encode role"),
  ));
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_row_whose_key_and_value_disagree_is_rejected() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  let role = &snapshot.role_li[0];
  row_li.push((
    org_role_key(OrgId::new(9), EngineKind::Pg, role.role_id),
    role.encode().expect("encode role"),
  ));
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_duplicate_primary_row_is_rejected() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  let duplicate = row_li[0].clone();
  row_li.push(duplicate);
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn a_snapshot_without_a_org_row_is_rejected() {
  let row_li = snapshot()
    .encode_row_li()
    .expect("encode rows")
    .into_iter()
    .filter(|(key, _)| !key.starts_with(&org_prefix()))
    .collect::<Vec<_>>();
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn decoding_rejects_a_role_without_a_name_index_row() {
  let snapshot = snapshot();
  let name_key = org_role_name_key(OrgId::new(7), EngineKind::Pg, "app");
  let row_li = snapshot
    .encode_row_li()
    .expect("encode rows")
    .into_iter()
    .filter(|(key, _)| key.as_slice() != name_key.as_slice())
    .collect::<Vec<_>>();
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn decoding_rejects_a_name_index_row_without_a_primary_role() {
  let snapshot = snapshot();
  let role_key = org_role_key(OrgId::new(7), EngineKind::Pg, RoleId::new(3));
  let row_li = snapshot
    .encode_row_li()
    .expect("encode rows")
    .into_iter()
    .filter(|(key, _)| key.as_slice() != role_key.as_slice())
    .collect::<Vec<_>>();
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn decoding_rejects_a_name_index_row_that_disagrees_with_the_role_name() {
  let snapshot = snapshot();
  let mut row_li = snapshot.encode_row_li().expect("encode rows");
  row_li.push((
    org_role_name_key(OrgId::new(7), EngineKind::Pg, "other"),
    RoleId::new(3).get().to_be_bytes().to_vec(),
  ));
  assert!(OrgSnapshot::decode_row_li(&row_li).is_err());
}

#[test]
fn encoding_rejects_a_duplicate_child_role() {
  let mut snapshot = snapshot();
  snapshot.role_li.push(snapshot.role_li[0].clone());
  assert!(snapshot.encode_row_li().is_err());
}

#[test]
fn encoding_rejects_a_foreign_child_org() {
  let mut snapshot = snapshot();
  snapshot.allocation_li[0].org_id = OrgId::new(9);
  assert!(snapshot.encode_row_li().is_err());
}
