//! Org, allocation, role and ACL value round-trips.
//!
//! Every protocol verifier must survive persistence unchanged, while `Debug`
//! must never render the verifier bytes.

use anydb_base::{
  AuthCredential, CredentialKind, DatabaseId, EngineKind, LeaseOwnerId, NodeId, OrgId, RoleId,
  RoleScope, TimeoutCeiling, Tso,
};
use anydb_org::{
  AclRecord, ConnLeaseScope, ConnLeaseSlice, DbResource, DbRetirePhase, DbRetireTask,
  EnabledEngineSet, EngineAllocation, Error, OrgMeta, OrgMetaRow, OrgRole, PlatformRoleBinding,
};

fn credential_li() -> Vec<AuthCredential> {
  vec![
    AuthCredential::None,
    AuthCredential::ScramSha256(b"scram-stored-key".to_vec()),
    AuthCredential::MysqlNative([0x11; 20]),
    AuthCredential::CachingSha2(b"sha2$digest".to_vec()),
    AuthCredential::Ed25519([0x22; 32]),
    AuthCredential::OracleVerifier(b"o5logon".to_vec()),
    AuthCredential::ValkeySha256([0x33; 32]),
  ]
}

fn org_meta() -> OrgMeta {
  OrgMeta {
    org_id: OrgId::new(7),
    name: "acme".into(),
    timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    max_conn: 64,
    require_tls: true,
    suspended: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  }
}

fn role(credential: AuthCredential) -> OrgRole {
  OrgRole {
    user_id: None,
    org_id: OrgId::new(7),
    role_id: RoleId::new(11),
    engine: EngineKind::Pg,
    pg_oid: 0,
    allowed_db_id: None,
    can_create_db: false,
    can_create_role: false,
    name: "app".into(),
    credential,
    scope: RoleScope::DatabaseScoped,
    can_login: true,
    bypass_rls: false,
    can_replicate: true,
    conn_limit: 8,
    valid_until_us: Some(1_700_000_000_000_000),
    timeout_ceiling: TimeoutCeiling::strict_multi_org(),
  }
}

fn acl(credential: AuthCredential) -> AclRecord {
  AclRecord {
    org_id: OrgId::new(7),
    engine: EngineKind::Valkey,
    role_id: RoleId::new(11),
    pattern: "~orders:*".into(),
    flag: 0b1011,
    credential,
  }
}

#[test]
fn org_meta_round_trip_every_policy_field() {
  let meta = org_meta();
  let row = OrgMetaRow {
    meta: meta.clone(),
    commit_ts: Tso::ZERO,
  };
  assert_eq!(
    OrgMetaRow::decode(&row.encode().expect("encode"))
      .expect("decode")
      .meta,
    meta
  );
}

#[test]
fn org_meta_row_round_trip_with_commit_ts() {
  let row = OrgMetaRow {
    meta: org_meta(),
    commit_ts: Tso::new(1_000),
  };
  assert_eq!(
    OrgMetaRow::decode(&row.encode().expect("encode")).expect("decode"),
    row
  );
}

#[test]
fn org_name_rejects_empty_and_at_sign() {
  for name in ["", "app@acme"] {
    let mut meta = org_meta();
    meta.name = name.into();
    let row = OrgMetaRow {
      meta,
      commit_ts: Tso::ZERO,
    };
    assert!(matches!(row.encode(), Err(Error::CorruptValue)));
  }
}

#[test]
fn role_name_and_connection_limit_are_validated() {
  for name in ["", "app@acme"] {
    let mut role = role(AuthCredential::None);
    role.name = name.into();
    assert!(matches!(role.encode(), Err(Error::CorruptValue)));
  }
  let mut role = role(AuthCredential::None);
  role.conn_limit = -2;
  assert!(matches!(role.encode(), Err(Error::CorruptValue)));
}

#[test]
fn engine_allocation_round_trip() {
  let allocation = EngineAllocation::new(OrgId::new(7), EngineKind::MariaDb, 0x00ab_cdef, 32);
  assert_eq!(
    EngineAllocation::decode(&allocation.encode().expect("encode")).expect("decode"),
    allocation
  );
}

#[test]
fn platform_role_binding_round_trip_with_its_engine() {
  let binding = PlatformRoleBinding {
    org_id: OrgId::new(7),
    engine: EngineKind::Oracle,
    role_id: RoleId::new(11),
    scope: RoleScope::ClusterSuperuser,
    enabled: true,
  };
  assert_eq!(
    PlatformRoleBinding::decode(&binding.encode().expect("encode")).expect("decode"),
    binding
  );
}

#[test]
fn every_protocol_verifier_round_trip_on_role_and_acl() {
  for credential in credential_li() {
    let role = role(credential.clone());
    assert_eq!(
      OrgRole::decode(&role.encode().expect("encode role")).expect("decode role"),
      role
    );

    let record = acl(credential);
    assert_eq!(
      AclRecord::decode(&record.encode().expect("encode acl")).expect("decode acl"),
      record
    );
  }
}

#[test]
fn debug_never_renders_the_verifier() {
  for credential in credential_li() {
    let leak = format!("{:?}", credential_raw(&credential));
    for debug in [
      format!("{credential:?}"),
      format!("{:?}", role(credential.clone())),
      format!("{:?}", acl(credential)),
    ] {
      assert!(!debug.contains(&leak), "credential bytes leaked: {debug}");
    }
  }

  let secret = b"plaintext-do-not-print";
  let credential = AuthCredential::ScramSha256(secret.to_vec());
  for debug in [
    format!("{credential:?}"),
    format!("{:?}", role(credential.clone())),
    format!("{:?}", acl(credential)),
  ] {
    assert!(!debug.contains("plaintext-do-not-print"));
    assert!(debug.contains("ScramSha256"));
  }
}

fn credential_raw(credential: &AuthCredential) -> &[u8] {
  match credential {
    AuthCredential::None => &[],
    AuthCredential::ScramSha256(raw)
    | AuthCredential::CachingSha2(raw)
    | AuthCredential::OracleVerifier(raw) => raw.as_slice(),
    AuthCredential::MysqlNative(raw) => raw.as_slice(),
    AuthCredential::Ed25519(raw) | AuthCredential::ValkeySha256(raw) => raw.as_slice(),
  }
}

#[test]
fn role_value_keeps_the_credential_kind_and_length() {
  let raw = role(AuthCredential::Ed25519([9; 32]))
    .encode()
    .expect("encode");
  let decoded = OrgRole::decode(&raw).expect("decode");
  assert_eq!(decoded.credential.kind(), CredentialKind::Ed25519);
  assert_eq!(decoded.credential.byte_len(), 32);
}

#[test]
fn malformed_value_is_rejected() {
  let row = OrgMetaRow {
    meta: org_meta(),
    commit_ts: Tso::ZERO,
  };
  let raw = row.encode().expect("encode");
  // Dropping one byte leaves a seven-byte commit watermark.
  assert!(OrgMetaRow::decode(&raw[..raw.len() - 1]).is_err());

  let mut bad_format = raw.clone();
  bad_format[0] = 9;
  assert!(OrgMetaRow::decode(&bad_format).is_err());

  let mut bad_role = role(AuthCredential::ScramSha256(vec![1, 2, 3]))
    .encode()
    .expect("encode");
  // The credential tag sits after the timeout ceiling and before the
  // three-byte verifier payload.
  let tag_pos = bad_role.len() - 3 - 4 - 1;
  bad_role[tag_pos] = 0xff;
  assert!(OrgRole::decode(&bad_role).is_err());
}

#[test]
fn enabled_engine_set_rejects_unknown_high_bit() {
  assert_eq!(EnabledEngineSet::try_from_raw(0xF0), None);
  assert_eq!(
    EnabledEngineSet::try_from_raw(EnabledEngineSet::ALL.raw()),
    Some(EnabledEngineSet::ALL)
  );

  let row = OrgMetaRow {
    meta: org_meta(),
    commit_ts: Tso::ZERO,
  };
  let mut raw = row.encode().expect("encode");
  // The engine bit set sits just before the eight-byte commit watermark.
  let engine_pos = raw.len() - 9;
  raw[engine_pos] = 0xF0;
  assert!(OrgMetaRow::decode(&raw).is_err());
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
fn connection_quota_slice_round_trip_for_every_scope() {
  for scope in scope_li() {
    let slice = ConnLeaseSlice {
      scope,
      node_id: NodeId::new(42).expect("non-zero"),
      owner_id: LeaseOwnerId::new([7; 16]),
      granted: 128,
      expires_at_ms: 1_700_000_000_000,
    };
    assert_eq!(
      ConnLeaseSlice::decode(&slice.encode().expect("encode")).expect("decode"),
      slice
    );
  }
}

#[test]
fn connection_quota_slice_expiry_uses_pd_time() {
  let slice = ConnLeaseSlice {
    scope: ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    },
    node_id: NodeId::new(1).expect("non-zero"),
    owner_id: LeaseOwnerId::default(),
    granted: 1,
    expires_at_ms: 1_000,
  };
  assert!(slice.is_live(999));
  assert!(!slice.is_live(1_000));
  assert!(!slice.is_live(1_001));
}

#[test]
fn db_resource_and_retire_task_round_trip() {
  let resource = DbResource {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(9),
    namespace: 3,
    engine: EngineKind::Valkey,
    name: "shop".into(),
    generation: 11,
    retired_at: Some(Tso::new(77)),
  };
  assert_eq!(
    DbResource::decode(&resource.encode().expect("encode")).expect("decode"),
    resource
  );
  let task = DbRetireTask {
    org_id: OrgId::new(7),
    engine: EngineKind::Valkey,
    db_id: DatabaseId::new(9),
    generation: 11,
    phase: DbRetirePhase::Cleanup,
    cursor: vec![1, 2, 3],
  };
  assert_eq!(
    DbRetireTask::decode(&task.encode().expect("encode")).expect("decode"),
    task
  );
  assert!(DbResource::decode(&[0xff]).is_err());
  assert!(DbRetireTask::decode(&[0xff]).is_err());
}
