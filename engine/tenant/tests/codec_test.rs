//! Tenant, allocation, role and ACL value round-trips.
//!
//! Every protocol verifier must survive persistence unchanged, while `Debug`
//! must never render the verifier bytes.

use anydb_base::{
  AuthCredential, CredentialKind, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling,
};
use anydb_tenant::{
  AclRecord, ConnLeaseSlice, EnabledEngineSet, EngineAllocation, PlatformRoleBinding, TenantMeta,
  TenantRole,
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

fn tenant_meta() -> TenantMeta {
  TenantMeta {
    tenant_id: TenantId::new(7),
    name: "acme".into(),
    timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
    max_conn: 64,
    require_tls: true,
    enabled_engine_set: EnabledEngineSet::ALL,
  }
}

fn role(credential: AuthCredential) -> TenantRole {
  TenantRole {
    tenant_id: TenantId::new(7),
    role_id: RoleId::new(11),
    engine: EngineKind::Pg,
    name: "app".into(),
    credential,
    scope: RoleScope::DatabaseScoped,
    can_login: true,
    bypass_rls: false,
    can_replicate: true,
    conn_limit: 8,
    timeout_ceiling: TimeoutCeiling::strict_multi_tenant(),
  }
}

fn acl(credential: AuthCredential) -> AclRecord {
  AclRecord {
    tenant_id: TenantId::new(7),
    engine: EngineKind::Valkey,
    role_id: RoleId::new(11),
    pattern: "~orders:*".into(),
    flag: 0b1011,
    credential,
  }
}

#[test]
fn tenant_meta_round_trips_every_policy_field() {
  let meta = tenant_meta();
  assert_eq!(
    TenantMeta::decode(&meta.encode().expect("encode")).expect("decode"),
    meta
  );
}

#[test]
fn engine_allocation_round_trips() {
  let allocation = EngineAllocation::new(TenantId::new(7), EngineKind::MariaDb, 0x00ab_cdef, 32);
  assert_eq!(
    EngineAllocation::decode(&allocation.encode().expect("encode")).expect("decode"),
    allocation
  );
}

#[test]
fn platform_role_binding_round_trips_with_its_engine() {
  let binding = PlatformRoleBinding {
    tenant_id: TenantId::new(7),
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
fn every_protocol_verifier_round_trips_on_role_and_acl() {
  for credential in credential_li() {
    let role = role(credential.clone());
    assert_eq!(
      TenantRole::decode(&role.encode().expect("encode role")).expect("decode role"),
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
  let decoded = TenantRole::decode(&raw).expect("decode");
  assert_eq!(decoded.credential.kind(), CredentialKind::Ed25519);
  assert_eq!(decoded.credential.byte_len(), 32);
}

#[test]
fn malformed_value_is_rejected() {
  let raw = tenant_meta().encode().expect("encode");
  assert!(TenantMeta::decode(&raw[..raw.len() - 1]).is_err());

  let mut bad_format = raw.clone();
  bad_format[0] = 9;
  assert!(TenantMeta::decode(&bad_format).is_err());

  let mut bad_role = role(AuthCredential::ScramSha256(vec![1, 2, 3]))
    .encode()
    .expect("encode");
  // The credential tag sits after the six-word ceiling and before the
  // three-byte verifier payload.
  let tag_pos = bad_role.len() - 3 - 4 - 1;
  bad_role[tag_pos] = 0xff;
  assert!(TenantRole::decode(&bad_role).is_err());
}

#[test]
fn enabled_engine_set_rejects_unknown_high_bits() {
  assert_eq!(EnabledEngineSet::try_from_raw(0xF0), None);
  assert_eq!(
    EnabledEngineSet::try_from_raw(EnabledEngineSet::ALL.raw()),
    Some(EnabledEngineSet::ALL)
  );

  let mut raw = tenant_meta().encode().expect("encode");
  let last = raw.len() - 1;
  raw[last] = 0xF0;
  assert!(TenantMeta::decode(&raw).is_err());
}

#[test]
fn connection_quota_slice_round_trips() {
  let slice = ConnLeaseSlice {
    tenant_id: TenantId::new(7),
    engine: EngineKind::Valkey,
    node_id: 42,
    granted: 128,
    expires_at_ms: 1_700_000_000_000,
  };
  assert_eq!(
    ConnLeaseSlice::decode(&slice.encode().expect("encode")).expect("decode"),
    slice
  );
}
