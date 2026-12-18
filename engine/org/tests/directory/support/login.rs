//! Durable login and lease fixtures shared across catalog and auth tests.

use anydb_base::{
  AuthCredential, EngineKind, LeaseOwnerId, NodeId, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_org::{
  AclRecord, ConnLeaseScope, EnabledEngineSet, EngineAllocation, LeaseReq, OrgMeta, OrgRole,
  OrgSnapshot, PlatformRoleBinding,
};

pub struct SnapSpec<'a> {
  pub org_id: u64,
  pub name: &'a str,
  pub role_name: &'a str,
  pub with_role: bool,
  pub with_acl: bool,
  pub with_binding: bool,
}

fn credential() -> AuthCredential {
  AuthCredential::ScramSha256(b"verifier".to_vec())
}

pub fn login_req<'a>(
  engine: EngineKind,
  role_name: &'a str,
  database_name: &'a str,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine,
    role_name,
    database_name,
    org_hint: None,
    sni_host: None,
    is_tls: false,
    default_org: None,
  }
}

pub fn snapshot_of(spec: &SnapSpec<'_>) -> OrgSnapshot {
  let org_id = OrgId::new(spec.org_id);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: spec.name.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Pg, 1, 0)],
    role_li: if spec.with_role {
      vec![OrgRole {
        user_id: None,
        org_id,
        role_id: RoleId::new(3),
        engine: EngineKind::Pg,
        pg_oid: 0,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        name: spec.role_name.into(),
        credential: credential(),
        scope: RoleScope::DatabaseScoped,
        can_login: true,
        bypass_rls: false,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
        timeout_ceiling: TimeoutCeiling::default(),
      }]
    } else {
      Vec::new()
    },
    acl_li: if spec.with_acl {
      vec![AclRecord {
        org_id,
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        pattern: "~orders:*".into(),
        flag: 1,
        credential: credential(),
      }]
    } else {
      Vec::new()
    },
    binding_li: if spec.with_binding {
      vec![PlatformRoleBinding {
        org_id,
        engine: EngineKind::Pg,
        role_id: RoleId::new(3),
        scope: RoleScope::OrgAdmin,
        enabled: true,
      }]
    } else {
      Vec::new()
    },
    user_li: Vec::new(),
    grant_li: Vec::new(),
  }
}

pub fn auth_snapshot(org_cap: u32, alloc_cap: u32, role_limit: i32) -> OrgSnapshot {
  let mut snapshot = snapshot_of(&SnapSpec {
    org_id: 7,
    name: "acme",
    role_name: "app",
    with_role: true,
    with_acl: false,
    with_binding: false,
  });
  snapshot.meta.max_conn = org_cap;
  snapshot.allocation_li[0].max_conn = alloc_cap;
  if let Some(role) = snapshot.role_li.first_mut() {
    role.conn_limit = role_limit;
  }
  snapshot
}

pub fn login_snapshot() -> OrgSnapshot {
  let org_id = OrgId::new(7);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: "acme".into(),
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
      max_conn: 32,
      require_tls: false,
      suspended: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    commit_ts: Tso::new(1),
    allocation_li: EngineKind::ALL
      .into_iter()
      .map(|engine| EngineAllocation::new(org_id, engine, engine as u32 + 1, 16))
      .collect(),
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
      credential: credential(),
      scope: RoleScope::OrgAdmin,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: 8,
      valid_until_us: Some(1_700_000_000_000_000),
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: Vec::new(),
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

pub fn lease_req(
  scope: ConnLeaseScope,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  ttl_ms: u64,
  global_cap: u32,
) -> LeaseReq {
  LeaseReq {
    scope,
    node_id,
    owner_id,
    min_granted: 1,
    max_granted: 2,
    ttl_ms,
    global_cap,
  }
}
