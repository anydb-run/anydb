//! Tenant snapshots and credential material shared by the wire tests.

use anydb_base::{AuthCredential, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso};
use anydb_mariadb_proto::{AuthPlugin, sha1_digest, sha256_digest};
use anydb_tenant::{
  AclRecord, EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot,
};
use hipstr::LocalHipStr;
use rcgen::{KeyPair, PKCS_ED25519, SigningKey};

/// Login tenant of the test catalog.
pub const TENANT: &str = "acme";
/// Login role of the test catalog.
pub const USER: &str = "alice";
/// Database selected by every test login.
pub const DATABASE: &str = "appdb";
/// Plain password behind every password verifier.
pub const PASSWORD: &str = "secret";
/// Tenant identifier of the test catalog.
pub const TENANT_ID: u64 = 1;
/// Role identifier of the test account.
pub const ROLE_ID: u64 = 7;

/// One test account with its stored verifier and optional Ed25519 signer.
pub struct Identity {
  /// Verifier stored in `SYS_TENANT_ROLE`.
  pub credential: AuthCredential,
  /// Plugin the verifier requires.
  pub plugin: AuthPlugin,
  /// Private key of an Ed25519 account.
  pub signer: Option<KeyPair>,
}

impl Identity {
  /// Builds the account material of one plugin.
  pub fn new(plugin: AuthPlugin) -> Self {
    match plugin {
      AuthPlugin::MysqlNativePassword => {
        let stage1 = sha1_digest(PASSWORD.as_bytes());
        let stage2 = sha1_digest(&stage1);
        Self {
          credential: AuthCredential::MysqlNative(stage2),
          plugin,
          signer: None,
        }
      }
      AuthPlugin::CachingSha2Password => {
        let stage1 = sha256_digest(PASSWORD.as_bytes());
        let stage2 = sha256_digest(&stage1);
        Self {
          credential: AuthCredential::CachingSha2(stage2.to_vec()),
          plugin,
          signer: None,
        }
      }
      AuthPlugin::ClientEd25519 => {
        let signer = KeyPair::generate_for(&PKCS_ED25519).expect("ed25519 key");
        let mut public = [0_u8; 32];
        let raw = signer.public_key_raw();
        public.copy_from_slice(raw);
        Self {
          credential: AuthCredential::Ed25519(public),
          plugin,
          signer: Some(signer),
        }
      }
    }
  }

  /// Signs `scramble` with the account private key.
  pub fn sign(&self, scramble: &[u8]) -> Vec<u8> {
    self
      .signer
      .as_ref()
      .expect("ed25519 signer")
      .sign(scramble)
      .expect("ed25519 signature")
  }
}

/// Builds one tenant snapshot with no host ACL restriction.
pub fn snapshot(identity: &Identity) -> TenantSnapshot {
  snapshot_with_acl(identity, &[])
}

/// Builds one tenant snapshot restricted to the given host patterns.
pub fn snapshot_with_acl(identity: &Identity, pattern_li: &[&str]) -> TenantSnapshot {
  snapshot_with_statement(identity, pattern_li, 0)
}

/// Builds one tenant snapshot with an explicit tenant statement ceiling.
pub fn snapshot_with_statement(
  identity: &Identity,
  pattern_li: &[&str],
  statement_ms: u64,
) -> TenantSnapshot {
  snapshot_with_policy(identity, pattern_li, statement_ms, 0)
}

/// Builds one tenant snapshot with an explicit connection cap.
pub fn snapshot_with_limit(identity: &Identity, max_conn: u32) -> TenantSnapshot {
  snapshot_with_policy(identity, &[], 0, max_conn)
}

/// Builds one tenant snapshot with explicit role and per-host ACL credentials.
///
/// This models an account whose password is disabled at the role level and a
/// per-host record that supplies its own verifier, including a plugin that
/// differs from the role credential's plugin.
pub fn snapshot_with_credentials(
  identity: &Identity,
  role_credential: AuthCredential,
  pattern: &str,
  acl_credential: AuthCredential,
) -> TenantSnapshot {
  let mut snapshot = snapshot_with_policy(identity, &[], 0, 0);
  if let Some(role) = snapshot.role_li.first_mut() {
    role.credential = role_credential;
  }
  snapshot.acl_li = vec![AclRecord {
    tenant_id: TenantId::new(TENANT_ID),
    engine: EngineKind::MariaDb,
    role_id: RoleId::new(ROLE_ID),
    pattern: LocalHipStr::from(pattern),
    flag: 0,
    credential: acl_credential,
  }];
  snapshot
}

/// Builds one tenant snapshot with several roles sharing one credential.
///
/// The tuple is `(user, role_id, scope)`. Every role uses the supplied
/// identity verifier, so a test can log in as an administrator and a
/// least-privilege account of the same tenant.
pub fn snapshot_with_roles(
  identity: &Identity,
  role_li: &[(&str, u64, RoleScope)],
) -> TenantSnapshot {
  let tenant_id = TenantId::new(TENANT_ID);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::MariaDb);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: LocalHipStr::from(TENANT),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::MariaDb, 7, 0)],
    role_li: role_li
      .iter()
      .map(|(user, role_id, scope)| TenantRole {
        user_id: None,
        tenant_id,
        role_id: RoleId::new(*role_id),
        engine: EngineKind::MariaDb,
        pg_oid: 0,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        name: LocalHipStr::from(*user),
        credential: identity.credential.clone(),
        scope: *scope,
        can_login: true,
        bypass_rls: false,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
        timeout_ceiling: TimeoutCeiling::default(),
      })
      .collect(),
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  }
}

/// Builds one tenant snapshot from its policy fields.
fn snapshot_with_policy(
  identity: &Identity,
  pattern_li: &[&str],
  statement_ms: u64,
  max_conn: u32,
) -> TenantSnapshot {
  let tenant_id = TenantId::new(TENANT_ID);
  let role_id = RoleId::new(ROLE_ID);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::MariaDb);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: LocalHipStr::from(TENANT),
      timeout_ceiling: TimeoutCeiling {
        statement_ms,
        ..TimeoutCeiling::default()
      },
      max_conn,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::MariaDb, 7, 0)],
    role_li: vec![TenantRole {
      user_id: None,
      tenant_id,
      role_id,
      engine: EngineKind::MariaDb,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: LocalHipStr::from(USER),
      credential: identity.credential.clone(),
      scope: RoleScope::DatabaseScoped,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: pattern_li
      .iter()
      .map(|pattern| AclRecord {
        tenant_id,
        engine: EngineKind::MariaDb,
        role_id,
        pattern: LocalHipStr::from(*pattern),
        flag: 0,
        credential: AuthCredential::None,
      })
      .collect(),
    binding_li: Vec::new(),
  }
}

/// Builds one tenant snapshot with an explicit tenant, account and role scope.
pub fn snapshot_for(
  identity: &Identity,
  tenant_id: u64,
  tenant_name: &str,
  user: &str,
  role_id: u64,
  scope: RoleScope,
) -> TenantSnapshot {
  let tenant_id = TenantId::new(tenant_id);
  let role_id = RoleId::new(role_id);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::MariaDb);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: LocalHipStr::from(tenant_name),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::MariaDb, 7, 0)],
    role_li: vec![TenantRole {
      user_id: None,
      tenant_id,
      role_id,
      engine: EngineKind::MariaDb,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: LocalHipStr::from(user),
      credential: identity.credential.clone(),
      scope,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  }
}
