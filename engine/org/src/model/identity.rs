//! User, grant, role, membership and platform-binding records.

use core::fmt;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OrgId, RoleId, RoleScope, TimeoutCeiling, UserId,
};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// One organization-scoped user master record.
///
/// The record is keyed by `(org_id, user_id)`; the user id is allocated from
/// the control-plane TSO and never reused. Every login role that belongs to
/// this user carries the same `user_id` explicitly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRecord {
  /// Org owning the user.
  pub org_id: OrgId,
  /// Non-reusable user identifier inside the org.
  pub user_id: UserId,
  /// Unique display name inside the org.
  pub name: LocalHipStr<'static>,
  /// Per-user disabled flag; independent of the organization state.
  pub disabled: bool,
  /// Dedicated database of a default database login, when present.
  pub dedicated_db_id: Option<DatabaseId>,
}

impl UserRecord {
  /// Encodes the user record.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_user(self)
  }

  /// Decodes one user record.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_user(raw)
  }
}

/// One organization-scoped database access grant.
///
/// The forward row is keyed by `(org_id, db_id, user_id)` and the reverse
/// index by `(org_id, user_id, db_id)`. Both rows are written or removed in
/// the same transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DbGrant {
  /// Org owning the grant.
  pub org_id: OrgId,
  /// Database admitted by the grant.
  pub db_id: DatabaseId,
  /// User receiving the grant.
  pub user_id: UserId,
}

/// Binding of one platform-wide role into one engine namespace of an org.
///
/// Role identifiers are engine-scoped, so the binding must name the engine it
/// grants. Without the engine dimension a binding for PostgreSQL `RoleId(11)`
/// would silently widen MariaDB, Oracle and Valkey roles with the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlatformRoleBinding {
  /// Org receiving the binding.
  pub org_id: OrgId,
  /// Engine whose role namespace receives the binding.
  pub engine: EngineKind,
  /// Platform role identifier.
  pub role_id: RoleId,
  /// Administrative breadth granted inside the org.
  pub scope: RoleScope,
  /// Whether the binding is currently active.
  pub enabled: bool,
}

impl PlatformRoleBinding {
  /// Encodes the binding row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_binding(self)
  }

  /// Decodes the binding row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_binding(raw)
  }
}

/// One org-scoped login role and its protocol credential.
#[derive(Clone, PartialEq, Eq)]
pub struct OrgRole {
  /// Org owning the role namespace.
  pub org_id: OrgId,
  /// Logical role identifier.
  pub role_id: RoleId,
  /// Explicit cross-engine owner. Legacy and system roles have no implicit mapping.
  pub user_id: Option<UserId>,
  /// Protocol engine this credential verifies.
  pub engine: EngineKind,
  /// PostgreSQL OID exposed on the wire.
  pub pg_oid: u32,
  /// Role name inside the org namespace.
  pub name: LocalHipStr<'static>,
  /// Protocol verifier persisted in `<prefix>_sys`.
  pub credential: AuthCredential,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
  /// Database the role is confined to, if any.
  pub allowed_db_id: Option<DatabaseId>,
  /// Whether the role may log in.
  pub can_login: bool,
  /// `rolcreatedb` equivalent.
  pub can_create_db: bool,
  /// `rolcreaterole` equivalent.
  pub can_create_role: bool,
  /// `rolbypassrls` equivalent.
  pub bypass_rls: bool,
  /// `rolreplication` equivalent.
  pub can_replicate: bool,
  /// `rolconnlimit`; `-1` inherits the org cap and `0` forbids logins.
  pub conn_limit: i32,
  /// Coarse Unix microsecond expiry of the role, if one was configured.
  pub valid_until_us: Option<u64>,
  /// Hard upper bounds this role imposes on its own sessions.
  pub timeout_ceiling: TimeoutCeiling,
}

impl fmt::Debug for OrgRole {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The verifier is a credential, so only its kind and width are rendered.
    f.debug_struct("OrgRole")
      .field("org_id", &self.org_id)
      .field("role_id", &self.role_id)
      .field("user_id", &self.user_id)
      .field("engine", &self.engine)
      .field("pg_oid", &self.pg_oid)
      .field("name", &self.name)
      .field("credential_kind", &self.credential.kind())
      .field("credential_len", &self.credential.byte_len())
      .field("scope", &self.scope)
      .field("allowed_db_id", &self.allowed_db_id)
      .field("can_login", &self.can_login)
      .field("can_create_db", &self.can_create_db)
      .field("can_create_role", &self.can_create_role)
      .field("bypass_rls", &self.bypass_rls)
      .field("can_replicate", &self.can_replicate)
      .field("conn_limit", &self.conn_limit)
      .field("valid_until_us", &self.valid_until_us)
      .field("timeout_ceiling", &self.timeout_ceiling)
      .finish_non_exhaustive()
  }
}

impl OrgRole {
  /// Encodes the role row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_role(self)
  }

  /// Decodes the role row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_role(raw)
  }

  /// Borrows the SCRAM-SHA-256 verifier, if one is configured.
  #[inline]
  pub fn scram_verifier(&self) -> Option<&[u8]> {
    self.credential.scram_bytes()
  }

  /// Replaces the SCRAM-SHA-256 verifier; `None` disables password login.
  #[inline]
  pub fn set_scram_verifier(&mut self, raw: Option<Vec<u8>>) {
    self.credential = raw.map_or(AuthCredential::None, AuthCredential::ScramSha256);
  }
}

/// One `pg_auth_members` edge: `role_id` is granted to `member_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoleMember {
  /// Org owning the role namespace.
  pub org_id: OrgId,
  /// Protocol engine whose role namespace owns both roles.
  pub engine: EngineKind,
  /// Role being granted.
  pub role_id: RoleId,
  /// Role receiving the grant.
  pub member_id: RoleId,
  /// `admin_option`.
  pub admin_option: bool,
  /// `inherit_option`, added in PostgreSQL 16.
  pub inherit_option: bool,
  /// `set_option`, added in PostgreSQL 16.
  pub set_option: bool,
}

impl RoleMember {
  /// Encodes the membership flag bits.
  #[inline]
  pub fn encode_flag(&self) -> [u8; 3] {
    codec::encode_role_member_flag(self.admin_option, self.inherit_option, self.set_option)
  }

  /// Decodes one membership edge from its key identity and flag value.
  pub fn decode_flag(
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    member_id: RoleId,
    raw: &[u8],
  ) -> Result<Self> {
    let (admin_option, inherit_option, set_option) = codec::decode_role_member_flag(raw)?;
    Ok(Self {
      org_id,
      engine,
      role_id,
      member_id,
      admin_option,
      inherit_option,
      set_option,
    })
  }
}
