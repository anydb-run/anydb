//! Tenant control-plane records stored in the `<prefix>_sys` keyspace.
//!
//! A tenant owns one metadata row, one allocation per enabled protocol and any
//! number of tenant-scoped roles and ACL records. Every role and ACL record
//! carries an [`AuthCredential`] so all four wire protocols share one verifier
//! model. The raw secret bytes are never rendered by [`fmt::Debug`].

use core::fmt;

use anydb_base::{
  AuthCredential, DatabaseId, EffectiveTimeout, EngineKind, LeaseOwnerId, NodeId, RoleId,
  RoleScope, TenantId, TimeoutCeiling, TimeoutCfg, Tso, UserId, resolve_conn_limit,
};
use hipstr::LocalHipStr;

use crate::{
  codec,
  error::{Error, Result},
  key::ConnLeaseScope,
};

/// Bit set of protocol engines enabled for one tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct EnabledEngineSet(u8);

impl EnabledEngineSet {
  /// No protocol engine is enabled.
  pub const NONE: Self = Self(0);
  /// Every protocol engine is enabled.
  pub const ALL: Self = Self((1 << EngineKind::ALL.len()) - 1);

  /// Builds a set from raw bits, rejecting bits that do not name an engine.
  #[inline]
  pub const fn try_from_raw(raw: u8) -> Option<Self> {
    if raw & !Self::ALL.0 == 0 {
      Some(Self(raw))
    } else {
      None
    }
  }

  /// Raw bit representation stored in `<prefix>_sys`.
  #[inline]
  pub const fn raw(self) -> u8 {
    self.0
  }

  /// Whether `engine` is enabled.
  #[inline]
  pub const fn contains(self, engine: EngineKind) -> bool {
    self.0 & engine_bit(engine) != 0
  }

  /// Enables `engine`.
  #[inline]
  pub const fn insert(&mut self, engine: EngineKind) {
    self.0 |= engine_bit(engine);
  }
}

#[inline]
const fn engine_bit(engine: EngineKind) -> u8 {
  1 << engine as u8
}

/// One tenant and the non-bypassable policy every engine must honour.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantMeta {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Routing name carried by TLS SNI, `user@tenant` or an explicit hint.
  pub name: LocalHipStr<'static>,
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this tenant; zero means unlimited.
  pub max_conn: u32,
  /// Whether every session of this tenant must negotiate TLS.
  pub require_tls: bool,
  /// Protocol engines this tenant may log in to.
  pub enabled_engine_set: EnabledEngineSet,
}

/// One `SYS_TENANT` primary row: policy plus the commit watermark.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantMetaRow {
  /// Tenant metadata and policy.
  pub meta: TenantMeta,
  /// Commit timestamp of the transaction that wrote this row.
  pub commit_ts: Tso,
}

impl TenantMetaRow {
  /// Encodes the tenant metadata row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_tenant_row(self)
  }

  /// Decodes the tenant metadata row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_tenant_row(raw)
  }
}

/// One engine allocation of a tenant inside the shared TiKV cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineAllocation {
  /// Tenant owning the allocation.
  pub tenant_id: TenantId,
  /// Allocated protocol engine.
  pub engine: EngineKind,
  /// TiKV API v2 keyspace id resolved for the engine keyspace.
  pub keyspace_id: u32,
  /// Per-engine connection cap; zero inherits the tenant cap.
  pub max_conn: u32,
}

impl EngineAllocation {
  /// Builds one engine allocation row.
  #[inline]
  pub const fn new(
    tenant_id: TenantId,
    engine: EngineKind,
    keyspace_id: u32,
    max_conn: u32,
  ) -> Self {
    Self {
      tenant_id,
      engine,
      keyspace_id,
      max_conn,
    }
  }

  /// Encodes the allocation row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_allocation(self)
  }

  /// Decodes the allocation row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_allocation(raw)
  }
}

/// Binding of one platform-wide role into one engine namespace of a tenant.
///
/// Role identifiers are engine-scoped, so the binding must name the engine it
/// grants. Without the engine dimension a binding for PostgreSQL `RoleId(11)`
/// would silently widen MariaDB, Oracle and Valkey roles with the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlatformRoleBinding {
  /// Tenant receiving the binding.
  pub tenant_id: TenantId,
  /// Engine whose role namespace receives the binding.
  pub engine: EngineKind,
  /// Platform role identifier.
  pub role_id: RoleId,
  /// Administrative breadth granted inside the tenant.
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

/// One durable per-node connection quota slice.
///
/// The infra core reserves a slice with a TiKV TTL lease and pushes the granted
/// count to its own [`crate::TenantPlane`]; a node therefore never exceeds its
/// share even though compute nodes exchange no messages. Expiry is a PD TSO
/// physical millisecond, never a node-local wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnLeaseSlice {
  /// Quota scope counted by this slice.
  pub scope: ConnLeaseScope,
  /// Compute node holding the slice.
  pub node_id: NodeId,
  /// Process-incarnation nonce that prevents a restarted node from inheriting
  /// its previous slice.
  pub owner_id: LeaseOwnerId,
  /// Connections this node may hold inside the scope.
  pub granted: u32,
  /// PD TSO physical-millisecond expiry of the durable lease row.
  pub expires_at_ms: u64,
}

impl ConnLeaseSlice {
  /// Whether the slice is still valid at a PD TSO physical millisecond.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expires_at_ms > now_ms
  }

  /// Encodes the quota slice row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_conn_lease(self)
  }

  /// Decodes the quota slice row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_conn_lease(raw)
  }
}

/// One tenant-scoped login role and its protocol credential.
#[derive(Clone, PartialEq, Eq)]
pub struct TenantRole {
  /// Tenant owning the role namespace.
  pub tenant_id: TenantId,
  /// Logical role identifier.
  pub role_id: RoleId,
  /// Explicit cross-engine owner. Legacy and system roles have no implicit mapping.
  pub user_id: Option<UserId>,
  /// Protocol engine this credential verifies.
  pub engine: EngineKind,
  /// PostgreSQL OID exposed on the wire.
  pub pg_oid: u32,
  /// Role name inside the tenant namespace.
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
  /// `rolconnlimit`; `-1` inherits the tenant cap and `0` forbids logins.
  pub conn_limit: i32,
  /// Coarse Unix microsecond expiry of the role, if one was configured.
  pub valid_until_us: Option<u64>,
  /// Hard upper bounds this role imposes on its own sessions.
  pub timeout_ceiling: TimeoutCeiling,
}

impl fmt::Debug for TenantRole {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The verifier is a credential, so only its kind and width are rendered.
    f.debug_struct("TenantRole")
      .field("tenant_id", &self.tenant_id)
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

impl TenantRole {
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
  /// Tenant owning the role namespace.
  pub tenant_id: TenantId,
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
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
    member_id: RoleId,
    raw: &[u8],
  ) -> Result<Self> {
    let (admin_option, inherit_option, set_option) = codec::decode_role_member_flag(raw)?;
    Ok(Self {
      tenant_id,
      engine,
      role_id,
      member_id,
      admin_option,
      inherit_option,
      set_option,
    })
  }
}

/// Kind of one generic protocol ACL document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum AclDocKind {
  /// One login user with its multi-password verifiers.
  #[default]
  User = 0,
  /// One RBAC role.
  Role = 1,
  /// One key/channel selector.
  Selector = 2,
  /// One command or resource rule.
  Rule = 3,
  /// One standalone password entry.
  Password = 4,
}

impl AclDocKind {
  /// Raw discriminant stored in the key and value.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::User),
      1 => Some(Self::Role),
      2 => Some(Self::Selector),
      3 => Some(Self::Rule),
      4 => Some(Self::Password),
      _ => None,
    }
  }
}

/// One generic engine ACL document keyed by `(tenant, engine, kind, name)`.
///
/// The document carries every dynamic ACL fact the engines converge on:
/// multiple password verifiers, selectors, RBAC roles and an opaque rule
/// payload. A committed write reaches every peer through the tenant CDC stream,
/// so `ACL DIGEST` never needs an inter-node RPC.
#[derive(Clone, PartialEq, Eq)]
pub struct AclDoc {
  /// Tenant owning the document.
  pub tenant_id: TenantId,
  /// Protocol engine the document applies to.
  pub engine: EngineKind,
  /// Document kind.
  pub kind: AclDocKind,
  /// Document name inside the engine namespace.
  pub name: LocalHipStr<'static>,
  /// Multi-password verifiers of one user or password document.
  pub verifier_li: Vec<AuthCredential>,
  /// Key, channel or command selectors.
  pub selector_li: Vec<LocalHipStr<'static>>,
  /// RBAC roles granted to the document.
  pub rbac_role_li: Vec<LocalHipStr<'static>>,
  /// Opaque rule payload interpreted by the owning engine.
  pub rule_raw: Vec<u8>,
  /// Commit timestamp that produced this revision.
  pub commit_ts: Tso,
}

impl fmt::Debug for AclDoc {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // Verifiers and rule payloads are credentials, so only widths are shown.
    f.debug_struct("AclDoc")
      .field("tenant_id", &self.tenant_id)
      .field("engine", &self.engine)
      .field("kind", &self.kind)
      .field("name", &self.name)
      .field("verifier_cnt", &self.verifier_li.len())
      .field("selector_cnt", &self.selector_li.len())
      .field("rbac_role_cnt", &self.rbac_role_li.len())
      .field("rule_len", &self.rule_raw.len())
      .field("commit_ts", &self.commit_ts)
      .finish_non_exhaustive()
  }
}

impl AclDoc {
  /// Encodes the document row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_acl_doc(self)
  }

  /// Decodes the document row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_acl_doc(raw)
  }
}

/// One tenant-scoped ACL record and its protocol credential.
#[derive(Clone, PartialEq, Eq)]
pub struct AclRecord {
  /// Tenant owning the ACL namespace.
  pub tenant_id: TenantId,
  /// Protocol engine the ACL applies to.
  pub engine: EngineKind,
  /// Role or ACL user identifier.
  pub role_id: RoleId,
  /// Command, key or resource pattern.
  pub pattern: LocalHipStr<'static>,
  /// Protocol-specific permission bits.
  pub flag: u64,
  /// Verifier attached to the ACL record.
  pub credential: AuthCredential,
}

impl fmt::Debug for AclRecord {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The verifier is a credential, so only its kind and width are rendered.
    f.debug_struct("AclRecord")
      .field("tenant_id", &self.tenant_id)
      .field("engine", &self.engine)
      .field("role_id", &self.role_id)
      .field("pattern", &self.pattern)
      .field("flag", &self.flag)
      .field("credential_kind", &self.credential.kind())
      .field("credential_len", &self.credential.byte_len())
      .finish_non_exhaustive()
  }
}

impl AclRecord {
  /// Encodes the ACL row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_acl(self)
  }

  /// Decodes the ACL row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_acl(raw)
  }
}

impl TenantMeta {
  /// Encodes the tenant row without its commit watermark.
  #[inline]
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_tenant(self)
  }

  /// Decodes the tenant row without its commit watermark.
  #[inline]
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_tenant(raw)
  }
}

/// Complete per-core snapshot of one tenant loaded from `<prefix>_sys`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantSnapshot {
  /// Tenant metadata and policy.
  pub meta: TenantMeta,
  /// Commit watermark of the `<prefix>_sys` transaction that produced this
  /// snapshot. A cache install below the latest invalidation is rejected.
  pub commit_ts: Tso,
  /// Allocations of every enabled engine.
  pub allocation_li: Vec<EngineAllocation>,
  /// Login roles.
  pub role_li: Vec<TenantRole>,
  /// ACL records.
  pub acl_li: Vec<AclRecord>,
  /// Platform role bindings.
  pub binding_li: Vec<PlatformRoleBinding>,
}

impl TenantSnapshot {
  /// Finds the allocation of one engine.
  #[inline]
  pub fn allocation(&self, engine: EngineKind) -> Option<&EngineAllocation> {
    self
      .allocation_li
      .iter()
      .find(|allocation| allocation.engine == engine)
  }

  /// Resolves the connection cap across tenant, engine and role layers.
  ///
  /// `None` means unlimited, `Some(0)` forbids every connection and `Some(n)`
  /// caps the layer at `n`, matching [`resolve_conn_limit`].
  pub fn conn_cap(&self, engine: EngineKind, role: Option<&TenantRole>) -> Option<u32> {
    let allocation_cap = self.allocation(engine).map_or(0, |item| item.max_conn);
    let role_cap = role.map_or(-1, |item| item.conn_limit);
    resolve_conn_limit(self.meta.max_conn, allocation_cap, role_cap)
  }

  /// Resolves the four-layer timeout clamp for one engine.
  ///
  /// The engine must be enabled for the tenant. The arithmetic itself is
  /// shared by all four protocols; routing it through this method keeps a
  /// disabled engine from ever obtaining a session budget.
  pub fn resolve_timeout(
    &self,
    engine: EngineKind,
    session: TimeoutCfg,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) -> Result<EffectiveTimeout> {
    if !self.meta.enabled_engine_set.contains(engine) {
      return Err(Error::EngineDisabled {
        engine,
        tenant_id: self.meta.tenant_id,
      });
    }
    Ok(EffectiveTimeout::resolve(
      session,
      self.meta.timeout_ceiling,
      database,
      role,
    ))
  }
}
