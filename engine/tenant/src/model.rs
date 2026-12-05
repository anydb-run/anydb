//! Tenant control-plane records stored in the `<prefix>_sys` keyspace.
//!
//! A tenant owns one metadata row, one allocation per enabled protocol and any
//! number of tenant-scoped roles and ACL records. Every role and ACL record
//! carries an [`AuthCredential`] so all four wire protocols share one verifier
//! model. The raw secret bytes are never rendered by [`fmt::Debug`].

use core::fmt;

use anydb_base::{
  AuthCredential, EffectiveTimeout, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling,
  TimeoutCfg, resolve_conn_limit,
};
use hipstr::LocalHipStr;

use crate::{
  codec,
  error::{Error, Result},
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

  /// Builds a set from raw bits, masking bits that do not name an engine.
  #[inline]
  pub const fn from_bits(raw: u8) -> Self {
    Self(raw & Self::ALL.0)
  }

  /// Raw bit representation stored in `<prefix>_sys`.
  #[inline]
  pub const fn bits(self) -> u8 {
    self.0
  }

  /// Whether no engine is enabled.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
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

  /// Disables `engine`.
  #[inline]
  pub const fn remove(&mut self, engine: EngineKind) {
    self.0 &= !engine_bit(engine);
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
  pub enabled_engines: EnabledEngineSet,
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
}

/// Binding of one platform-wide role into a tenant namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PlatformRoleBinding {
  /// Tenant receiving the binding.
  pub tenant_id: TenantId,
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

/// One tenant-scoped login role and its protocol credential.
#[derive(Clone, PartialEq, Eq)]
pub struct TenantRole {
  /// Tenant owning the role namespace.
  pub tenant_id: TenantId,
  /// Logical role identifier.
  pub role_id: RoleId,
  /// Protocol engine this credential verifies.
  pub engine: EngineKind,
  /// Role name inside the tenant namespace.
  pub name: LocalHipStr<'static>,
  /// Protocol verifier persisted in `<prefix>_sys`.
  pub credential: AuthCredential,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
  /// Whether the role may log in.
  pub can_login: bool,
  /// `rolbypassrls` equivalent.
  pub bypass_rls: bool,
  /// `rolreplication` equivalent.
  pub can_replicate: bool,
  /// `rolconnlimit`; `-1` inherits the tenant cap.
  pub conn_limit: i32,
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
      .field("engine", &self.engine)
      .field("name", &self.name)
      .field("credential_kind", &self.credential.kind())
      .field("credential_len", &self.credential.byte_len())
      .field("scope", &self.scope)
      .field("can_login", &self.can_login)
      .field("bypass_rls", &self.bypass_rls)
      .field("can_replicate", &self.can_replicate)
      .field("conn_limit", &self.conn_limit)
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
  pub flags: u64,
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
      .field("flags", &self.flags)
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
  /// Encodes the tenant row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_tenant(self)
  }

  /// Decodes the tenant row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_tenant(raw)
  }
}

impl EngineAllocation {
  /// Encodes the allocation row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_allocation(self)
  }

  /// Decodes the allocation row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_allocation(raw)
  }
}

/// Complete per-core snapshot of one tenant loaded from `<prefix>_sys`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantSnapshot {
  /// Tenant metadata and policy.
  pub meta: TenantMeta,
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
  /// Finds one role by engine and name.
  #[inline]
  pub fn role(&self, engine: EngineKind, name: &str) -> Option<&TenantRole> {
    self
      .role_li
      .iter()
      .find(|role| role.engine == engine && role.name.as_str() == name)
  }

  /// Finds one role by engine and identifier.
  #[inline]
  pub fn role_by_id(&self, engine: EngineKind, role_id: RoleId) -> Option<&TenantRole> {
    self
      .role_li
      .iter()
      .find(|role| role.engine == engine && role.role_id == role_id)
  }

  /// Finds the active platform binding of one role.
  #[inline]
  pub fn binding(&self, role_id: RoleId) -> Option<&PlatformRoleBinding> {
    self
      .binding_li
      .iter()
      .find(|binding| binding.role_id == role_id && binding.enabled)
  }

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
    if !self.meta.enabled_engines.contains(engine) {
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
