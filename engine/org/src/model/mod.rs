//! Org control-plane records stored in the `<prefix>_sys` keyspace.
//!
//! An org owns one metadata row, one allocation per enabled protocol and any
//! number of org-scoped roles and ACL records. Every role and ACL record
//! carries an [`AuthCredential`] so all four wire protocols share one verifier
//! model. The raw secret bytes are never rendered by [`fmt::Debug`].

mod acl;
mod db;
mod destroy;
mod identity;
mod lease;

pub use acl::{AclDoc, AclDocKind, AclRecord};
use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, OrgId, TimeoutCeiling, TimeoutCfg, Tso, UserId,
  resolve_conn_limit,
};
pub use db::{
  BillingCursor, BillingResource, BillingResourcePage, DbResource, DbResourceEntry, DbResourcePage,
  DbResourceState, DbResourceVisibility, DbRetirePhase, DbRetireTask,
};
pub use destroy::{EngineAllocation, OrgDestroyPhase, OrgDestroyStep, OrgDestroyTask};
use hipstr::LocalHipStr;
pub use identity::{DbGrant, OrgRole, PlatformRoleBinding, RoleMember, UserRecord};
pub use lease::ConnLeaseSlice;

use crate::{
  codec,
  error::{Error, Result},
  key::is_org_meta_row_key,
};

/// Bit set of protocol engines enabled for one org.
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

/// One org and the non-bypassable policy every engine must honour.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrgMeta {
  /// Org identifier.
  pub org_id: OrgId,
  /// Routing name carried by TLS SNI, `user@org` or an explicit hint.
  pub name: LocalHipStr<'static>,
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this org; zero means unlimited.
  pub max_conn: u32,
  /// Whether every session of this org must negotiate TLS.
  pub require_tls: bool,
  /// Suspend all user access without destroying engine or role configuration.
  pub suspended: bool,
  /// Protocol engines this org may log in to.
  pub enabled_engine_set: EnabledEngineSet,
}

impl OrgMeta {
  /// Gate both login and provisioning on the same effective policy.
  pub fn check_engine(&self, engine: EngineKind) -> Result<()> {
    if self.suspended || !self.enabled_engine_set.contains(engine) {
      return Err(Error::EngineDisabled {
        engine,
        org_id: self.org_id,
      });
    }
    Ok(())
  }
}

/// One `SYS_ORG` primary row: policy plus the commit watermark.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrgMetaRow {
  /// Org metadata and policy.
  pub meta: OrgMeta,
  /// Commit timestamp of the transaction that wrote this row.
  pub commit_ts: Tso,
}

impl OrgMetaRow {
  /// A missing, corrupt or disabled organization revokes the cached access.
  ///
  /// Only the primary org metadata row carries the organization gate. User,
  /// user-name index, role, grant and allocation rows share the org stream for
  /// cache invalidation but never revoke the organization.
  pub fn revokes(key: &[u8], raw: Option<&[u8]>, org: OrgId, engine: EngineKind) -> bool {
    if !is_org_meta_row_key(key) {
      return false;
    }
    let Some(raw) = raw else {
      return true;
    };
    match Self::decode(raw) {
      Ok(row) => row.meta.org_id != org || row.meta.check_engine(engine).is_err(),
      Err(_) => true,
    }
  }

  /// Encodes the org metadata row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_org_row(self)
  }

  /// Decodes the org metadata row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_org_row(raw)
  }
}

impl OrgMeta {
  /// Encodes the org row without its commit watermark.
  #[inline]
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_org(self)
  }

  /// Decodes the org row without its commit watermark.
  #[inline]
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_org(raw)
  }
}

/// Complete per-core snapshot of one org loaded from `<prefix>_sys`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrgSnapshot {
  /// Org metadata and policy.
  pub meta: OrgMeta,
  /// Commit watermark of the `<prefix>_sys` transaction that produced this
  /// snapshot. A cache install below the latest invalidation is rejected.
  pub commit_ts: Tso,
  /// Allocations of every enabled engine.
  pub allocation_li: Vec<EngineAllocation>,
  /// Login roles.
  pub role_li: Vec<OrgRole>,
  /// ACL records.
  pub acl_li: Vec<AclRecord>,
  /// Platform role bindings.
  pub binding_li: Vec<PlatformRoleBinding>,
  /// User master records.
  pub user_li: Vec<UserRecord>,
  /// Database access grants.
  pub grant_li: Vec<DbGrant>,
}

impl OrgSnapshot {
  /// Finds the allocation of one engine.
  #[inline]
  pub fn allocation(&self, engine: EngineKind) -> Option<&EngineAllocation> {
    self
      .allocation_li
      .iter()
      .find(|allocation| allocation.engine == engine)
  }

  /// Finds one user record by identifier.
  #[inline]
  pub fn user(&self, user_id: UserId) -> Option<&UserRecord> {
    self
      .user_li
      .iter()
      .find(|user| user.org_id == self.meta.org_id && user.user_id == user_id)
  }

  /// Whether one database grant exists.
  #[inline]
  pub fn has_grant(&self, db_id: DatabaseId, user_id: UserId) -> bool {
    self
      .grant_li
      .iter()
      .any(|grant| grant.db_id == db_id && grant.user_id == user_id)
  }

  /// Database ids granted to one user, sorted and deduplicated.
  pub fn grant_db_li(&self, user_id: UserId) -> Vec<DatabaseId> {
    let mut db_li: Vec<DatabaseId> = self
      .grant_li
      .iter()
      .filter(|grant| grant.user_id == user_id)
      .map(|grant| grant.db_id)
      .collect();
    db_li.sort_unstable();
    db_li.dedup();
    db_li
  }

  /// Resolves the connection cap across org, engine and role layers.
  ///
  /// `None` means unlimited, `Some(0)` forbids every connection and `Some(n)`
  /// caps the layer at `n`, matching [`resolve_conn_limit`].
  pub fn conn_cap(&self, engine: EngineKind, role: Option<&OrgRole>) -> Option<u32> {
    let allocation_cap = self.allocation(engine).map_or(0, |item| item.max_conn);
    let role_cap = role.map_or(-1, |item| item.conn_limit);
    resolve_conn_limit(self.meta.max_conn, allocation_cap, role_cap)
  }

  /// Resolves the four-layer timeout clamp for one engine.
  ///
  /// The engine must be enabled for the org. The arithmetic itself is
  /// shared by all four protocols; routing it through this method keeps a
  /// disabled engine from ever obtaining a session budget.
  pub fn resolve_timeout(
    &self,
    engine: EngineKind,
    session: TimeoutCfg,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) -> Result<EffectiveTimeout> {
    self.meta.check_engine(engine)?;
    Ok(EffectiveTimeout::resolve(
      session,
      self.meta.timeout_ceiling,
      database,
      role,
    ))
  }
}
