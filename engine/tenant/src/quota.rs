//! Four-layer connection plan, cap resolution and local counter arithmetic.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId};

use crate::{
  cache::TenantEntry,
  error::{Error, Result},
  key::ConnLeaseScope,
  model::ConnLeaseSlice,
};

/// Largest cap that reserves one connection at a time.
const LEASE_SMALL_CAP: u32 = 4;
/// Largest batch reserved by one cross-node CAS round.
const LEASE_BATCH_MAX: u32 = 64;

/// Four connection-quota layers of one connection.
pub(crate) struct ConnPlan {
  pub(crate) tenant_id: TenantId,
  pub(crate) engine: EngineKind,
  pub(crate) db_id: DatabaseId,
  pub(crate) role_id: RoleId,
  pub(crate) scope_slot: [ConnLeaseScope; 4],
  /// Finite cap of each layer; `None` means the layer is unlimited.
  pub(crate) cap_slot: [Option<u32>; 4],
}

impl ConnPlan {
  /// Finite layers only, tenant first and role last.
  ///
  /// An unlimited layer owns no counter and no resident slot: a connection
  /// against a tenant with every limit disabled therefore allocates nothing,
  /// no matter how many distinct databases or roles it contacts.
  pub(crate) fn active_li(&self) -> impl Iterator<Item = (ConnLeaseScope, u32)> + '_ {
    self
      .scope_slot
      .iter()
      .copied()
      .zip(self.cap_slot)
      .filter_map(|(scope, cap)| cap.map(|cap| (scope, cap)))
  }
}

/// Builds the four-layer plan of one connection.
pub(crate) fn conn_plan(
  entry: &TenantEntry,
  engine: EngineKind,
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
  db_cap: u32,
) -> Result<ConnPlan> {
  let snapshot = entry.snapshot();
  if !snapshot.meta.enabled_engine_set.contains(engine) {
    return Err(Error::EngineDisabled { engine, tenant_id });
  }
  let allocation = entry
    .allocation(engine)
    .ok_or(Error::EngineDisabled { engine, tenant_id })?;
  let role = entry
    .role_by_id(engine, role_id)
    .filter(|role| role.can_login)
    .ok_or(Error::RoleNotAuthorized)?;
  let cap_slot = [
    nonzero_cap(snapshot.meta.max_conn),
    nonzero_cap(allocation.max_conn),
    nonzero_cap(db_cap),
    conn_limit_to_cap(role.conn_limit),
  ];
  let scope_slot = lease_scope_slot(engine, tenant_id, db_id, role_id);
  Ok(ConnPlan {
    tenant_id,
    engine,
    db_id,
    role_id,
    scope_slot,
    cap_slot,
  })
}

/// Builds the four quota scopes of one leased connection.
pub(crate) fn lease_scope_slot(
  engine: EngineKind,
  tenant_id: TenantId,
  db_id: DatabaseId,
  role_id: RoleId,
) -> [ConnLeaseScope; 4] {
  [
    ConnLeaseScope::Tenant { tenant_id },
    ConnLeaseScope::Engine { tenant_id, engine },
    ConnLeaseScope::Database {
      tenant_id,
      engine,
      db_id,
    },
    ConnLeaseScope::Role {
      tenant_id,
      engine,
      role_id,
    },
  ]
}

/// Effective cap of one layer at a PD TSO physical millisecond.
///
/// An expired slice never falls back to the cluster-level cap. A missing slice
/// only reports zero capacity in distributed mode; a single-node plane without
/// any durable slice keeps using the configured cap.
pub(crate) fn effective_cap(
  cap: Option<u32>,
  slice: Option<&ConnLeaseSlice>,
  now_ms: u64,
) -> Option<u32> {
  match cap {
    None => None,
    Some(0) => Some(0),
    Some(limit) => match slice {
      Some(slice) if slice.is_live(now_ms) => Some(limit.min(slice.granted)),
      Some(_) => Some(0),
      // A finite layer without a durable slice reports zero capacity, so a
      // login can never bypass the cluster-wide quota.
      None => Some(0),
    },
  }
}

/// One finite layer cap, or `None` when the layer is unlimited.
#[inline]
fn nonzero_cap(cap: u32) -> Option<u32> {
  (cap > 0).then_some(cap)
}

/// Converts `rolconnlimit` into an optional cap.
#[inline]
pub(crate) fn conn_limit_to_cap(limit: i32) -> Option<u32> {
  match limit {
    0 => Some(0),
    positive if positive > 0 => Some(positive as u32),
    _ => None,
  }
}

/// Adaptive cross-node reservation batch of one finite layer.
#[inline]
pub(crate) fn lease_step(cap: u32) -> u32 {
  if cap <= LEASE_SMALL_CAP {
    1
  } else {
    cap.min(LEASE_BATCH_MAX)
  }
}

/// Rejects a counter at or above its cap.
pub(crate) fn check_cap(tenant_id: TenantId, cap: Option<u32>, used: u32) -> Result<()> {
  match cap {
    Some(cap) if used >= cap => Err(Error::ConnLimitExceeded {
      tenant_id,
      cap,
      used,
    }),
    _ => Ok(()),
  }
}
