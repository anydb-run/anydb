//! Per-core tenant authentication and linear connection-lease enforcement.
//!
//! [`TenantPlane`] implements the shared [`EngineAuthSpi`] contract against the
//! unified snapshot cache. A login resolves from one cache probe; a connection
//! lease is accounted in local `ihash` counters, so neither path performs a
//! cross-keyspace read. The async SPI methods own the `<prefix>_sys` reload
//! seam, so a cold login or an evicted snapshot reloads instead of being
//! reported as an authentication failure.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::Hash,
  result::Result as CoreResult,
};
use std::{collections::hash_map::Entry, rc::Rc};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId,
  TimeoutBudget, TimeoutCeiling, now_us,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  cache::{TenantCache, TenantEntry, TenantInvalidation},
  error::{Error, Result},
  model::{ConnLeaseSlice, TenantSnapshot},
};

/// Loads a tenant snapshot from `<prefix>_sys` after a local cache miss.
///
/// The trait is statically dispatched so a protocol engine binds its own
/// storage seam without a trait object, lock or `Send` requirement.
pub trait TenantLoader {
  /// Loads the snapshot of one routing name.
  fn load_by_name(&self, name: &str) -> impl Future<Output = Result<Option<TenantSnapshot>>>;

  /// Loads the snapshot of one tenant identifier.
  fn load_by_id(&self, tenant_id: TenantId)
  -> impl Future<Output = Result<Option<TenantSnapshot>>>;
}

/// Loader for a plane that only serves snapshots installed by its owner.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopLoader;

impl TenantLoader for NoopLoader {
  async fn load_by_name(&self, _name: &str) -> Result<Option<TenantSnapshot>> {
    Ok(None)
  }

  async fn load_by_id(&self, _tenant_id: TenantId) -> Result<Option<TenantSnapshot>> {
    Ok(None)
  }
}

/// Tenant metadata and verifier returned by [`EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// Immutable authenticated session identity.
  pub identity: SessionIdentity,
  /// Protocol verifier used by the engine-specific handshake.
  pub credential: AuthCredential,
}

/// Default lease TTL when no durable `SYS_CONN_LEASE` sweeper is configured.
pub const DEFAULT_CONN_LEASE_TTL_MS: u64 = 30_000;

/// Per-tenant connection counters shared across engines.
type TenantConnMap = RefCell<HashMap<TenantId, u32>>;
/// Per-engine connection counters of one tenant.
type EngineConnMap = RefCell<HashMap<(EngineKind, TenantId), u32>>;
/// Per-role connection counters of one engine.
type RoleConnMap = RefCell<HashMap<(EngineKind, TenantId, RoleId), u32>>;
/// Durable per-node quota slice granted to this node.
type NodeQuotaMap = RefCell<HashMap<(EngineKind, TenantId), u32>>;

/// Per-core tenant auth plane backed by a `<prefix>_sys` snapshot cache.
///
/// The plane is shared by every handshake task of one core, so all mutable
/// state sits behind `RefCell`/`Cell` and no borrow crosses an await point.
pub struct TenantPlane<L = NoopLoader> {
  cache: TenantCache,
  tenant_conn: TenantConnMap,
  engine_conn: EngineConnMap,
  role_conn: RoleConnMap,
  node_quota: NodeQuotaMap,
  lease_seq: Cell<u64>,
  lease_ttl_ms: u64,
  loader: L,
}

impl TenantPlane<NoopLoader> {
  /// Creates a plane that only serves snapshots installed by its owner.
  pub fn local(cap: usize) -> Result<Self> {
    Self::with_loader(cap, NoopLoader)
  }
}

impl<L: TenantLoader> TenantPlane<L> {
  /// Creates a plane whose per-core cache holds at most `cap` tenants.
  pub fn with_loader(cap: usize, loader: L) -> Result<Self> {
    Ok(Self {
      cache: TenantCache::new(cap)?,
      tenant_conn: RefCell::new(HashMap::with_capacity(cap)),
      engine_conn: RefCell::new(HashMap::with_capacity(cap)),
      role_conn: RefCell::new(HashMap::with_capacity(cap)),
      node_quota: RefCell::new(HashMap::with_capacity(cap)),
      lease_seq: Cell::new(0),
      lease_ttl_ms: DEFAULT_CONN_LEASE_TTL_MS,
      loader,
    })
  }

  /// Overrides the lease TTL stamped into the durable lease row.
  #[must_use]
  pub const fn with_lease_ttl_ms(mut self, lease_ttl_ms: u64) -> Self {
    self.lease_ttl_ms = lease_ttl_ms;
    self
  }

  /// Installs one tenant snapshot loaded from `<prefix>_sys`.
  pub fn install_snapshot(&mut self, snapshot: TenantSnapshot) {
    self.cache.install(snapshot);
  }

  /// Installs a snapshot only when its observed watermark is still current.
  ///
  /// Returns `false` when an invalidation arrived after the caller started the
  /// `<prefix>_sys` load; the stale snapshot is then never written back.
  pub fn install_if_fresh(&self, snapshot: TenantSnapshot, observed: u64) -> bool {
    self.cache.install_if_fresh(snapshot, observed).is_some()
  }

  /// Current invalidation watermark observed for one tenant.
  #[inline]
  pub fn observed_epoch(&self, tenant_id: TenantId) -> u64 {
    self.cache.observed_epoch(tenant_id)
  }

  /// Monotonic generation of the tenant cache.
  #[inline]
  pub fn generation(&self) -> u64 {
    self.cache.generation()
  }

  /// Applies one `engine/cdc` invalidation message.
  pub fn apply_invalidation(&mut self, msg: TenantInvalidation) {
    self.cache.invalidate(msg.tenant_id, msg.commit_ts);
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn cached_tenant_cnt(&self) -> usize {
    self.cache.len()
  }

  /// Resident snapshot of one tenant.
  #[inline]
  pub fn snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantEntry>> {
    self.cache.snapshot(tenant_id)
  }

  /// Trims the unified cache to half its capacity.
  #[inline]
  pub fn reclaim(&self) {
    self.cache.reclaim();
  }

  /// Drops every resident snapshot and advances the invalidation watermark.
  #[inline]
  pub fn clear(&self) {
    self.cache.clear();
  }

  /// Installs the durable connection quota slice granted to this node.
  ///
  /// The infra core renews the `<prefix>_sys` lease row and pushes the granted
  /// count here; an expired slice is ignored so a failed renewal never keeps a
  /// stale cap alive.
  pub fn install_conn_slice(&self, slice: ConnLeaseSlice) {
    if slice.expires_at_ms < now_ms() {
      self
        .node_quota
        .borrow_mut()
        .remove(&(slice.engine, slice.tenant_id));
      return;
    }
    self
      .node_quota
      .borrow_mut()
      .insert((slice.engine, slice.tenant_id), slice.granted);
  }

  /// Drops the quota slice of one engine, falling back to the allocation cap.
  pub fn clear_conn_slice(&self, engine: EngineKind, tenant_id: TenantId) {
    self.node_quota.borrow_mut().remove(&(engine, tenant_id));
  }

  /// Resolves one login against the local snapshot cache.
  ///
  /// A [`Error::TenantNotResident`] miss tells the async SPI layer to reload
  /// that tenant from `<prefix>_sys`; the hot path never performs the read.
  pub fn resolve_login(&self, req: &EngineLoginReq<'_>) -> Result<AuthLookup> {
    let resolved = req.resolve();
    let tenant_name = resolved.tenant_name.ok_or(Error::UnknownTenant)?;
    let entry = self
      .cache
      .tenant_by_name(tenant_name)
      .ok_or(Error::TenantNotResident)?;
    build_lookup(&entry, req, resolved.role_name)
  }

  /// Reserves one connection slot across the tenant, engine and role caps.
  pub fn acquire_conn(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Result<ConnLease> {
    let entry = self
      .cache
      .snapshot(tenant_id)
      .ok_or(Error::TenantNotResident)?;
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
    let tenant_cap = (snapshot.meta.max_conn > 0).then_some(snapshot.meta.max_conn);
    let node_cap = self.node_quota.borrow().get(&(engine, tenant_id)).copied();
    let engine_cap = min_cap(allocation.max_conn, node_cap);
    let role_cap = match role.conn_limit {
      0 => Some(0),
      cap if cap > 0 => Some(cap as u32),
      _ => None,
    };

    let tenant_key = tenant_id;
    let engine_key = (engine, tenant_id);
    let role_key = (engine, tenant_id, role_id);
    let tenant_used = self
      .tenant_conn
      .borrow()
      .get(&tenant_key)
      .copied()
      .unwrap_or(0);
    check_cap(tenant_id, tenant_cap, tenant_used)?;
    let engine_used = self
      .engine_conn
      .borrow()
      .get(&engine_key)
      .copied()
      .unwrap_or(0);
    check_cap(tenant_id, engine_cap, engine_used)?;
    let role_used = self.role_conn.borrow().get(&role_key).copied().unwrap_or(0);
    check_cap(tenant_id, role_cap, role_used)?;

    increment(&mut self.tenant_conn.borrow_mut(), tenant_key, tenant_id)?;
    increment(&mut self.engine_conn.borrow_mut(), engine_key, tenant_id)?;
    increment(&mut self.role_conn.borrow_mut(), role_key, tenant_id)?;

    let lease_id = self.lease_seq.get().wrapping_add(1).max(1);
    self.lease_seq.set(lease_id);
    Ok(ConnLease::new(
      engine,
      tenant_id,
      db_id,
      role_id,
      lease_id,
      now_ms().saturating_add(self.lease_ttl_ms),
    ))
  }

  /// Releases one previously acquired connection slot.
  ///
  /// The lease is consumed so a slot is released at most once. A lease whose
  /// counters are already absent reports [`Error::LeaseUnderflow`] instead of
  /// stealing a slot that another connection still holds.
  pub fn release_conn(&self, lease: ConnLease) -> Result<()> {
    let tenant_key = lease.tenant_id();
    let engine_key = (lease.engine(), lease.tenant_id());
    let role_key = (lease.engine(), lease.tenant_id(), lease.role_id());
    if !self.tenant_conn.borrow().contains_key(&tenant_key)
      || !self.engine_conn.borrow().contains_key(&engine_key)
      || !self.role_conn.borrow().contains_key(&role_key)
    {
      return Err(Error::LeaseUnderflow);
    }
    decrement(&mut self.tenant_conn.borrow_mut(), tenant_key);
    decrement(&mut self.engine_conn.borrow_mut(), engine_key);
    decrement(&mut self.role_conn.borrow_mut(), role_key);
    Ok(())
  }

  /// Reloads a snapshot after a local miss and retries one login.
  async fn reload_login(&self, req: &EngineLoginReq<'_>) -> Result<AuthLookup> {
    let resolved = req.resolve();
    let tenant_name = resolved.tenant_name.ok_or(Error::UnknownTenant)?;
    let name = LocalHipStr::from(tenant_name);
    let generation = self.generation();
    let snapshot = self.loader.load_by_name(name.as_str()).await?;
    if self.generation() != generation {
      return Err(Error::TenantNotResident);
    }
    let snapshot = snapshot.ok_or(Error::UnknownTenant)?;
    let observed = self.observed_epoch(snapshot.meta.tenant_id);
    if !self.install_if_fresh(snapshot, observed) {
      return Err(Error::TenantNotResident);
    }
    self.resolve_login(req)
  }

  /// Reloads a snapshot after a local miss and retries one lease acquisition.
  async fn reload_conn(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Result<ConnLease> {
    let generation = self.generation();
    let snapshot = self.loader.load_by_id(tenant_id).await?;
    if self.generation() != generation {
      return Err(Error::TenantNotResident);
    }
    let snapshot = snapshot.ok_or(Error::UnknownTenant)?;
    let observed = self.observed_epoch(snapshot.meta.tenant_id);
    if !self.install_if_fresh(snapshot, observed) {
      return Err(Error::TenantNotResident);
    }
    self.acquire_conn(engine, tenant_id, db_id, role_id)
  }
}

impl<L: TenantLoader> EngineAuthSpi for TenantPlane<L> {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Self::Lookup, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    match self.resolve_login(req) {
      Ok(lookup) => Ok(lookup),
      Err(Error::TenantNotResident) => self.reload_login(req).await.map_err(BaseError::from),
      Err(error) => Err(error.into()),
    }
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<ConnLease, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let identity = &lookup.identity;
    let engine = identity.engine;
    let tenant_id = identity.tenant_id;
    let db_id = identity.db_id;
    let role_id = identity.role_id;
    match self.acquire_conn(engine, tenant_id, db_id, role_id) {
      Ok(lease) => Ok(lease),
      Err(Error::TenantNotResident) => self
        .reload_conn(engine, tenant_id, db_id, role_id)
        .await
        .map_err(BaseError::from),
      Err(error) => Err(error.into()),
    }
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    self.release_conn(lease).map_err(BaseError::from)
  }
}

/// Current coarse Unix millisecond timestamp.
#[inline]
fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1000
}

/// Builds the authenticated identity from one resident entry.
fn build_lookup(
  entry: &TenantEntry,
  req: &EngineLoginReq<'_>,
  role_name: &str,
) -> Result<AuthLookup> {
  let meta = &entry.snapshot().meta;
  if !meta.enabled_engine_set.contains(req.engine) {
    return Err(Error::EngineDisabled {
      engine: req.engine,
      tenant_id: meta.tenant_id,
    });
  }
  if meta.require_tls && !req.is_tls {
    return Err(Error::TlsRequired {
      tenant_id: meta.tenant_id,
    });
  }
  let role = entry
    .role(req.engine, role_name)
    .filter(|role| role.can_login)
    .ok_or(Error::RoleNotAuthorized)?;
  // A platform binding may widen the engine-local role scope, never narrow it:
  // `RoleScope` orders the cluster superuser first. The binding is keyed by the
  // engine, so another engine's role cannot be silently promoted.
  let scope = entry
    .binding(req.engine, role.role_id)
    .map_or(role.scope, |binding| binding.scope.min(role.scope));
  let identity = SessionIdentity {
    engine: req.engine,
    tenant_id: meta.tenant_id,
    tenant_name: meta.name.clone(),
    db_id: parse_database_id(req.engine, req.database_name)?,
    db_name: LocalHipStr::from(req.database_name),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope,
    is_superuser: scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: meta.require_tls,
    tenant_ceiling: meta.timeout_ceiling,
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: role.timeout_ceiling,
    effective_conn_limit: entry.snapshot().conn_cap(req.engine, Some(role)),
  };
  Ok(AuthLookup {
    identity,
    credential: role.credential.clone(),
  })
}

/// Parses the numeric database index of one login request.
///
/// Only Valkey routes databases by a `u64` index. SQL engines keep the reserved
/// zero placeholder and resolve the named database in their own binder, so a
/// PostgreSQL database literally named `42` is never mistaken for index 42.
#[inline]
fn parse_database_id(engine: EngineKind, name: &str) -> Result<DatabaseId> {
  if engine != EngineKind::Valkey {
    return Ok(DatabaseId::new(0));
  }
  if name.is_empty() {
    return Ok(DatabaseId::new(0));
  }
  name
    .parse::<u64>()
    .map(DatabaseId::new)
    .map_err(|_| Error::InvalidDatabaseId)
}

/// Combines an allocation cap with an optional node quota slice.
fn min_cap(layer: u32, slice: Option<u32>) -> Option<u32> {
  let base = (layer > 0).then_some(layer);
  match (base, slice) {
    (Some(base), Some(slice)) => Some(base.min(slice)),
    (Some(base), None) => Some(base),
    (None, Some(slice)) => Some(slice),
    (None, None) => None,
  }
}

/// Rejects a counter at or above its cap.
fn check_cap(tenant_id: TenantId, cap: Option<u32>, used: u32) -> Result<()> {
  match cap {
    Some(cap) if used >= cap => Err(Error::ConnLimitExceeded {
      tenant_id,
      cap,
      used,
    }),
    _ => Ok(()),
  }
}

/// Increments one counter with an overflow check and a single hash probe.
fn increment<K: Eq + Hash>(map: &mut HashMap<K, u32>, key: K, tenant_id: TenantId) -> Result<()> {
  match map.entry(key) {
    Entry::Occupied(mut entry) => {
      let used = *entry.get();
      let next = used.checked_add(1).ok_or(Error::ConnLimitExceeded {
        tenant_id,
        cap: u32::MAX,
        used: u32::MAX,
      })?;
      *entry.get_mut() = next;
    }
    Entry::Vacant(entry) => {
      entry.insert(1);
    }
  }
  Ok(())
}

/// Decrements one counter and removes the key once it reaches zero.
fn decrement<K: Eq + Hash>(map: &mut HashMap<K, u32>, key: K) {
  if let Entry::Occupied(mut entry) = map.entry(key) {
    if *entry.get() > 1 {
      *entry.get_mut() -= 1;
    } else {
      entry.remove();
    }
  }
}
