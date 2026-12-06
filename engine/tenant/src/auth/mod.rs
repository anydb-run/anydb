//! Per-core tenant authentication and durable connection-lease enforcement.
//!
//! [`TenantPlane`] implements the shared [`anydb_engine_spi::EngineAuthSpi`]
//! contract against the unified snapshot cache. A login resolves from one cache
//! probe; a connection lease is accounted in local `ihash` counters, so neither
//! path performs a cross-keyspace read. The async SPI methods own the
//! `<prefix>_sys` reload and `SYS_CONN_LEASE` slice seams, so a cold login or an
//! evicted snapshot reloads instead of being reported as an authentication
//! failure.

mod renew;
mod spi;

use core::cell::{Cell, RefCell};
use std::time::Instant;

use anydb_base::{DatabaseId, EngineKind, LeaseOwnerId, NodeId, RoleId, TenantId, TimeoutBudget};
use anydb_engine_spi::{ConnLease, EngineLoginReq};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  cache::{CacheObserved, TenantCache, TenantInvalidation},
  cancel::{guarded, guarded_wait},
  error::{Error, Result},
  flight::{FlightLead, SingleFlight},
  key::ConnLeaseScope,
  lease_store::LocalLeaseStore,
  lookup::{AuthLookup, DatabasePolicy, NoopLoader, TenantLoader, build_lookup},
  model::{ConnLeaseSlice, TenantSnapshot},
  quota::{
    ConnPlan, check_cap, conn_plan, decrement, effective_cap, increment, lease_scope_slot,
    lease_step,
  },
  tikv::{ConnLeaseStore, LeaseReq},
  worker_node_id,
};

/// Bounded reload rounds under a racing invalidation.
const RELOAD_RETRY: u32 = 3;
/// Durable quota-slice time-to-live in PD TSO physical milliseconds.
pub const LEASE_TTL_MS: u64 = 30_000;
/// Remaining lifetime below which a live slice is renewed.
pub const LEASE_RENEW_MARGIN_MS: u64 = 10_000;
/// Raw node identifier of a single-node plane.
const LOCAL_NODE_RAW: u64 = 1;

/// Identity of one in-flight snapshot reload.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FlightKey {
  /// Reload keyed by tenant id.
  Id(TenantId),
  /// Reload keyed by routing name.
  Name(LocalHipStr<'static>),
}

/// Per-core tenant auth plane backed by a `<prefix>_sys` snapshot cache.
///
/// The plane is shared by every handshake task of one core, so all mutable
/// state sits behind `RefCell`/`Cell` and no borrow crosses an await point.
pub struct TenantPlane<L = NoopLoader, S = LocalLeaseStore> {
  cache: TenantCache,
  conn_used: RefCell<HashMap<ConnLeaseScope, u32>>,
  node_quota: RefCell<HashMap<ConnLeaseScope, ConnLeaseSlice>>,
  scope_cap: RefCell<HashMap<ConnLeaseScope, u32>>,
  now_ms: Cell<u64>,
  loader: L,
  store: S,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  require_lease: bool,
  flight: SingleFlight<FlightKey>,
  lease_flight: SingleFlight<ConnLeaseScope>,
  scope_pin: RefCell<HashMap<ConnLeaseScope, u32>>,
}

impl TenantPlane<NoopLoader, LocalLeaseStore> {
  /// Creates a plane that only serves snapshots installed by its owner.
  pub fn local(cap: usize) -> Result<Self> {
    Self::with_loader(cap, NoopLoader)
  }
}

impl<L: TenantLoader> TenantPlane<L, LocalLeaseStore> {
  /// Creates a plane whose per-core cache holds at most `cap` tenants.
  pub fn with_loader(cap: usize, loader: L) -> Result<Self> {
    let node_id = NodeId::new(LOCAL_NODE_RAW).ok_or(Error::CorruptValue)?;
    Self::assemble(
      cap,
      loader,
      LocalLeaseStore::new(),
      node_id,
      LeaseOwnerId::generate(),
      false,
    )
  }
}

impl<L: TenantLoader, S: ConnLeaseStore> TenantPlane<L, S> {
  /// Binds the plane to a real backend and enables durable quota slices.
  ///
  /// Every worker core in one process must pass its own `(node_id, owner_id)`
  /// pair, normally derived with [`worker_node_id`]. Two cores that share a
  /// `NodeId` write the same `SYS_CONN_LEASE` slice key, so one core can
  /// overwrite the other's grant and delete its lease on release.
  pub fn with_store(
    cap: usize,
    loader: L,
    store: S,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
  ) -> Result<Self> {
    Self::assemble(cap, loader, store, node_id, owner_id, true)
  }

  /// Binds the plane to a backend with a per-worker identity.
  ///
  /// `cluster_node_id` is assigned once per compute node and `core_id` must be
  /// unique within the process. The resulting `NodeId` keeps each worker's
  /// quota slice isolated, exactly like [`Self::with_store`] with an explicit
  /// per-worker identifier. The all-ones pair is rejected with
  /// [`Error::InvalidWorkerId`].
  pub fn with_node(
    cap: usize,
    loader: L,
    store: S,
    cluster_node_id: u32,
    core_id: u32,
    owner_id: LeaseOwnerId,
  ) -> Result<Self> {
    let node_id = worker_node_id(cluster_node_id, core_id).ok_or(Error::InvalidWorkerId)?;
    Self::with_store(cap, loader, store, node_id, owner_id)
  }

  fn assemble(
    cap: usize,
    loader: L,
    store: S,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    require_lease: bool,
  ) -> Result<Self> {
    Ok(Self {
      cache: TenantCache::new(cap)?,
      conn_used: RefCell::new(HashMap::with_capacity(cap)),
      node_quota: RefCell::new(HashMap::with_capacity(cap)),
      scope_cap: RefCell::new(HashMap::with_capacity(cap)),
      now_ms: Cell::new(0),
      loader,
      store,
      node_id,
      owner_id,
      require_lease,
      flight: SingleFlight::new(),
      lease_flight: SingleFlight::new(),
      scope_pin: RefCell::new(HashMap::with_capacity(cap)),
    })
  }

  /// Backend store owned by this plane.
  #[inline]
  pub fn store(&self) -> &S {
    &self.store
  }

  /// Overrides the PD TSO physical-millisecond clock used by the synchronous
  /// path. Slice expiry keeps using PD time; this only seeds the cached value.
  #[inline]
  pub fn set_now_ms(&self, now_ms: u64) {
    self.now_ms.set(now_ms);
  }

  /// Installs one tenant snapshot loaded from `<prefix>_sys`.
  pub fn install_snapshot(&self, snapshot: TenantSnapshot) {
    self.cache.install(snapshot);
  }

  /// Captures the local invalidation observation of one tenant.
  #[inline]
  pub fn observe_tenant(&self, tenant_id: TenantId) -> CacheObserved {
    self.cache.observe_tenant(tenant_id)
  }

  /// Captures the local invalidation observation of one routing name.
  #[inline]
  pub fn observe_name(&self, name: &str) -> CacheObserved {
    self.cache.observe_name(name)
  }

  /// Installs a snapshot only when its observation is still current.
  pub fn install_if_fresh(&self, snapshot: TenantSnapshot, observed: CacheObserved) -> bool {
    self.cache.install_if_fresh(snapshot, observed).is_some()
  }

  /// Applies one `engine/cdc` invalidation message.
  pub fn apply_invalidation(&self, msg: TenantInvalidation) {
    self.cache.apply_invalidation(msg);
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn cached_tenant_cnt(&self) -> usize {
    self.cache.resident_cnt()
  }

  /// Trims the unified cache to half its capacity.
  #[inline]
  pub fn reclaim(&self) {
    self.cache.reclaim();
  }

  /// Drops every resident snapshot and advances the invalidation generation.
  #[inline]
  pub fn clear(&self) {
    self.cache.clear();
  }

  /// Installs one durable connection quota slice granted to this node.
  ///
  /// The slice also records the layer cap so [`Self::renew_active_lease_li`]
  /// can re-fence it after expiry even for a database layer whose cap is only
  /// known at login time.
  pub fn install_conn_slice(&self, slice: ConnLeaseSlice) {
    self
      .scope_cap
      .borrow_mut()
      .entry(slice.scope)
      .or_insert(slice.granted);
    self.node_quota.borrow_mut().insert(slice.scope, slice);
  }

  /// Resident durable quota slice of one scope.
  #[inline]
  pub fn lease_slice(&self, scope: ConnLeaseScope) -> Option<ConnLeaseSlice> {
    self.node_quota.borrow().get(&scope).copied()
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

  /// Resolves one login together with its database cap and ceiling.
  pub fn resolve_login_with_db(
    &self,
    req: &EngineLoginReq<'_>,
    policy: DatabasePolicy,
  ) -> Result<AuthLookup> {
    Ok(
      self
        .resolve_login(req)?
        .with_database(policy.db_id, policy.db_ceiling, policy.db_cap),
    )
  }

  /// Reserves one connection slot across the tenant, engine, database and role
  /// caps. `db_cap` is the resolved database cap; zero disables that layer.
  pub fn acquire_conn(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
    db_cap: u32,
  ) -> Result<ConnLease> {
    let entry = self
      .cache
      .snapshot(tenant_id)
      .ok_or(Error::TenantNotResident)?;
    let plan = conn_plan(&entry, engine, tenant_id, db_id, role_id, db_cap)?;
    self.acquire_with_plan(&plan)
  }

  /// Releases one previously acquired connection slot.
  ///
  /// The lease is consumed so a slot is released at most once. A lease whose
  /// counters are already absent reports [`Error::LeaseUnderflow`] instead of
  /// stealing a slot that another connection still holds.
  pub fn release_conn(&self, lease: ConnLease) -> Result<()> {
    let scope_slot = lease_scope_slot(
      lease.engine(),
      lease.tenant_id(),
      lease.db_id(),
      lease.role_id(),
    );
    let mut used = self.conn_used.borrow_mut();
    if scope_slot.iter().any(|scope| !used.contains_key(scope)) {
      return Err(Error::LeaseUnderflow);
    }
    for scope in scope_slot {
      decrement(&mut used, scope);
    }
    Ok(())
  }

  /// Validates every finite layer before mutating any counter.
  fn acquire_with_plan(&self, plan: &ConnPlan) -> Result<ConnLease> {
    let now_ms = self.now_ms.get();
    let quota = self.node_quota.borrow();
    let mut used = self.conn_used.borrow_mut();
    for (scope, cap) in plan.scope_slot.iter().zip(plan.cap_slot) {
      let effective = effective_cap(cap, quota.get(scope), now_ms, self.require_lease);
      let current = used.get(scope).copied().unwrap_or(0);
      check_cap(plan.tenant_id, effective, current)?;
      if current.checked_add(1).is_none() {
        return Err(Error::ConnLimitExceeded {
          tenant_id: plan.tenant_id,
          cap: u32::MAX,
          used: u32::MAX,
        });
      }
    }
    for scope in plan.scope_slot {
      increment(&mut used, scope, plan.tenant_id)?;
    }
    Ok(ConnLease::new(
      plan.engine,
      plan.tenant_id,
      plan.db_id,
      plan.role_id,
    ))
  }

  /// Reloads a snapshot after a local miss and retries one login.
  async fn reload_login(
    &self,
    req: &EngineLoginReq<'_>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<AuthLookup> {
    let resolved = req.resolve();
    let tenant_name = resolved.tenant_name.ok_or(Error::UnknownTenant)?;
    let key = FlightKey::Name(LocalHipStr::from(tenant_name));
    for _ in 0..RELOAD_RETRY {
      if abort.is_aborted() {
        return Err(Error::Canceled);
      }
      if self.cache.is_absent(tenant_name) {
        return Err(Error::UnknownTenant);
      }
      let observed = self.cache.observe_name(tenant_name);
      let Some(lead) = self.flight.enter(key.clone()) else {
        guarded_wait(self.flight.wait(&key), budget, abort).await?;
        match self.resolve_login(req) {
          Ok(lookup) => return Ok(lookup),
          Err(Error::TenantNotResident) => continue,
          Err(error) => return Err(error),
        }
      };
      let loaded = guarded(self.loader.load_by_name(tenant_name, budget), budget, abort).await;
      match loaded? {
        None => {
          self.cache.mark_absent(tenant_name);
          return Err(Error::UnknownTenant);
        }
        Some(snapshot) => {
          let installed = self.cache.install_if_fresh(snapshot, observed);
          drop(lead);
          if installed.is_none() {
            continue;
          }
          return self.resolve_login(req).map_err(|error| match error {
            Error::TenantNotResident => Error::UnknownTenant,
            other => other,
          });
        }
      }
    }
    Err(Error::TenantNotResident)
  }

  /// Reloads a snapshot after a local miss and retries one lease acquisition.
  async fn reload_conn(
    &self,
    lookup: &AuthLookup,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease> {
    let identity = &lookup.identity;
    let key = FlightKey::Id(identity.tenant_id);
    for _ in 0..RELOAD_RETRY {
      if abort.is_aborted() {
        return Err(Error::Canceled);
      }
      let observed = self.cache.observe_tenant(identity.tenant_id);
      let Some(lead) = self.flight.enter(key.clone()) else {
        guarded_wait(self.flight.wait(&key), budget, abort).await?;
        match self.acquire_with_lookup(lookup, budget, abort).await {
          Ok(lease) => return Ok(lease),
          Err(Error::TenantNotResident) => continue,
          Err(error) => return Err(error),
        }
      };
      let loaded = guarded(
        self.loader.load_by_id(identity.tenant_id, budget),
        budget,
        abort,
      )
      .await;
      match loaded? {
        None => return Err(Error::UnknownTenant),
        Some(snapshot) => {
          let installed = self.cache.install_if_fresh(snapshot, observed);
          drop(lead);
          if installed.is_none() {
            continue;
          }
          return self.acquire_with_lookup(lookup, budget, abort).await;
        }
      }
    }
    Err(Error::TenantNotResident)
  }

  /// Refreshes the PD TSO clock and acquires or extends every finite slice.
  async fn acquire_with_lookup(
    &self,
    lookup: &AuthLookup,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<ConnLease> {
    let now_ms = self.refresh_now(budget, abort).await?;
    let identity = &lookup.identity;
    let entry = self
      .cache
      .snapshot(identity.tenant_id)
      .ok_or(Error::TenantNotResident)?;
    let plan = conn_plan(
      &entry,
      identity.engine,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
      lookup.db_cap,
    )?;
    let _pin = ScopePinGuard::acquire(&self.scope_pin, plan.scope_slot);
    self.ensure_slice(&plan, now_ms, budget, abort).await?;
    let entry = self
      .cache
      .snapshot(identity.tenant_id)
      .ok_or(Error::TenantNotResident)?;
    let plan = conn_plan(
      &entry,
      identity.engine,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
      lookup.db_cap,
    )?;
    self.acquire_with_plan(&plan)
  }

  /// Reads the PD TSO clock into the synchronous-path cell.
  async fn refresh_now(&self, budget: TimeoutBudget, abort: &AbortToken) -> Result<u64> {
    let now_ms = guarded(self.store.now_ms(), budget, abort).await?;
    self.now_ms.set(now_ms);
    Ok(now_ms)
  }

  /// Whether a live resident slice already covers the used slots and stays far
  /// enough from expiry that no network round trip is needed.
  fn slice_covers(&self, scope: ConnLeaseScope, now_ms: u64) -> bool {
    let used = self.conn_used.borrow().get(&scope).copied().unwrap_or(0);
    let Some(slice) = self.node_quota.borrow().get(&scope).copied() else {
      return false;
    };
    slice.is_live(now_ms)
      && slice.granted > used
      && slice.expires_at_ms.saturating_sub(now_ms) > LEASE_RENEW_MARGIN_MS
  }

  /// Acquires the per-scope lease flight within one statement budget.
  ///
  /// The caller holds at most one flight lead at a time and never nests it with
  /// the snapshot reload flight, so a release and an acquisition of the same
  /// scope stay serialized while unrelated scopes remain independent.
  async fn acquire_lease_flight(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<FlightLead<'_, ConnLeaseScope>> {
    loop {
      if abort.is_aborted() {
        return Err(Error::Canceled);
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      if let Some(lead) = self.lease_flight.enter(scope) {
        return Ok(lead);
      }
      guarded_wait(self.lease_flight.wait(&scope), budget, abort).await?;
    }
  }

  /// Acquires the per-scope lease flight without any deadline.
  async fn acquire_lease_flight_unbounded(
    &self,
    scope: ConnLeaseScope,
  ) -> FlightLead<'_, ConnLeaseScope> {
    loop {
      if let Some(lead) = self.lease_flight.enter(scope) {
        return lead;
      }
      self.lease_flight.wait(&scope).await;
    }
  }

  /// Acquires or renews the durable slice of every finite layer.
  async fn ensure_slice(
    &self,
    plan: &ConnPlan,
    now_ms: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    for (scope, cap) in plan.scope_slot.iter().zip(plan.cap_slot) {
      let Some(cap) = cap else {
        continue;
      };
      if cap == 0 {
        continue;
      }
      let scope = *scope;
      self.scope_cap.borrow_mut().insert(scope, cap);
      // The local fast path never touches the flight: the resident slice
      // already covers the used slots and stays live well past the margin.
      if self.slice_covers(scope, now_ms) {
        continue;
      }
      let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
      // A waiter that queued behind another renewal must re-check the state the
      // leader just produced instead of renewing or reserving a second time.
      if self.slice_covers(scope, now_ms) {
        continue;
      }
      let used = self.conn_used.borrow().get(&scope).copied().unwrap_or(0);
      let current = self.node_quota.borrow().get(&scope).copied();
      if let Some(slice) = current
        && slice.is_live(now_ms)
        && slice.granted > used
      {
        match guarded(
          self.store.renew_slice(&slice, LEASE_TTL_MS, budget),
          budget,
          abort,
        )
        .await
        {
          Ok(renewed) => {
            self.node_quota.borrow_mut().insert(scope, renewed);
            continue;
          }
          Err(Error::LeaseLost) => {}
          Err(error) => return Err(error),
        }
      }
      let req = LeaseReq {
        scope,
        node_id: self.node_id,
        owner_id: self.owner_id,
        min_granted: 1,
        max_granted: lease_step(cap),
        ttl_ms: LEASE_TTL_MS,
        global_cap: cap,
      };
      let Some(slice) = guarded(self.store.reserve_slice(req, budget), budget, abort).await? else {
        return Err(Error::ConnLimitExceeded {
          tenant_id: plan.tenant_id,
          cap,
          used,
        });
      };
      self.node_quota.borrow_mut().insert(scope, slice);
    }
    Ok(())
  }
}

/// Synchronously pins every scope of an in-flight connection acquisition so a
/// concurrent release cannot delete an earlier layer's slice before every layer
/// finishes reserving and increments `conn_used`.
struct ScopePinGuard<'a> {
  scope_pin: &'a RefCell<HashMap<ConnLeaseScope, u32>>,
  scope_slot: [ConnLeaseScope; 4],
}

impl<'a> ScopePinGuard<'a> {
  /// Increments the active acquisition count of every scope in `scope_slot`.
  fn acquire(
    scope_pin: &'a RefCell<HashMap<ConnLeaseScope, u32>>,
    scope_slot: [ConnLeaseScope; 4],
  ) -> Self {
    {
      let mut map = scope_pin.borrow_mut();
      for scope in scope_slot {
        let next = map.get(&scope).copied().unwrap_or(0).saturating_add(1);
        map.insert(scope, next);
      }
    }
    Self {
      scope_pin,
      scope_slot,
    }
  }
}

impl Drop for ScopePinGuard<'_> {
  fn drop(&mut self) {
    let mut map = self.scope_pin.borrow_mut();
    for scope in self.scope_slot {
      match map.get(&scope).copied() {
        Some(cnt) if cnt > 1 => {
          map.insert(scope, cnt - 1);
        }
        Some(_) | None => {
          map.remove(&scope);
        }
      }
    }
  }
}
