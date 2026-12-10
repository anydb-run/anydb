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

use anydb_base::{
  DatabaseId, EngineKind, FlightLead, LeaseOwnerId, NodeId, RoleId, SingleFlight, TenantId,
  TimeoutBudget, guarded, guarded_wait,
};
use anydb_engine_spi::{ConnLease, EngineLoginReq};
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "test-support")]
use crate::lease_store::LocalLeaseStore;
#[cfg(feature = "test-support")]
use crate::lookup::NoopLoader;
use crate::{
  cache::{CacheObserved, TenantCache, TenantInvalidation},
  error::{Error, Result},
  key::ConnLeaseScope,
  lookup::{AuthLookup, DatabasePolicy, TenantLoader, build_lookup},
  model::{AclRecord, ConnLeaseSlice, TenantSnapshot},
  quota::{ConnPlan, check_cap, conn_plan, effective_cap, lease_scope_slot, lease_step},
  tikv::{ConnLeaseStore, LeaseReq},
  worker_node_id,
};

/// Bounded reload rounds under a racing invalidation.
const RELOAD_RETRY: u32 = 3;
/// Durable quota-slice time-to-live in PD TSO physical milliseconds.
pub const LEASE_TTL_MS: u64 = 30_000;
/// Remaining lifetime below which a live slice is renewed.
pub const LEASE_RENEW_MARGIN_MS: u64 = 10_000;
/// Default idle window during which a disconnected slice is kept.
///
/// A short grace absorbs the acquire/release/acquire sequence of pooled clients
/// without a cross-node reservation round trip. The infra worker must call
/// [`TenantPlane::flush_disconnect_grace`] periodically for the window to
/// expire; a deployment can still set zero to release immediately.
pub const DEFAULT_DISCONNECT_GRACE_MS: u64 = 5_000;
/// Raw node identifier of a single-node plane.
#[cfg(feature = "test-support")]
const LOCAL_NODE_RAW: u64 = 1;

/// Identity of one in-flight snapshot reload.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FlightKey {
  /// Reload keyed by tenant id.
  Id(TenantId),
  /// Reload keyed by routing name.
  Name(LocalHipStr<'static>),
}

/// Per-scope quota state kept in the one lazily grown connection map.
#[derive(Debug, Default)]
struct ConnSlot {
  /// Connections currently using this scope.
  used: u32,
  /// Resident durable slice, if one was granted.
  slice: Option<ConnLeaseSlice>,
  /// Layer cap recorded for a database scope known only at login time.
  cap: u32,
  /// Acquisitions currently pinning the scope.
  pin: u32,
  /// Time the last connection of this scope disconnected.
  release_at: Option<Instant>,
}

/// Per-core tenant auth plane backed by a `<prefix>_sys` snapshot cache.
///
/// The plane is shared by every handshake task of one core, so all mutable
/// state sits behind `RefCell`/`Cell` and no borrow crosses an await point.
pub struct TenantPlane<L, S> {
  cache: TenantCache,
  conn: RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
  now_ms: Cell<u64>,
  clock_base: Cell<Option<(Instant, u64)>>,
  grace_ms: Cell<u64>,
  loader: L,
  store: S,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  require_lease: bool,
  flight: SingleFlight<FlightKey>,
  lease_flight: SingleFlight<ConnLeaseScope>,
}

#[cfg(feature = "test-support")]
impl TenantPlane<NoopLoader, LocalLeaseStore> {
  /// Creates a plane that only serves snapshots installed by its owner.
  pub fn local(cap: usize) -> Result<Self> {
    Self::with_loader(cap, NoopLoader)
  }
}

#[cfg(feature = "test-support")]
impl<L: TenantLoader> TenantPlane<L, LocalLeaseStore> {
  /// Creates a plane whose per-core cache holds at most `cap` tenants.
  pub fn with_loader(cap: usize, loader: L) -> Result<Self> {
    let node_id = NodeId::new(LOCAL_NODE_RAW).ok_or(Error::CorruptValue)?;
    Self::assemble(
      cap,
      loader,
      LocalLeaseStore::new(),
      node_id,
      LeaseOwnerId::generate()?,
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
      conn: RefCell::new(HashMap::new()),
      now_ms: Cell::new(0),
      clock_base: Cell::new(None),
      grace_ms: Cell::new(DEFAULT_DISCONNECT_GRACE_MS),
      loader,
      store,
      node_id,
      owner_id,
      require_lease,
      flight: SingleFlight::new(),
      lease_flight: SingleFlight::new(),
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
    self.clock_base.set(Some((Instant::now(), now_ms)));
  }

  /// Sets the idle window that keeps a disconnected slice alive.
  #[inline]
  pub fn set_disconnect_grace_ms(&self, grace_ms: u64) {
    self.grace_ms.set(grace_ms);
  }

  /// Current idle window that keeps a disconnected slice alive.
  #[inline]
  pub fn disconnect_grace_ms(&self) -> u64 {
    self.grace_ms.get()
  }

  /// Current local monotonic millisecond.
  ///
  /// The value is seeded from the last PD TSO observation and only advances
  /// with the local monotonic clock, so a login never pays a TSO round trip
  /// merely to read the current second.
  #[inline]
  pub fn local_now_ms(&self) -> u64 {
    match self.clock_base.get() {
      Some((at, base)) => base.saturating_add(at.elapsed().as_millis() as u64),
      None => self.now_ms.get(),
    }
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

  /// Returns the cached ACL records of one engine-local role.
  ///
  /// The records are cloned from the resident snapshot; an engine therefore
  /// reads the same ACL truth the login path authenticated against and never
  /// keeps a sidecar `Vec` that a peer's CDC change cannot invalidate.
  pub fn acl_li(&self, tenant_id: TenantId, engine: EngineKind, role_id: RoleId) -> Vec<AclRecord> {
    self
      .cache
      .snapshot(tenant_id)
      .map_or_else(Vec::new, |entry| {
        entry.acl_li(engine, role_id).cloned().collect()
      })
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
    let mut conn = self.conn.borrow_mut();
    let slot = conn.entry(slice.scope).or_default();
    if slot.cap == 0 {
      slot.cap = slice.granted;
    }
    slot.slice = Some(slice);
  }

  /// Resident durable quota slice of one scope.
  #[inline]
  pub fn lease_slice(&self, scope: ConnLeaseScope) -> Option<ConnLeaseSlice> {
    self.conn.borrow().get(&scope).and_then(|slot| slot.slice)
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
    let mut conn = self.conn.borrow_mut();
    if scope_slot
      .iter()
      .any(|scope| conn.get(scope).is_none_or(|slot| slot.used == 0))
    {
      return Err(Error::LeaseUnderflow);
    }
    for scope in scope_slot {
      if let Some(slot) = conn.get_mut(&scope) {
        slot.used = slot.used.saturating_sub(1);
      }
    }
    Ok(())
  }

  /// Validates every finite layer before mutating any counter.
  fn acquire_with_plan(&self, plan: &ConnPlan) -> Result<ConnLease> {
    let now_ms = self.local_now_ms();
    let mut conn = self.conn.borrow_mut();
    for (scope, cap) in plan.scope_slot.iter().zip(plan.cap_slot) {
      let slot = conn.get(scope);
      let effective = effective_cap(
        cap,
        slot.and_then(|slot| slot.slice.as_ref()),
        now_ms,
        self.require_lease,
      );
      let current = slot.map_or(0, |slot| slot.used);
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
      let slot = conn.entry(scope).or_default();
      slot.used = slot.used.saturating_add(1);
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
    let now_ms = self.monotonic_now(budget, abort).await?;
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
    let _pin = ScopePinGuard::acquire(&self.conn, plan.scope_slot);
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
    self.clock_base.set(Some((Instant::now(), now_ms)));
    Ok(now_ms)
  }

  /// Returns the local monotonic clock, seeding it once from PD.
  ///
  /// Only the first acquisition after construction pays the TSO read; every
  /// later login path is a local cell read, and a slice is renewed or reserved
  /// only when the monotonic deadline really crosses the renewal margin.
  async fn monotonic_now(&self, budget: TimeoutBudget, abort: &AbortToken) -> Result<u64> {
    if self.clock_base.get().is_some() {
      return Ok(self.local_now_ms());
    }
    self.refresh_now(budget, abort).await
  }

  /// Whether a live resident slice already covers the used slots and stays far
  /// enough from expiry that no network round trip is needed.
  fn slice_covers(&self, scope: ConnLeaseScope, now_ms: u64) -> bool {
    let conn = self.conn.borrow();
    let Some(slot) = conn.get(&scope) else {
      return false;
    };
    let Some(slice) = slot.slice else {
      return false;
    };
    slice.is_live(now_ms)
      && slice.granted > slot.used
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
      {
        let mut conn = self.conn.borrow_mut();
        let slot = conn.entry(scope).or_default();
        slot.cap = cap;
        // A reconnecting client cancels any pending disconnect release.
        slot.release_at = None;
      }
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
      let (used, current) = {
        let conn = self.conn.borrow();
        let slot = conn.get(&scope);
        (
          slot.map_or(0, |slot| slot.used),
          slot.and_then(|slot| slot.slice),
        )
      };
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
            self.conn.borrow_mut().entry(scope).or_default().slice = Some(renewed);
            continue;
          }
          Err(error) => match Error::from(error) {
            Error::LeaseLost => {}
            error => return Err(error),
          },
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
      self.conn.borrow_mut().entry(scope).or_default().slice = Some(slice);
    }
    Ok(())
  }

  /// Defers one idle slice release until the disconnect grace elapses.
  ///
  /// Returns `true` when the release was deferred and the caller must keep the
  /// slice, or `false` when the slice must be deleted immediately.
  fn defer_release(&self, scope: ConnLeaseScope) -> bool {
    let grace = self.grace_ms.get();
    if grace == 0 {
      return false;
    }
    self.conn.borrow_mut().entry(scope).or_default().release_at = Some(Instant::now());
    true
  }

  /// Deletes every idle slice whose disconnect grace already elapsed.
  ///
  /// The infra core calls this periodically. A scope that a new connection
  /// re-entered cancels its pending release during acquisition, so the sweep only
  /// sees genuinely idle slices.
  pub async fn flush_disconnect_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let grace = self.grace_ms.get();
    if grace == 0 {
      return Ok(0);
    }
    let now = Instant::now();
    let expired_li: Vec<ConnLeaseScope> = {
      let conn = self.conn.borrow();
      conn
        .iter()
        .filter(|(_, slot)| {
          slot
            .release_at
            .is_some_and(|at| now.duration_since(at).as_millis() as u64 >= grace)
        })
        .map(|(scope, _)| *scope)
        .collect()
    };
    let mut released = 0_usize;
    for scope in expired_li {
      let _lead = self.acquire_lease_flight(scope, budget, abort).await?;
      let slice = {
        let mut conn = self.conn.borrow_mut();
        let Some(slot) = conn.get_mut(&scope) else {
          continue;
        };
        slot.release_at = None;
        if slot.used > 0 || slot.pin > 0 {
          continue;
        }
        slot.cap = 0;
        slot.slice.take()
      };
      let Some(slice) = slice else {
        continue;
      };
      match guarded(self.store.release_slice(&slice, budget), budget, abort).await {
        Ok(()) => released = released.saturating_add(1),
        Err(error) => match Error::from(error) {
          Error::LeaseLost => released = released.saturating_add(1),
          error => return Err(error),
        },
      }
    }
    Ok(released)
  }
}

/// Synchronously pins every scope of an in-flight connection acquisition so a
/// concurrent release cannot delete an earlier layer's slice before every layer
/// finishes reserving and increments `conn_used`.
struct ScopePinGuard<'a> {
  conn: &'a RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
  scope_slot: [ConnLeaseScope; 4],
}

impl<'a> ScopePinGuard<'a> {
  /// Increments the active acquisition count of every scope in `scope_slot`.
  fn acquire(
    conn: &'a RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
    scope_slot: [ConnLeaseScope; 4],
  ) -> Self {
    {
      let mut map = conn.borrow_mut();
      for scope in scope_slot {
        let slot = map.entry(scope).or_default();
        slot.pin = slot.pin.saturating_add(1);
      }
    }
    Self { conn, scope_slot }
  }
}

impl Drop for ScopePinGuard<'_> {
  fn drop(&mut self) {
    let mut map = self.conn.borrow_mut();
    for scope in self.scope_slot {
      if let Some(slot) = map.get_mut(&scope) {
        slot.pin = slot.pin.saturating_sub(1);
      }
    }
  }
}
