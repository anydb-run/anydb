//! Per-core tenant authentication and durable connection-lease enforcement.
//!
//! [`TenantPlane`] implements the shared [`anydb_engine_spi::EngineAuthSpi`]
//! contract against the unified snapshot cache. A login resolves from one cache
//! probe; a connection lease is accounted in local `ihash` counters, so neither
//! path performs a cross-keyspace read. The async SPI methods own the
//! `<prefix>_sys` reload and `SYS_CONN_LEASE` slice seams, so a cold login or an
//! evicted snapshot reloads instead of being reported as an authentication
//! failure.

pub(crate) mod identity;
mod idle;
mod pin;
mod renew;
mod spi;
use core::{
  array::from_fn,
  cell::{Cell, RefCell},
};
use std::time::Instant;

use anydb_base::{
  DatabaseId, EngineKind, FlightLead, LeaseOwnerId, NodeId, RoleId, SingleFlight, TenantId,
  TimeoutBudget, guarded, guarded_wait, now_ms as base_now_ms,
};
use anydb_engine_spi::{ConnLease, EngineLoginReq};
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

pub(crate) use self::identity::IdentityFuture;
pub use self::identity::IdentityLoader;
use self::{
  identity::{IdentityHook, hook},
  idle::drop_idle_slot,
  pin::{ConnSlot, FreshSlice, ScopePinGuard},
};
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
/// Longest interval the synchronous path may extrapolate from one PD TSO read.
///
/// A shorter window bounds clock drift after a suspend or a hypervisor pause:
/// the login path re-reads PD TSO before the cached anchor can hide an expired
/// slice, then re-anchors so the error never accumulates.
const CLOCK_SYNC_WINDOW_MS: u64 = 1_000;
/// Identity of one in-flight snapshot reload.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FlightKey {
  /// Reload keyed by tenant id.
  Id(TenantId),
  /// Reload keyed by routing name.
  Name(LocalHipStr<'static>),
}

/// Last PD TSO sample and the two local clocks that age it.
#[derive(Debug, Clone, Copy)]
struct ClockBase {
  /// Monotonic instant of the sample.
  mono: Instant,
  /// Executor wall clock of the sample in Unix milliseconds; it includes
  /// suspend time, unlike the monotonic instant.
  wall_ms: u64,
  /// PD TSO physical millisecond observed at the sample.
  ms: u64,
}

/// Per-core tenant auth plane backed by a `<prefix>_sys` snapshot cache.
///
/// The plane is shared by every handshake task of one core, so all mutable
/// state sits behind `RefCell`/`Cell` and no borrow crosses an await point.
pub struct TenantPlane<L, S> {
  cache: TenantCache,
  conn: RefCell<HashMap<ConnLeaseScope, ConnSlot>>,
  now_ms: Cell<u64>,
  clock_base: Cell<Option<ClockBase>>,
  grace_ms: Cell<u64>,
  loader: L,
  store: S,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  flight: SingleFlight<FlightKey>,
  lease_flight: SingleFlight<ConnLeaseScope>,
  /// Never-aborted source backing the release seam, which carries no caller
  /// cancellation token of its own.
  release_abort: AbortSource,
  /// Scoped login loader, present when the loader can narrow the read.
  identity: Option<IdentityHook<L>>,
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
    Self::assemble(cap, loader, store, node_id, owner_id, None)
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
  ) -> Result<Self>
  where
    L: IdentityLoader,
  {
    let node_id = worker_node_id(cluster_node_id, core_id).ok_or(Error::InvalidWorkerId)?;
    Self::assemble(cap, loader, store, node_id, owner_id, Some(hook::<L>()))
  }

  fn assemble(
    cap: usize,
    loader: L,
    store: S,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    identity: Option<IdentityHook<L>>,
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
      flight: SingleFlight::new(),
      lease_flight: SingleFlight::new(),
      release_abort: AbortSource::new(),
      identity,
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
    self.clock_base.set(Some(ClockBase {
      mono: Instant::now(),
      wall_ms: base_now_ms(),
      ms: now_ms,
    }));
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

  /// Current PD-clock estimate.
  ///
  /// The value extrapolates from the last PD TSO observation with the larger of
  /// the monotonic and wall-clock elapsed time. The wall clock includes suspend
  /// time on Linux, so a paused node cannot keep believing an expired slice is
  /// live. [`Self::monotonic_now`] re-anchors to PD TSO once
  /// [`CLOCK_SYNC_WINDOW_MS`] passes.
  #[inline]
  pub fn local_now_ms(&self) -> u64 {
    match self.clock_base.get() {
      Some(base) => {
        let mono_elapsed = base.mono.elapsed().as_millis() as u64;
        let wall_elapsed = base_now_ms().saturating_sub(base.wall_ms);
        base.ms.saturating_add(mono_elapsed.max(wall_elapsed))
      }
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

  /// Number of resident connection-quota scope rows.
  ///
  /// A connection whose every layer is unlimited owns no row, so this value
  /// stays flat under a peak of such connections.
  #[inline]
  pub fn resident_scope_cnt(&self) -> usize {
    self.conn.borrow().len()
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
      .or_else(|| self.cache.identity_by_id(tenant_id, engine, role_id))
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
    slot.releasing = false;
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
  ///
  /// Every finite layer must already hold a live durable slice; the async login
  /// path installs them through [`Self::acquire_conn_lease`].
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
  /// The consumed lease only decrements the layers it recorded at acquisition.
  pub fn release_conn(&self, lease: ConnLease) -> Result<()> {
    let scope_slot = lease_scope_slot(
      lease.engine(),
      lease.tenant_id(),
      lease.db_id(),
      lease.role_id(),
    );
    // A layer unlimited at acquisition may be counted by a newer connection now.
    let counted = lease.counted_layers();
    let mut conn = self.conn.borrow_mut();
    let owns = |i, s| counted[i] && conn.get(s).is_some_and(|x| x.counted);
    if !scope_slot.iter().enumerate().any(|(i, s)| owns(i, s)) {
      // An unlimited-only lease never wrote a counter, so its release is a no-op.
      return Ok(());
    }
    if scope_slot
      .iter()
      .enumerate()
      .any(|(i, s)| owns(i, s) && conn.get(s).is_some_and(|slot| slot.used == 0))
    {
      return Err(Error::LeaseUnderflow);
    }
    for (layer, scope) in scope_slot.into_iter().enumerate() {
      if !counted[layer] {
        continue;
      }
      if let Some(slot) = conn.get_mut(&scope)
        && slot.counted
      {
        slot.used = slot.used.saturating_sub(1);
      }
      drop_idle_slot(&mut conn, scope);
    }
    Ok(())
  }

  /// Validates every finite layer before mutating any counter.
  fn acquire_with_plan(&self, plan: &ConnPlan) -> Result<ConnLease> {
    let now_ms = self.local_now_ms();
    let mut conn = self.conn.borrow_mut();
    for (scope, cap) in plan.active_li() {
      let slot = conn.get(&scope);
      let resident = slot.and_then(|slot| {
        if slot.releasing {
          None
        } else {
          slot.slice.as_ref()
        }
      });
      let effective = effective_cap(Some(cap), resident, now_ms);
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
    for (scope, _) in plan.active_li() {
      let slot = conn.entry(scope).or_default();
      slot.counted = true;
      slot.used = slot.used.saturating_add(1);
    }
    Ok(ConnLease::with_counted_layers(
      plan.engine,
      plan.tenant_id,
      plan.db_id,
      plan.role_id,
      from_fn(|layer| plan.cap_slot[layer].is_some()),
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
          if !self.cache.mark_absent_if_fresh(tenant_name, observed) {
            // A create or drop of this name raced the load, so the `None`
            // result may already be stale. Retry instead of confirming an
            // absence that would hide the new tenant for a whole TTL.
            drop(lead);
            continue;
          }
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
      .or_else(|| {
        self.cache.identity_entry(
          identity.tenant_name.as_str(),
          identity.engine,
          identity.role_name.as_str(),
        )
      })
      .ok_or(Error::TenantNotResident)?;
    let plan = conn_plan(
      &entry,
      identity.engine,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
      lookup.db_cap,
    )?;
    // A layer whose known cap is zero can never admit this connection, so the
    // remote reservation of an earlier layer would only leak a grant.
    self.reject_known_zero(&plan)?;
    let mut fresh = FreshSlice::default();
    let pin = ScopePinGuard::acquire(&self.conn, &plan);
    let ensured = self
      .ensure_slice(&plan, now_ms, budget, abort, &mut fresh)
      .await;
    let result = match ensured {
      Ok(()) => self.acquire_counted(lookup),
      Err(error) => Err(error),
    };
    // The pin must be released before a return may claim an unused scope.
    drop(pin);
    if result.is_err() {
      self.return_unused_li(&fresh).await;
    }
    result
  }

  /// Rejects a plan with a known zero cap before any remote grant.
  fn reject_known_zero(&self, plan: &ConnPlan) -> Result<()> {
    let conn = self.conn.borrow();
    for (scope, cap) in plan.active_li() {
      if cap == 0 {
        return Err(Error::ConnLimitExceeded {
          tenant_id: plan.tenant_id,
          cap,
          used: conn.get(&scope).map_or(0, |slot| slot.used),
        });
      }
    }
    Ok(())
  }

  /// Counts one connection against the plan of the current snapshot.
  fn acquire_counted(&self, lookup: &AuthLookup) -> Result<ConnLease> {
    let identity = &lookup.identity;
    let entry = self
      .cache
      .snapshot(identity.tenant_id)
      .or_else(|| {
        self.cache.identity_entry(
          identity.tenant_name.as_str(),
          identity.engine,
          identity.role_name.as_str(),
        )
      })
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
    self.clock_base.set(Some(ClockBase {
      mono: Instant::now(),
      wall_ms: base_now_ms(),
      ms: now_ms,
    }));
    Ok(now_ms)
  }

  /// Returns a PD clock estimate, re-anchoring after the sync window.
  ///
  /// One acquisition per [`CLOCK_SYNC_WINDOW_MS`] pays a TSO read; the rest are
  /// local cell reads. Re-anchoring bounds drift instead of extrapolating a
  /// single cold-start sample forever.
  async fn monotonic_now(&self, budget: TimeoutBudget, abort: &AbortToken) -> Result<u64> {
    if let Some(base) = self.clock_base.get() {
      let mono_age = base.mono.elapsed().as_millis() as u64;
      let wall_age = base_now_ms().saturating_sub(base.wall_ms);
      if mono_age < CLOCK_SYNC_WINDOW_MS && wall_age < CLOCK_SYNC_WINDOW_MS {
        return Ok(self.local_now_ms());
      }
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
    if slot.releasing {
      return false;
    }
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

  /// Acquires or renews the durable slice of every finite layer.
  async fn ensure_slice(
    &self,
    plan: &ConnPlan,
    now_ms: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
    fresh: &mut FreshSlice,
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
            self.install_slice(scope, renewed);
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
      self.install_slice(scope, slice);
      fresh.record(scope, slice);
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
}
