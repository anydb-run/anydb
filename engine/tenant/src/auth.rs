//! Per-core tenant authentication and linear connection-lease enforcement.
//!
//! [`TenantPlane`] implements the shared [`EngineAuthSpi`] contract against the
//! snapshot cache. A login resolves from one cache probe, and a connection
//! lease is accounted in local `ihash` counters, so neither path performs a
//! cross-keyspace read.

use core::{
  cell::{Cell, RefCell},
  hash::Hash,
  result::Result as CoreResult,
};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, RoleId, RoleScope, TenantId,
  TimeoutCeiling, now_us,
};
use anydb_catalog::BoundedLru;
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  cache::{TenantCache, TenantInvalidation},
  error::{Error, Result},
  model::TenantSnapshot,
};

/// Tenant metadata and verifier returned by [`EngineAuthSpi::resolve_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthLookup {
  /// Immutable authenticated session identity.
  pub identity: SessionIdentity,
  /// Protocol verifier used by the engine-specific handshake.
  pub credential: AuthCredential,
  /// Tenant owning this session.
  pub tenant_id: TenantId,
}

/// Cache key of one successful login.
///
/// The database name and TLS state participate because both change the
/// resolved identity and whether the tenant TLS policy admits the attempt.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LoginKey {
  engine: EngineKind,
  tenant_name: LocalHipStr<'static>,
  role_name: LocalHipStr<'static>,
  database_name: LocalHipStr<'static>,
  is_tls: bool,
}

impl LoginKey {
  fn new(req: &EngineLoginReq<'_>, tenant_name: &str, role_name: &str) -> Self {
    Self {
      engine: req.engine,
      tenant_name: LocalHipStr::from(tenant_name),
      role_name: LocalHipStr::from(role_name),
      database_name: LocalHipStr::from(req.database_name),
      is_tls: req.is_tls,
    }
  }
}

/// Default lease TTL when no durable `SYS_CONN_LEASE` sweeper is configured.
pub const DEFAULT_CONN_LEASE_TTL_MS: u64 = 30_000;

/// Shared per-tenant connection counters.
type TenantConnMap = RefCell<HashMap<(EngineKind, TenantId), u32>>;
/// Shared per-role connection counters.
type RoleConnMap = RefCell<HashMap<(EngineKind, TenantId, RoleId), u32>>;

/// Per-core tenant auth plane backed by a `<prefix>_sys` snapshot cache.
///
/// The plane is shared by every handshake task of one core, so all mutable
/// state sits behind `RefCell`/`Cell` and no borrow crosses an await point.
pub struct TenantPlane {
  cache: RefCell<TenantCache>,
  login: RefCell<BoundedLru<LoginKey, AuthLookup>>,
  tenant_conn: TenantConnMap,
  role_conn: RoleConnMap,
  lease_seq: Cell<u64>,
  lease_ttl_ms: u64,
}

impl TenantPlane {
  /// Creates a plane whose per-core caches hold at most `cap` tenants.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      cache: RefCell::new(TenantCache::new(cap)?),
      login: RefCell::new(BoundedLru::new(cap).map_err(|_| Error::Capacity { cap })?),
      tenant_conn: RefCell::new(HashMap::with_capacity(cap)),
      role_conn: RefCell::new(HashMap::with_capacity(cap)),
      lease_seq: Cell::new(0),
      lease_ttl_ms: DEFAULT_CONN_LEASE_TTL_MS,
    })
  }

  /// Overrides the lease TTL written into [`ConnLease::expires_at_ms`].
  #[must_use]
  pub const fn with_lease_ttl_ms(mut self, lease_ttl_ms: u64) -> Self {
    self.lease_ttl_ms = lease_ttl_ms;
    self
  }

  /// Installs one tenant snapshot loaded from `<prefix>_sys`.
  ///
  /// Cached logins are dropped so no lookup can outlive the metadata revision
  /// that produced it.
  pub fn install_snapshot(&mut self, snapshot: TenantSnapshot) {
    self.cache.borrow_mut().install(snapshot);
    self.login.borrow_mut().clear();
  }

  /// Applies one `engine/cdc` invalidation message.
  ///
  /// The snapshot is evicted and every cached login is dropped; the next login
  /// waits for the reload instead of serving stale credentials or caps.
  pub fn apply_invalidation(&mut self, msg: TenantInvalidation) {
    self.cache.borrow_mut().invalidate(msg.tenant_id);
    self.login.borrow_mut().clear();
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn cached_tenant_cnt(&self) -> usize {
    self.cache.borrow().len()
  }

  /// Number of cached login lookups.
  #[inline]
  pub fn cached_login_cnt(&self) -> usize {
    self.login.borrow().len()
  }

  /// Resolves one login against the local snapshot cache.
  ///
  /// A `TenantNotResident` miss tells the owner to reload that tenant from
  /// `<prefix>_sys`; the hot path never performs the read itself.
  pub fn resolve_login(&self, req: &EngineLoginReq<'_>) -> Result<AuthLookup> {
    let resolved = req.resolve();
    let tenant_name = resolved.tenant_name.ok_or(Error::UnknownTenant)?;
    let key = LoginKey::new(req, tenant_name, resolved.role_name);
    if let Some(lookup) = self.login.borrow().get(&key) {
      return Ok(lookup);
    }
    let mut cache = self.cache.borrow_mut();
    let snapshot = cache.tenant_by_name(tenant_name)?;
    let lookup = build_lookup(&snapshot, req, resolved.role_name)?;
    drop(cache);
    self.login.borrow_mut().insert(key, lookup.clone());
    Ok(lookup)
  }

  /// Reserves one connection slot across the tenant, engine and role caps.
  pub fn acquire_conn(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Result<ConnLease> {
    let snapshot = self
      .cache
      .borrow()
      .snapshot(tenant_id)
      .ok_or(Error::TenantNotResident { tenant_id })?;
    // Tenant and engine caps aggregate across roles and databases.
    let tenant_cap = snapshot.conn_cap(engine, None);
    let mut tenant_conn = self.tenant_conn.borrow_mut();
    let tenant_used = tenant_conn.get(&(engine, tenant_id)).copied().unwrap_or(0);
    if let Some(cap) = tenant_cap.filter(|cap| tenant_used >= *cap) {
      return Err(Error::ConnLimitExceeded {
        tenant_id,
        cap,
        used: tenant_used,
      });
    }
    // A zero `rolconnlimit` forbids every connection and a negative one inherits.
    let role_cap = snapshot
      .role_by_id(engine, role_id)
      .and_then(|role| match role.conn_limit {
        0 => Some(0_u32),
        cap if cap > 0 => Some(cap as u32),
        _ => None,
      });
    let mut role_conn = self.role_conn.borrow_mut();
    let role_used = role_conn
      .get(&(engine, tenant_id, role_id))
      .copied()
      .unwrap_or(0);
    if let Some(cap) = role_cap.filter(|cap| role_used >= *cap) {
      return Err(Error::ConnLimitExceeded {
        tenant_id,
        cap,
        used: role_used,
      });
    }
    *tenant_conn.entry((engine, tenant_id)).or_insert(0) += 1;
    *role_conn.entry((engine, tenant_id, role_id)).or_insert(0) += 1;
    drop(role_conn);
    drop(tenant_conn);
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
    let tenant_key = (lease.engine(), lease.tenant_id());
    let role_key = (lease.engine(), lease.tenant_id(), lease.role_id());
    let mut tenant_conn = self.tenant_conn.borrow_mut();
    let mut role_conn = self.role_conn.borrow_mut();
    if !tenant_conn.contains_key(&tenant_key) || !role_conn.contains_key(&role_key) {
      return Err(Error::LeaseUnderflow);
    }
    decrement(&mut tenant_conn, tenant_key);
    decrement(&mut role_conn, role_key);
    Ok(())
  }
}

impl EngineAuthSpi for TenantPlane {
  type Lookup = AuthLookup;

  async fn resolve_auth(&self, req: &EngineLoginReq<'_>) -> CoreResult<Self::Lookup, BaseError> {
    self.resolve_login(req).map_err(BaseError::from)
  }

  async fn acquire_conn_lease(
    &self,
    engine: EngineKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> CoreResult<ConnLease, BaseError> {
    self
      .acquire_conn(engine, tenant_id, db_id, role_id)
      .map_err(BaseError::from)
  }

  async fn release_conn_lease(&self, lease: ConnLease) -> CoreResult<(), BaseError> {
    self.release_conn(lease).map_err(BaseError::from)
  }

  async fn renew_conn_lease(
    &self,
    lease: &ConnLease,
    ttl_ms: u64,
  ) -> CoreResult<ConnLease, BaseError> {
    Ok(ConnLease::new(
      lease.engine(),
      lease.tenant_id(),
      lease.db_id(),
      lease.role_id(),
      lease.lease_id(),
      now_ms().saturating_add(ttl_ms),
    ))
  }
}

/// Current coarse Unix millisecond timestamp.
#[inline]
fn now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1000
}

/// Builds the authenticated identity from one resident snapshot.
fn build_lookup(
  snapshot: &TenantSnapshot,
  req: &EngineLoginReq<'_>,
  role_name: &str,
) -> Result<AuthLookup> {
  let meta = &snapshot.meta;
  if !meta.enabled_engines.contains(req.engine) {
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
  let role = snapshot
    .role(req.engine, role_name)
    .filter(|role| role.can_login)
    .ok_or(Error::RoleNotAuthorized)?;
  // A platform binding may widen the tenant-local role scope, never narrow
  // it: `RoleScope` orders the cluster superuser first.
  let scope = snapshot
    .binding(role.role_id)
    .map_or(role.scope, |binding| binding.scope.min(role.scope));
  let identity = SessionIdentity {
    engine: req.engine,
    tenant_id: meta.tenant_id,
    tenant_name: meta.name.clone(),
    db_id: parse_database_id(req.database_name),
    db_name: LocalHipStr::from(req.database_name),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope,
    is_superuser: scope == RoleScope::ClusterSuperuser,
    bypass_rls: role.bypass_rls,
    can_replicate: role.can_replicate,
    require_tls: meta.require_tls,
    tenant_ceiling: meta.timeout_ceiling,
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: role.timeout_ceiling,
    effective_conn_limit: snapshot.conn_cap(req.engine, Some(role)),
  };
  Ok(AuthLookup {
    identity,
    credential: role.credential.clone(),
    tenant_id: meta.tenant_id,
  })
}

/// Parses the numeric database name of one login request.
///
/// Protocol engines that route databases by name resolve the id before this
/// layer; a non-numeric name keeps the reserved database id zero.
#[inline]
fn parse_database_id(name: &str) -> DatabaseId {
  name
    .parse::<u64>()
    .map_or(DatabaseId::new(0), DatabaseId::new)
}

/// Decrements one counter and removes the key once it reaches zero.
fn decrement<K: Eq + Hash>(map: &mut HashMap<K, u32>, key: K) {
  let remove = match map.get_mut(&key) {
    Some(value) if *value > 1 => {
      *value -= 1;
      false
    }
    Some(_) => true,
    None => false,
  };
  if remove {
    map.remove(&key);
  }
}
