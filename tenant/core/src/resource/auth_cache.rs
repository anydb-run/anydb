//! Per-core credential and grant LHD auth caches using exact bijective keys.

use core::{borrow::Borrow, cell::RefCell, hash::Hash};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::now_instant;
use anydb_spi_kv::KeyVersion;
use anydb_spi_type::{EngineId, TenantId};
use size_lru::{ENTRY_OVERHEAD, Lhd};

use crate::model::{CredentialRecord, GrantRecord};

const AUTH_CACHE_TTL: Duration = Duration::from_secs(5);
const PLANE_CACHE_MAX_PLANES: usize = 64;
const AUTH_ENTRY_CAP: usize = 1024;

pub(super) type CredCacheKey = Box<[u8]>;
pub(super) type GrantCacheKey = (u64, Option<u64>, u64);

#[derive(Clone)]
pub(super) struct CachedRow<T> {
  pub(super) row_key: Vec<u8>,
  pub(super) version: KeyVersion,
  pub(super) tenant_epoch: Option<u64>,
  pub(super) cached_at: Instant,
  pub(super) val: T,
}

pub(super) struct PrincipalAuthCaches {
  pub(super) creds: Lhd<CredCacheKey, CachedRow<CredentialRecord>>,
  pub(super) grants: Lhd<GrantCacheKey, CachedRow<GrantRecord>>,
}

impl PrincipalAuthCaches {
  fn new() -> Self {
    let budget = AUTH_ENTRY_CAP.saturating_mul(ENTRY_OVERHEAD as usize);
    Self {
      creds: Lhd::new(budget),
      grants: Lhd::new(budget),
    }
  }

  pub(super) fn reset_creds(&mut self) {
    let budget = AUTH_ENTRY_CAP.saturating_mul(ENTRY_OVERHEAD as usize);
    self.creds = Lhd::new(budget);
  }
}

thread_local! {
  static PRINCIPAL_AUTH_CACHES: RefCell<Lhd<u64, Rc<RefCell<PrincipalAuthCaches>>>> =
    RefCell::new(Lhd::new(PLANE_CACHE_MAX_PLANES.saturating_mul(ENTRY_OVERHEAD as usize)));
}

pub(super) fn remove_plane_auth_caches(plane_id: u64) {
  PRINCIPAL_AUTH_CACHES.with(|cell| cell.borrow_mut().rm(&plane_id));
}

pub(super) fn with_caches<R>(plane_id: u64, f: impl FnOnce(&mut PrincipalAuthCaches) -> R) -> R {
  let entry = PRINCIPAL_AUTH_CACHES.with(|cell| {
    let mut planes = cell.borrow_mut();
    if let Some(existing) = planes.get(&plane_id) {
      return Rc::clone(existing);
    }
    let created = Rc::new(RefCell::new(PrincipalAuthCaches::new()));
    planes.set(plane_id, Rc::clone(&created), 0);
    created
  });
  let mut guard = entry.borrow_mut();
  f(&mut guard)
}

pub(super) fn with_cred_cache_key<R>(
  tenant_id: TenantId,
  engine_id: EngineId,
  cred_key: &str,
  f: impl FnOnce(&[u8]) -> R,
) -> R {
  const STACK_CAP: usize = 256;
  let cred_bytes = cred_key.as_bytes();
  let total = 10_usize.saturating_add(cred_bytes.len());
  if total <= STACK_CAP {
    let mut buf = [0_u8; STACK_CAP];
    buf[..8].copy_from_slice(&tenant_id.get().to_be_bytes());
    buf[8..10].copy_from_slice(&engine_id.get().to_be_bytes());
    buf[10..total].copy_from_slice(cred_bytes);
    return f(&buf[..total]);
  }
  let mut buf = Vec::with_capacity(total);
  buf.extend_from_slice(&tenant_id.get().to_be_bytes());
  buf.extend_from_slice(&engine_id.get().to_be_bytes());
  buf.extend_from_slice(cred_bytes);
  f(&buf)
}

#[inline]
pub(super) fn cred_cache_key(
  tenant_id: TenantId,
  engine_id: EngineId,
  cred_key: &str,
) -> CredCacheKey {
  with_cred_cache_key(tenant_id, engine_id, cred_key, |key| Box::from(key))
}

pub(super) fn evict_cred_cache(
  plane_id: u64,
  tenant_id: TenantId,
  engine_id: EngineId,
  cred_key: &str,
) {
  with_cred_cache_key(tenant_id, engine_id, cred_key, |key| {
    with_caches(plane_id, |c| c.creds.rm(key));
  });
}

pub(super) fn evict_grant_cache(
  plane_id: u64,
  tenant_id: TenantId,
  resource_id: Option<u64>,
  principal_id: u64,
) {
  let key = (tenant_id.get(), resource_id, principal_id);
  with_caches(plane_id, |c| c.grants.rm(&key));
}

pub(super) fn probe_lhd<K, Q, T>(
  cache: &mut Lhd<K, CachedRow<T>>,
  key: &Q,
  tenant_epoch: Option<u64>,
) -> Option<CachedRow<T>>
where
  K: Borrow<Q> + Hash + Eq,
  Q: Hash + Eq + ?Sized,
  T: Clone,
{
  let now = now_instant();
  let hit = cache.get(key).and_then(|e| {
    let ok = now.saturating_duration_since(e.cached_at) < AUTH_CACHE_TTL
      && (e.tenant_epoch.is_none() || e.tenant_epoch == tenant_epoch);
    ok.then(|| e.clone())
  });
  if hit.is_none() {
    cache.rm(key);
  }
  hit
}
