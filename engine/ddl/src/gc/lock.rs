//! Keyspace safe-point control plane and `SYS_GC_LEASE` stamp guard.

use core::{cell::RefCell, str::from_utf8};
use std::time::Instant;

use anydb_base::{TimeoutBudget, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc_u64};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, GcLease, SYS_GC_LEASE, gc_lease_key, is_cas_conflict,
  table_prefix_with,
};
use anydb_cdc::{GcSafePoint, SafePointRegistration};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use ihash::{HashMap, HashMapExt};
use ordkey::next_key;

use super::{GC_TASK_PAGE, GcQueue, gc_prefix_upper};
use crate::error::{Error, Result, commit_ddl_mutations, commit_ddl_txn_mutations};

/// Sub-row tag of durable GC safe-point barriers inside `SYS_GC_LEASE`.
const KV_GC_BARRIER_ROW_TAG: u8 = b'b';
/// Sub-row tag of durable per-keyspace GC safe-point watermarks inside `SYS_GC_LEASE`.
const KV_GC_WATERMARK_ROW_TAG: u8 = b'w';
/// Encoded byte width of one durable GC barrier row (`safe_point_ts || expire_ts_ms`).
const KV_GC_BARRIER_LEN: usize = 16;
/// Encoded byte width of one durable GC watermark row (`txn_safe_point || gc_safe_point`).
const KV_GC_WATERMARK_LEN: usize = 16;
/// Maximum CAS retries for persistent barrier and watermark updates.
const KV_SAFE_POINT_CAS_RETRY: usize = 4;

/// Synchronous callback notifying an engine core when its local barrier floor changes.
pub type SafePointFloorHook = fn(usize, Option<u64>);

fn kv_barrier_prefix(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(KV_GC_BARRIER_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

fn kv_barrier_key(keyspace_id: u32, barrier_id: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4 + barrier_id.len());
  out.push(KV_GC_BARRIER_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out.extend_from_slice(barrier_id.as_bytes());
  out
}

pub(super) fn kv_barrier_id_from_key(keyspace_id: u32, key: &[u8]) -> Option<&str> {
  let prefix = kv_barrier_prefix(keyspace_id);
  let tail = key.strip_prefix(prefix.as_slice())?;
  from_utf8(tail).ok()
}

fn kv_watermark_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(KV_GC_WATERMARK_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

fn encode_kv_pair(first: u64, second: u64) -> [u8; 16] {
  let mut out = [0_u8; 16];
  out[..8].copy_from_slice(&first.to_be_bytes());
  out[8..].copy_from_slice(&second.to_be_bytes());
  out
}

fn decode_kv_pair(raw: &[u8]) -> Result<(u64, u64)> {
  if raw.len() != KV_GC_BARRIER_LEN {
    return Err(Error::Catalog(Box::new(CatalogError::CorruptValue)));
  }
  let mut first = [0_u8; 8];
  first.copy_from_slice(&raw[..8]);
  let mut second = [0_u8; 8];
  second.copy_from_slice(&raw[8..]);
  Ok((u64::from_be_bytes(first), u64::from_be_bytes(second)))
}

fn decode_kv_watermark(raw: &[u8]) -> Result<GcBound> {
  if raw.len() != KV_GC_WATERMARK_LEN {
    return Err(Error::Catalog(Box::new(CatalogError::CorruptValue)));
  }
  let (txn_safe_point, gc_safe_point) = decode_kv_pair(raw)?;
  Ok(GcBound {
    txn_safe_point,
    gc_safe_point,
  })
}

async fn scan_kv_barriers_in_txn<T: KvTxn>(
  txn: &T,
  keyspace_id: u32,
  now_ms: u64,
  deadline: Option<anydb_spi_type::DeadlineMs>,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  let begin = kv_barrier_prefix(keyspace_id);
  let end = gc_prefix_upper(&begin);
  let mut cursor = begin;
  let mut floor: Option<u64> = None;
  let mut expired = Vec::new();
  loop {
    let pair_li = txn
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), GC_TASK_PAGE as usize),
        deadline,
      )
      .await?;
    let Some(last) = pair_li.last().map(|pair| pair.key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == GC_TASK_PAGE as usize;
    for pair in pair_li {
      let (safe_point, expire_ts_ms) = decode_kv_pair(&pair.val)?;
      if expire_ts_ms > now_ms {
        if safe_point != 0 {
          floor = Some(floor.map_or(safe_point, |cur| cur.min(safe_point)));
        }
      } else if expired.len() < GC_TASK_PAGE as usize {
        expired.push(pair.key);
      }
    }
    if !full_page {
      break;
    }
    cursor = next_key(&last);
    if cursor >= end {
      break;
    }
  }
  Ok((floor, expired))
}

/// Loads the minimum live durable GC barrier timestamp for `keyspace_id` at `now_ms`.
pub(super) async fn kv_barrier_floor_and_expired<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let res = scan_kv_barriers_in_txn(&txn, keyspace_id, now_ms, deadline).await;
  let _ = txn.rollback().await;
  res
}

/// Loads the minimum live durable GC barrier timestamp for `keyspace_id` at `now_ms`.
pub(super) async fn kv_barrier_floor<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let (floor, _) = kv_barrier_floor_and_expired(backend, keyspace_id, now_ms, budget).await?;
  Ok(floor)
}

/// Deletes expired durable GC barrier rows best-effort while ignoring CAS races.
pub(super) async fn kv_prune_expired_barriers<B: KvStore>(
  backend: &B,
  expired_keys: Vec<Vec<u8>>,
  budget: TimeoutBudget,
) -> Result<()> {
  if expired_keys.is_empty() {
    return Ok(());
  }
  let mutation_li: Vec<CatalogMutation> = expired_keys
    .iter()
    .map(|key| CatalogMutation::delete(key))
    .collect();
  match commit_ddl_mutations(backend, mutation_li, budget).await {
    Ok(_) => Ok(()),
    Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(()),
    Err(err) => Err(err),
  }
}

/// Loads the persisted `(txn_safe_point, gc_safe_point)` bound for `keyspace_id`.
pub(super) async fn kv_load_watermark<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  budget: TimeoutBudget,
) -> Result<GcBound> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let key = kv_watermark_key(keyspace_id);
  let raw = match txn.get(&key, deadline).await {
    Ok(raw) => {
      let _ = txn.rollback().await;
      raw
    }
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
  };
  match raw {
    Some(bytes) => decode_kv_watermark(&bytes),
    None => Ok(GcBound::default()),
  }
}

/// Atomically advances and persists `(txn_safe_point, gc_safe_point)` in KV while
/// re-verifying every live durable barrier inside the same serializable transaction.
pub(super) async fn kv_advance_watermark<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  target: GcBound,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<GcBound> {
  let deadline = budget.effective_deadline_checked()?;
  let key = kv_watermark_key(keyspace_id);
  for _ in 0..KV_SAFE_POINT_CAS_RETRY {
    let txn = backend.begin(deadline).await?;
    let prev_raw = match txn.get(&key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let prev = match prev_raw {
      Some(bytes) => match decode_kv_watermark(&bytes) {
        Ok(bound) => bound,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
      None => GcBound::default(),
    };
    let (barrier_floor, _) =
      match scan_kv_barriers_in_txn(&txn, keyspace_id, now_ms, deadline).await {
        Ok(found) => found,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
    let capped_txn = barrier_floor.map_or(target.txn_safe_point, |f| target.txn_safe_point.min(f));
    let capped_gc = barrier_floor.map_or(target.gc_safe_point, |f| target.gc_safe_point.min(f));
    let next_txn = prev.txn_safe_point.max(capped_txn);
    let next_gc = prev.gc_safe_point.max(capped_gc.min(next_txn));
    let next = GcBound {
      txn_safe_point: next_txn,
      gc_safe_point: next_gc,
    };
    if next == prev {
      let _ = txn.rollback().await;
      return Ok(next);
    }
    let encoded = encode_kv_pair(next.txn_safe_point, next.gc_safe_point);
    match commit_ddl_txn_mutations(
      backend,
      txn,
      vec![CatalogMutation::put(&key, &encoded)],
      budget,
    )
    .await
    {
      Ok(_) => return Ok(next),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => continue,
      Err(err) => return Err(err),
    }
  }
  kv_load_watermark(backend, keyspace_id, budget).await
}

/// Caller-held `SYS_GC_LEASE` identity stamped on GC requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcLeaseStamp {
  /// Keyspace identifier protected by `SYS_GC_LEASE`.
  pub keyspace_id: u32,
  /// Owner nonce of the holding node.
  pub owner_id: [u8; 16],
  /// Fencing epoch stored on `SYS_GC_LEASE`.
  pub lease_epoch: u64,
}

/// Safe-point pair gating logical task retirement for one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcBound {
  /// Oldest timestamp still protected for transaction reads.
  pub txn_safe_point: u64,
  /// Oldest timestamp eligible for physical range deletion.
  pub gc_safe_point: u64,
}

impl GcBound {
  /// Extracts the safe-point pair from a CDC keyspace safe-point state.
  pub fn from_safe_point(safe_point: &GcSafePoint) -> Result<Self> {
    Ok(Self {
      txn_safe_point: hlc_to_tso_u64(safe_point.txn_safe_point())?,
      gc_safe_point: hlc_to_tso_u64(safe_point.gc_safe_point())?,
    })
  }

  /// Lower bound across `txn_safe_point` and `gc_safe_point`.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.txn_safe_point < self.gc_safe_point {
      self.txn_safe_point
    } else {
      self.gc_safe_point
    }
  }

  /// Whether a finalised task dropped at `drop_ts` can be safely deleted.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    let bound = self.min();
    bound != 0 && drop_ts != 0 && drop_ts <= bound
  }
}

/// Control-plane coordinator tracking keyspace safe points and CDC barriers.
pub trait SafePointPlane {
  /// Current transaction and GC safe points of `keyspace_id`.
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound>;

  /// Advances `txn_safe_point` of `keyspace_id` toward `target`, clamped by active barriers.
  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64>;

  /// Advances `gc_safe_point` of `keyspace_id` toward `target`, clamped by `txn_safe_point`.
  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64>;

  /// Installs or renews one GC barrier on `keyspace_id`.
  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64>;

  /// Deletes one GC barrier from `keyspace_id`.
  fn delete_barrier(&self, keyspace_id: u32, barrier_id: &str, now: Instant)
  -> Result<Option<u64>>;
}

/// Multi-keyspace safe-point plane combining local barrier caching with durable
/// KV persistence inside `SYS_GC_LEASE` and optional core snapshot synchronization.
#[derive(Debug, Default)]
pub struct SafePointSet {
  map: RefCell<HashMap<u32, GcSafePoint>>,
  hook: Option<(usize, SafePointFloorHook)>,
}

impl SafePointSet {
  /// Creates an empty in-memory safe-point registry (for isolated tests).
  pub fn new() -> Self {
    Self::default()
  }

  /// Creates a safe-point registry wired to report active barrier floor changes to a host hook.
  pub fn with_floor_hook(engine_key: usize, hook: SafePointFloorHook) -> Self {
    Self {
      map: RefCell::new(HashMap::new()),
      hook: Some((engine_key, hook)),
    }
  }

  /// Registers `keyspace_id` with a fresh [`GcSafePoint`] if not present.
  pub fn register(&self, keyspace_id: u32) {
    self
      .map
      .borrow_mut()
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
  }

  /// Inserts or replaces the safe-point state of `safe_point.keyspace_id()`.
  pub fn insert(&self, safe_point: GcSafePoint) {
    self
      .map
      .borrow_mut()
      .insert(safe_point.keyspace_id(), safe_point);
    self.notify_global_floor(Instant::now());
  }

  /// Returns a snapshot clone of `keyspace_id`'s safe-point state, if any.
  pub fn get(&self, keyspace_id: u32) -> Option<GcSafePoint> {
    self.map.borrow().get(&keyspace_id).cloned()
  }

  /// Prunes expired local barriers across all registered keyspaces and updates the host hook.
  pub fn sync_expired(&self, now: Instant) {
    self.notify_global_floor(now);
  }

  fn notify_global_floor(&self, now: Instant) {
    let Some((ctx, hook)) = self.hook else {
      return;
    };
    let mut map = self.map.borrow_mut();
    let mut floor: Option<u64> = None;
    for sp in map.values_mut() {
      if let Some(hlc) = sp.barrier_floor(now)
        && let Ok(ts) = hlc_to_tso_u64(hlc)
        && ts != 0
      {
        floor = Some(floor.map_or(ts, |cur| cur.min(ts)));
      }
    }
    drop(map);
    hook(ctx, floor);
  }

  /// Persists or renews a keyspace-namespaced GC barrier in `SYS_GC_LEASE` and updates local state.
  pub async fn set_kv_barrier<B: KvStore>(
    &self,
    backend: &B,
    (keyspace_id, barrier_id): (u32, &str),
    barrier_ts: u64,
    ttl_s: i64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    if ttl_s <= 0 {
      return Err(anydb_cdc::Error::InvalidSafePointTtl.into());
    }
    if barrier_ts == 0 {
      return Err(anydb_cdc::Error::ZeroSafePoint.into());
    }
    SafePointRegistration::validate_service_id(keyspace_id, barrier_id)?;
    let ttl_u64 = u64::try_from(ttl_s).map_err(|_| anydb_cdc::Error::InvalidSafePointTtl)?;
    let ttl_ms = ttl_u64.saturating_mul(1_000);
    let local_floor = self
      .map
      .borrow()
      .get(&keyspace_id)
      .and_then(|sp| hlc_to_tso_u64(sp.txn_safe_point()).ok())
      .unwrap_or_default();
    if barrier_ts < local_floor {
      return Err(
        anydb_cdc::Error::SafePointBehindFloor {
          requested: barrier_ts,
          floor: local_floor,
        }
        .into(),
      );
    }

    let deadline = budget.effective_deadline_checked()?;
    let key = kv_barrier_key(keyspace_id, barrier_id);
    let wm_key = kv_watermark_key(keyspace_id);
    for attempt in 0..KV_SAFE_POINT_CAS_RETRY {
      let txn = backend.begin(deadline).await?;
      let now_ts = match hlc_to_tso_u64(txn.start_ts()) {
        Ok(ts) => ts,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let wm_raw = match txn.get(&wm_key, deadline).await {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let durable_floor = match wm_raw {
        Some(bytes) => match decode_kv_watermark(&bytes) {
          Ok(bound) => bound.txn_safe_point,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        },
        None => 0,
      };
      if barrier_ts < durable_floor {
        let _ = txn.rollback().await;
        return Err(
          anydb_cdc::Error::SafePointBehindFloor {
            requested: barrier_ts,
            floor: durable_floor,
          }
          .into(),
        );
      }
      let expire_ts_ms = tso_physical_ms(now_ts).saturating_add(ttl_ms);
      let val = encode_kv_pair(barrier_ts, expire_ts_ms);
      match commit_ddl_txn_mutations(backend, txn, vec![CatalogMutation::put(&key, &val)], budget)
        .await
      {
        Ok(_) => {
          let installed =
            self.set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, Instant::now())?;
          return Ok(installed);
        }
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt + 1 < KV_SAFE_POINT_CAS_RETRY => {
          continue;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Kv(anydb_spi_kv::KvErr::Conflict))
  }

  /// Removes a durable GC barrier from `SYS_GC_LEASE` and returns the remaining live barrier floor.
  pub async fn delete_kv_barrier<B: KvStore>(
    &self,
    backend: &B,
    keyspace_id: u32,
    barrier_id: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    SafePointRegistration::validate_service_id(keyspace_id, barrier_id)?;
    let key = kv_barrier_key(keyspace_id, barrier_id);
    for attempt in 0..KV_SAFE_POINT_CAS_RETRY {
      match commit_ddl_mutations(backend, vec![CatalogMutation::delete(&key)], budget).await {
        Ok(_) => break,
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt + 1 < KV_SAFE_POINT_CAS_RETRY => {
          continue;
        }
        Err(err) => return Err(err),
      }
    }
    let local_floor = self.delete_barrier(keyspace_id, barrier_id, Instant::now())?;
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let now_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let (kv_floor, _) =
      match scan_kv_barriers_in_txn(&txn, keyspace_id, tso_physical_ms(now_ts), deadline).await {
        Ok(found) => {
          let _ = txn.rollback().await;
          found
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
    Ok(match (kv_floor, local_floor) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    })
  }

  /// Loads the durable `(txn_safe_point, gc_safe_point)` watermark merged with local state.
  pub async fn kv_gc_bound<B: KvStore>(
    &self,
    backend: &B,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<GcBound> {
    let kv = kv_load_watermark(backend, keyspace_id, budget).await?;
    let local = self.gc_bound(keyspace_id)?;
    Ok(GcBound {
      txn_safe_point: kv.txn_safe_point.max(local.txn_safe_point),
      gc_safe_point: kv.gc_safe_point.max(local.gc_safe_point),
    })
  }
}

impl SafePointPlane for SafePointSet {
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound> {
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    GcBound::from_safe_point(sp)
  }

  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.advance_txn_safe_point(tso_to_hlc_u64(target), now)
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.advance_gc_safe_point(tso_to_hlc_u64(target), now)
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.set_barrier(barrier_id, tso_to_hlc_u64(barrier_ts), ttl_s, now)?
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.delete_barrier(barrier_id, now)?
        .map(hlc_to_tso_u64)
        .transpose()?
    };
    self.notify_global_floor(now);
    Ok(next)
  }
}

impl GcQueue {
  /// Verifies that `stamp` is the live `SYS_GC_LEASE` of `keyspace_id` on
  /// `backend` before any safe point or range is mutated.
  pub(super) async fn verify_stamp<B: KvStore>(
    backend: &B,
    keyspace_id: u32,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if stamp.keyspace_id != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    if stamp.lease_epoch == 0 {
      return Err(Error::LeaseLost);
    }
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let now_ts = hlc_to_tso_u64(txn.start_ts())?;
    let now_ms = tso_physical_ms(now_ts);
    let lease_key = gc_lease_key(stamp.keyspace_id);
    let raw = match txn.get(&lease_key, deadline).await {
      Ok(val) => {
        let _ = txn.rollback().await;
        val
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let Some(bytes) = raw else {
      return Err(Error::LeaseLost);
    };
    let lease = GcLease::decode(&bytes)?;
    if !lease.is_live(now_ms)
      || lease.lease_epoch != stamp.lease_epoch
      || lease.owner_id.get() != stamp.owner_id
    {
      return Err(Error::LeaseLost);
    }
    Ok(())
  }
}
