//! Authoritative KV-backed safe-point barrier and watermark persistence (`SYS_GC_LEASE`).

use core::str::from_utf8;
use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, hlc_to_tso_u64, tso_physical_ms};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, SYS_GC_LEASE, is_cas_conflict, table_prefix_with,
};
use anydb_cdc::SafePointRegistration;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use ordkey::next_key;

use super::{GC_TASK_PAGE, GcBound, SafePointPlane, SafePointSet, gc_prefix_upper};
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

pub(super) async fn scan_kv_barriers_in_txn<T: KvTxn>(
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

/// Persists or renews a keyspace-namespaced GC barrier directly in KV (`SYS_GC_LEASE`),
/// returning `(installed_ts, durable_watermark)`.
pub async fn kv_set_barrier<B: KvStore>(
  backend: &B,
  (keyspace_id, barrier_id): (u32, &str),
  barrier_ts: u64,
  ttl_s: i64,
  budget: TimeoutBudget,
) -> Result<(u64, GcBound)> {
  if ttl_s <= 0 {
    return Err(anydb_cdc::Error::InvalidSafePointTtl.into());
  }
  if barrier_ts == 0 {
    return Err(anydb_cdc::Error::ZeroSafePoint.into());
  }
  SafePointRegistration::validate_service_id(keyspace_id, barrier_id)?;
  let ttl_u64 = u64::try_from(ttl_s).map_err(|_| anydb_cdc::Error::InvalidSafePointTtl)?;
  let ttl_ms = ttl_u64.saturating_mul(1_000);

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
    let durable_bound = match wm_raw {
      Some(bytes) => match decode_kv_watermark(&bytes) {
        Ok(bound) => bound,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
      None => GcBound::default(),
    };
    if barrier_ts < durable_bound.txn_safe_point {
      let _ = txn.rollback().await;
      return Err(
        anydb_cdc::Error::SafePointBehindFloor {
          requested: barrier_ts,
          floor: durable_bound.txn_safe_point,
        }
        .into(),
      );
    }
    let expire_ts_ms = tso_physical_ms(now_ts).saturating_add(ttl_ms);
    let val = encode_kv_pair(barrier_ts, expire_ts_ms);
    match commit_ddl_txn_mutations(backend, txn, vec![CatalogMutation::put(&key, &val)], budget)
      .await
    {
      Ok(_) => return Ok((barrier_ts, durable_bound)),
      Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt + 1 < KV_SAFE_POINT_CAS_RETRY => {
        continue;
      }
      Err(err) => return Err(err),
    }
  }
  Err(Error::Kv(anydb_spi_kv::KvErr::Conflict))
}

/// Removes a durable GC barrier from KV (`SYS_GC_LEASE`) and returns the remaining live KV floor.
pub async fn kv_delete_barrier<B: KvStore>(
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
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let now_ts = match hlc_to_tso_u64(txn.start_ts()) {
    Ok(ts) => ts,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
  };
  match scan_kv_barriers_in_txn(&txn, keyspace_id, tso_physical_ms(now_ts), deadline).await {
    Ok((kv_floor, _)) => {
      let _ = txn.rollback().await;
      Ok(kv_floor)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

/// Loads the persisted `(txn_safe_point, gc_safe_point)` watermark directly from KV.
pub async fn kv_gc_bound<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  budget: TimeoutBudget,
) -> Result<GcBound> {
  kv_load_watermark(backend, keyspace_id, budget).await
}

/// Single authoritative KV-backed safe-point coordinator pairing a storage backend
/// with an optional local floor-hook cache (`SafePointSet`).
#[derive(Clone)]
pub struct KvSafePointPlane<B: KvStore> {
  backend: B,
  cache: Rc<SafePointSet>,
}

impl<B: KvStore> KvSafePointPlane<B> {
  /// Creates a KV-authoritative safe-point plane with a fresh local cache.
  #[must_use]
  pub fn new(backend: B) -> Self {
    Self {
      backend,
      cache: Rc::new(SafePointSet::new()),
    }
  }

  /// Wraps an existing floor-hook cache alongside the authoritative KV backend.
  #[must_use]
  pub fn with_cache(backend: B, cache: Rc<SafePointSet>) -> Self {
    Self { backend, cache }
  }

  /// Backing storage backend holding durable `SYS_GC_LEASE` barriers and watermarks.
  #[inline]
  #[must_use]
  pub const fn backend(&self) -> &B {
    &self.backend
  }

  /// Local floor-hook cache synchronized from KV reads and barrier mutations.
  #[inline]
  #[must_use]
  pub const fn cache(&self) -> &Rc<SafePointSet> {
    &self.cache
  }

  /// Persists or renews one GC barrier in KV and updates the local floor-hook cache.
  pub async fn set_kv_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    self
      .cache
      .set_kv_barrier(
        &self.backend,
        (keyspace_id, barrier_id),
        barrier_ts,
        ttl_s,
        budget,
      )
      .await
  }

  /// Removes one GC barrier from KV and returns the merged remaining floor.
  pub async fn delete_kv_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    self
      .cache
      .delete_kv_barrier(&self.backend, keyspace_id, barrier_id, budget)
      .await
  }

  /// Loads the persisted KV watermark merged with and synchronized into the local cache.
  pub async fn kv_gc_bound(&self, keyspace_id: u32, budget: TimeoutBudget) -> Result<GcBound> {
    self
      .cache
      .kv_gc_bound(&self.backend, keyspace_id, budget)
      .await
  }
}

impl<B: KvStore> SafePointPlane for KvSafePointPlane<B> {
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound> {
    self.cache.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    self.cache.advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    self.cache.advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64> {
    self
      .cache
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    self.cache.delete_barrier(keyspace_id, barrier_id, now)
  }
}
