//! Authoritative KV-backed safe-point barrier and watermark persistence (`SYS_GC_LEASE`).

use core::{future::Future, result::Result as CoreResult, str::from_utf8};

use anydb_base::{TimeoutBudget, hlc_to_tso_u64, tso_physical_ms};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, SYS_GC_LEASE, is_cas_conflict, table_prefix_with,
};
use anydb_cdc::SafePointRegistration;
use anydb_spi_kv::{
  KeyRange, KeyVersion, KvErr, KvPair, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  scan_gc_lease_floor,
};
use anydb_spi_type::DeadlineMs;
use ordkey::next_key;

use super::{GC_TASK_PAGE, GcBound, gc_prefix_upper};
use crate::error::{Error, Result, commit_ddl_txn_mutations};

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

pub(super) trait PageScan {
  fn scan_page(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = CoreResult<Vec<KvPair>, KvErr>>;
}

pub(super) struct TxnPageScan<'a, T>(pub(super) &'a T);

impl<T: KvTxn> PageScan for TxnPageScan<'_, T> {
  #[inline]
  fn scan_page(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = CoreResult<Vec<KvPair>, KvErr>> {
    self.0.scan(range, deadline)
  }
}

pub(super) struct LatestPageScan<'a, B>(pub(super) &'a B);

impl<B: KvStore> PageScan for LatestPageScan<'_, B> {
  #[inline]
  fn scan_page(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = CoreResult<Vec<KvPair>, KvErr>> {
    self.0.scan(range, None, deadline)
  }
}

/// Scans `[begin, gc_prefix_upper(&begin))` in fixed-size pages and folds each page.
pub(super) async fn scan_prefix_pages<S: PageScan>(
  scanner: S,
  begin: Vec<u8>,
  deadline: Option<DeadlineMs>,
  mut fold: impl FnMut(Vec<KvPair>) -> Result<()>,
) -> Result<()> {
  let end = gc_prefix_upper(&begin);
  let mut range = KeyRange::forward(begin, end, GC_TASK_PAGE as usize);
  loop {
    let pair_li = scanner.scan_page(&range, deadline).await?;
    let next = (pair_li.len() == GC_TASK_PAGE as usize)
      .then(|| pair_li.last().map(|pair| next_key(&pair.key)))
      .flatten();
    fold(pair_li)?;
    let Some(next) = next else {
      break;
    };
    if next <= range.start || next >= range.end {
      break;
    }
    range.start = next;
  }
  Ok(())
}

async fn scan_kv_barriers_with<S: PageScan>(
  scanner: S,
  keyspace_id: u32,
  now_ms: u64,
  deadline: Option<DeadlineMs>,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  let mut floor: Option<u64> = None;
  let mut expired = Vec::new();
  scan_prefix_pages(
    scanner,
    kv_barrier_prefix(keyspace_id),
    deadline,
    |pair_li| {
      for pair in pair_li {
        let (safe_point, expire_ts_ms) = decode_kv_pair(&pair.val)?;
        if expire_ts_ms > now_ms {
          floor = min_non_zero_floor(floor, safe_point);
        } else if expired.len() < GC_TASK_PAGE as usize {
          expired.push(pair.key);
        }
      }
      Ok(())
    },
  )
  .await?;
  Ok((floor, expired))
}

pub(super) async fn scan_kv_barriers_in_txn<T: KvTxn>(
  txn: &T,
  keyspace_id: u32,
  now_ms: u64,
  deadline: Option<DeadlineMs>,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  scan_kv_barriers_with(TxnPageScan(txn), keyspace_id, now_ms, deadline).await
}

/// Scans durable GC barriers for `keyspace_id` at `LATEST` without registering a reader lease.
pub(super) async fn scan_kv_barriers_latest<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  now_ms: u64,
  deadline: Option<DeadlineMs>,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  scan_kv_barriers_with(LatestPageScan(backend), keyspace_id, now_ms, deadline).await
}

/// Loads the minimum live durable GC barrier timestamp and expired barrier keys for `keyspace_id`.
///
/// Scans at `LATEST` without registering a reader lease; callers pass the resulting floor into
/// drain to avoid rescanning per tick.
pub(super) async fn kv_barrier_floor_and_expired<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<(Option<u64>, Vec<Vec<u8>>)> {
  let deadline = budget.effective_deadline_checked()?;
  scan_kv_barriers_latest(backend, keyspace_id, now_ms, deadline).await
}

/// Loads the minimum live durable GC barrier timestamp for `keyspace_id` at `now_ms`.
pub(super) async fn kv_barrier_floor<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let deadline = budget.effective_deadline_checked()?;
  let (floor, _) = scan_kv_barriers_latest(backend, keyspace_id, now_ms, deadline).await?;
  Ok(floor)
}

/// Outcome of verifying and pruning expired durable GC barrier rows in KV.
pub(super) struct PruneBarriersResult {
  /// Expired barrier keys confirmed deleted or absent in KV, safe to evict from local cache.
  pub deleted_keys: Vec<Vec<u8>>,
  /// Minimum live `safe_point` among keys discovered concurrently renewed during prune checks.
  pub renewed_floor: Option<u64>,
}

enum PruneKeyCheck {
  Absent,
  Renewed(u64),
  Expired(KeyVersion),
}

#[inline]
const fn is_retryable_conflict(err: &KvErr) -> bool {
  is_cas_conflict(err) || matches!(err, KvErr::VersionMismatch)
}

#[inline]
fn watermark_version_cond(version: Option<KeyVersion>) -> WriteCond {
  match version {
    Some(version) => WriteCond::IfVersion(version),
    None => WriteCond::IfAbsent,
  }
}

/// Acquires the per-keyspace watermark arbitration lock before reading state.
async fn lock_watermark_arbiter<T: KvTxn>(
  txn: &mut T,
  wm_key: &[u8],
  deadline: Option<DeadlineMs>,
) -> CoreResult<(), KvErr> {
  txn
    .lock_keys(
      &[wm_key],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      deadline,
    )
    .await
}

/// Reads the latest committed watermark and its version under the arbitration lock.
async fn read_latest_watermark<B: KvStore>(
  backend: &B,
  wm_key: &[u8],
  deadline: Option<DeadlineMs>,
) -> Result<(GcBound, Option<KeyVersion>)> {
  match backend.get_versioned(wm_key, None, deadline).await? {
    Some(ver) => Ok((decode_kv_watermark(&ver.val)?, Some(ver.version))),
    None => Ok((GcBound::default(), None)),
  }
}

/// Acquires the per-keyspace watermark arbitration lock and reads the latest watermark state.
///
/// Returns `Ok(None)` when a retryable lock/CAS conflict occurs before the last attempt.
async fn begin_watermark_arbiter<B: KvStore>(
  backend: &B,
  wm_key: &[u8],
  deadline: Option<DeadlineMs>,
  last_attempt: bool,
) -> Result<Option<(B::Txn, GcBound, Option<KeyVersion>)>> {
  let mut txn = backend.begin(deadline).await?;
  if let Err(err) = lock_watermark_arbiter(&mut txn, wm_key, deadline).await {
    let _ = txn.rollback().await;
    if is_retryable_conflict(&err) && !last_attempt {
      return Ok(None);
    }
    return Err(err.into());
  }
  let (bound, version) = match read_latest_watermark(backend, wm_key, deadline).await {
    Ok(found) => found,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };
  Ok(Some((txn, bound, version)))
}

#[inline]
pub(super) fn min_non_zero_floor(cur: Option<u64>, next: u64) -> Option<u64> {
  if next == 0 {
    return cur;
  }
  Some(cur.map_or(next, |prev| prev.min(next)))
}

async fn check_expired_barrier_key<B: KvStore>(
  backend: &B,
  txn: &B::Txn,
  key: &[u8],
  check_ms: u64,
  deadline: Option<DeadlineMs>,
) -> Result<PruneKeyCheck> {
  if let Some(snap_raw) = txn.get(key, deadline).await? {
    let (snap_sp, snap_expire) = decode_kv_pair(&snap_raw)?;
    if snap_expire > check_ms {
      return Ok(PruneKeyCheck::Renewed(snap_sp));
    }
  }
  let Some(ver) = backend.get_versioned(key, None, deadline).await? else {
    return Ok(PruneKeyCheck::Absent);
  };
  let (live_sp, live_expire) = decode_kv_pair(&ver.val)?;
  if live_expire > check_ms {
    return Ok(PruneKeyCheck::Renewed(live_sp));
  }
  Ok(PruneKeyCheck::Expired(ver.version))
}

async fn prune_expired_barriers_once<B: KvStore>(
  backend: &B,
  expired_keys: &[Vec<u8>],
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<PruneBarriersResult> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend.begin(deadline).await?;
  let txn_ms = match hlc_to_tso_u64(txn.start_ts()) {
    Ok(ts) => tso_physical_ms(ts),
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
  };
  let check_ms = now_ms.max(txn_ms);
  let mut deleted_keys = Vec::new();
  let mut pending_keys = Vec::new();
  let mut mutation_li = Vec::new();
  let mut renewed_floor = None;

  for key in expired_keys {
    let check = match check_expired_barrier_key(backend, &txn, key, check_ms, deadline).await {
      Ok(check) => check,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    match check {
      PruneKeyCheck::Absent => deleted_keys.push(key.clone()),
      PruneKeyCheck::Renewed(sp) => {
        renewed_floor = min_non_zero_floor(renewed_floor, sp);
      }
      PruneKeyCheck::Expired(version) => {
        pending_keys.push(key.clone());
        mutation_li.push(CatalogMutation::delete(key).with_cond(WriteCond::IfVersion(version)));
      }
    }
  }

  if mutation_li.is_empty() {
    let _ = txn.rollback().await;
    return Ok(PruneBarriersResult {
      deleted_keys,
      renewed_floor,
    });
  }

  commit_ddl_txn_mutations(backend, txn, mutation_li, budget).await?;
  deleted_keys.extend(pending_keys);
  Ok(PruneBarriersResult {
    deleted_keys,
    renewed_floor,
  })
}

/// Re-verifies expired GC barrier rows and deletes only rows still expired under
/// version CAS, returning evicted keys and any renewed live floor.
pub(super) async fn kv_prune_expired_barriers<B: KvStore>(
  backend: &B,
  expired_keys: Vec<Vec<u8>>,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<PruneBarriersResult> {
  if expired_keys.is_empty() {
    return Ok(PruneBarriersResult {
      deleted_keys: Vec::new(),
      renewed_floor: None,
    });
  }
  match prune_expired_barriers_once(backend, &expired_keys, now_ms, budget).await {
    Ok(res) => return Ok(res),
    Err(Error::Kv(err)) if is_retryable_conflict(&err) => {}
    Err(err) => return Err(err),
  }

  let mut deleted_keys = Vec::new();
  let mut renewed_floor = None;
  for key in expired_keys {
    let single = [key];
    let mut settled = false;
    for _ in 0..KV_SAFE_POINT_CAS_RETRY {
      match prune_expired_barriers_once(backend, &single, now_ms, budget).await {
        Ok(res) => {
          deleted_keys.extend(res.deleted_keys);
          if let Some(sp) = res.renewed_floor {
            renewed_floor = min_non_zero_floor(renewed_floor, sp);
          }
          settled = true;
          break;
        }
        Err(Error::Kv(err)) if is_retryable_conflict(&err) => continue,
        Err(err) => return Err(err),
      }
    }
    if !settled {
      let deadline = budget.effective_deadline_checked()?;
      if let Some(ver) = backend.get_versioned(&single[0], None, deadline).await? {
        let (live_sp, live_expire) = decode_kv_pair(&ver.val)?;
        if live_expire > now_ms {
          renewed_floor = min_non_zero_floor(renewed_floor, live_sp);
        }
      }
    }
  }
  Ok(PruneBarriersResult {
    deleted_keys,
    renewed_floor,
  })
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

/// Loads the minimum live GC safe-point bound across every keyspace persisted in `SYS_GC_LEASE`.
///
/// The underlying single-snapshot scan folds each keyspace's durable `gc_safe_point`
/// with its unexpired barrier floor. Any missing watermark, corrupt row, or zero bound
/// fails closed so a read floor never advances past protected history.
pub async fn kv_gc_lease_floor<B: KvStore>(
  backend: &B,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let deadline = budget
    .effective_deadline_checked()?
    .unwrap_or(DeadlineMs(u64::MAX));
  Ok(scan_gc_lease_floor(backend, now_ms, deadline).await?)
}

/// Advances and persists `(txn_safe_point, gc_safe_point)` in KV while holding the
/// per-keyspace watermark arbitration lock across the barrier scan and the write.
///
/// Returns `(watermark, barrier_floor)` where `barrier_floor` is the live barrier floor
/// observed under the lock.
pub(super) async fn kv_advance_watermark<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  target: GcBound,
  now_ms: u64,
  budget: TimeoutBudget,
) -> Result<(GcBound, Option<u64>)> {
  let deadline = budget.effective_deadline_checked()?;
  let key = kv_watermark_key(keyspace_id);
  for _ in 0..KV_SAFE_POINT_CAS_RETRY {
    // Hold the exclusive arbitration lock across the barrier scan and write.
    let Some((txn, prev, prev_version)) =
      begin_watermark_arbiter(backend, &key, deadline, false).await?
    else {
      continue;
    };
    // Scan at `LATEST` under the exclusive lock: every `kv_set_barrier` committed
    // before the lock grant is visible and no concurrent `kv_set_barrier` can write
    // until this transaction ends, avoiding an extra reader-lease snapshot scan.
    let barrier_floor = match scan_kv_barriers_latest(backend, keyspace_id, now_ms, deadline).await
    {
      Ok((found, _)) => found,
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
      return Ok((next, barrier_floor));
    }
    let encoded = encode_kv_pair(next.txn_safe_point, next.gc_safe_point);
    let cond = watermark_version_cond(prev_version);
    match commit_ddl_txn_mutations(
      backend,
      txn,
      vec![
        CatalogMutation::lock(&key).with_cond(cond),
        CatalogMutation::put(&key, &encoded).with_cond(cond),
      ],
      budget,
    )
    .await
    {
      Ok(_) => return Ok((next, barrier_floor)),
      Err(Error::Kv(err)) if is_retryable_conflict(&err) => continue,
      Err(err) => return Err(err),
    }
  }
  Err(Error::Kv(KvErr::Conflict))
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
    let last_attempt = attempt + 1 >= KV_SAFE_POINT_CAS_RETRY;
    // The watermark lock serializes this barrier check and write against a
    // concurrent watermark advance or barrier delete.
    let Some((txn, durable_bound, wm_version)) =
      begin_watermark_arbiter(backend, &wm_key, deadline, last_attempt).await?
    else {
      continue;
    };
    let now_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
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
    let cond = watermark_version_cond(wm_version);
    match commit_ddl_txn_mutations(
      backend,
      txn,
      vec![
        CatalogMutation::lock(&wm_key).with_cond(cond),
        CatalogMutation::put(&key, &val),
      ],
      budget,
    )
    .await
    {
      Ok(_) => return Ok((barrier_ts, durable_bound)),
      Err(Error::Kv(err)) if is_retryable_conflict(&err) && !last_attempt => continue,
      Err(err) => return Err(err),
    }
  }
  Err(Error::Kv(KvErr::Conflict))
}

/// Removes a durable GC barrier from KV (`SYS_GC_LEASE`) under the per-keyspace
/// watermark arbitration lock and `WriteCond::IfVersion`, returning the remaining
/// live KV floor.
pub async fn kv_delete_barrier<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  barrier_id: &str,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  SafePointRegistration::validate_service_id(keyspace_id, barrier_id)?;
  let deadline = budget.effective_deadline_checked()?;
  let key = kv_barrier_key(keyspace_id, barrier_id);
  let wm_key = kv_watermark_key(keyspace_id);

  // Capture the observed barrier version before acquiring the arbitration lock so
  // a concurrent renewal between entry and lock grant cannot be deleted.
  if let Some(expected_ver) = backend.get_versioned(&key, None, deadline).await? {
    let expected_version = expected_ver.version;
    for attempt in 0..KV_SAFE_POINT_CAS_RETRY {
      let last_attempt = attempt + 1 >= KV_SAFE_POINT_CAS_RETRY;
      let Some((txn, _, wm_version)) =
        begin_watermark_arbiter(backend, &wm_key, deadline, last_attempt).await?
      else {
        continue;
      };
      match backend.get_versioned(&key, None, deadline).await {
        Ok(Some(cur)) if cur.version == expected_version => {}
        Ok(Some(_)) => {
          let _ = txn.rollback().await;
          return Err(Error::Kv(KvErr::VersionMismatch));
        }
        Ok(None) => {
          let _ = txn.rollback().await;
          break;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      }
      let cond = watermark_version_cond(wm_version);
      match commit_ddl_txn_mutations(
        backend,
        txn,
        vec![
          CatalogMutation::lock(&wm_key).with_cond(cond),
          CatalogMutation::delete(&key).with_cond(WriteCond::IfVersion(expected_version)),
        ],
        budget,
      )
      .await
      {
        Ok(_) => break,
        Err(Error::Kv(KvErr::VersionMismatch)) => {
          match backend.get_versioned(&key, None, deadline).await? {
            None => break,
            Some(cur) if cur.version == expected_version && !last_attempt => continue,
            Some(_) => return Err(Error::Kv(KvErr::VersionMismatch)),
          }
        }
        Err(Error::Kv(err)) if is_retryable_conflict(&err) && !last_attempt => continue,
        Err(err) => return Err(err),
      }
    }
  }
  scan_remaining_barriers(backend, keyspace_id, budget).await
}

async fn scan_remaining_barriers<B: KvStore>(
  backend: &B,
  keyspace_id: u32,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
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
