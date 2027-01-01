//! Active colocated shard discovery and due/lease index probes for `KvCronStore`.

use anydb_spi_cron::{CronErr, CronJobMeta, CronResult};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  IndexRange, RelErr, RelKey, ShardKey, index_range_bounds, non_unique_index_key, row_to_job,
  try_encode_spi_key_col,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Datum, JobId, TenantId};
use wsieve::DueHintCache;

use crate::{
  codec::{check_job_contract, is_lease_conflict, map_rel_err},
  kv_rel::{
    CronKvTxn, IDX_RUN_STATE_LEASE, JobRowKey, RUN_STATE_ORPHANED, RUN_STATE_RUNNING, RunRowKey,
    get_job_latest, get_run_latest, has_any_job_latest, range_job_due_latest,
    range_run_state_lease_latest,
  },
  kv_store::KvCronStore,
};

const ORPHAN_SCAN_PAGE: usize = 256;

fn earlier<T: Ord>(cur: Option<T>, next: Option<T>) -> Option<T> {
  match (cur, next) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (a, b) => a.or(b),
  }
}

fn due_sec_ms(due_sec: Option<i64>) -> Option<u64> {
  due_sec.map(|sec| (sec.max(0) as u64).saturating_mul(1000))
}

// Splits `tenant_li` into the earliest cached due millisecond and the tenants whose hint needs
// a fresh probe. The cached minimum is returned up front so hint eviction during the round can
// never drop a deadline that decides the wakeup.
fn due_round_split(
  due_hints: &DueHintCache<TenantId>,
  tenant_li: &[TenantId],
) -> (Option<u64>, Vec<TenantId>) {
  let mut earliest: Option<u64> = None;
  let mut pending_li = Vec::new();
  for &tenant_id in tenant_li {
    match due_hints.get(&tenant_id) {
      Some(due_ms) => earliest = earlier(earliest, due_ms),
      None => pending_li.push(tenant_id),
    }
  }
  (earliest, pending_li)
}

fn lease_round_split(
  lease_hints: &DueHintCache<TenantId>,
  tenant_li: &[TenantId],
) -> (Option<u64>, Vec<TenantId>) {
  let mut earliest: Option<u64> = None;
  let mut pending_li = Vec::new();
  for &tenant_id in tenant_li {
    match lease_hints.get(&tenant_id) {
      Some(lease_ms) => earliest = earlier(earliest, lease_ms),
      None => pending_li.push(tenant_id),
    }
  }
  (earliest, pending_li)
}

// A deadline that already elapsed may have been claimed or completed by a tick that only
// mutates rows for other tenants, so refresh both hints on the next probe.
fn mark_reached<S: KvStore + Clone>(store: &KvCronStore<S>, tenant_id: TenantId, now_ms: u64) {
  if matches!(
    store.due_hints().get(&tenant_id),
    Some(Some(due_ms)) if due_ms <= now_ms
  ) {
    store.due_hints().invalidate(&tenant_id);
    store.lease_hints().invalidate(&tenant_id);
  } else if matches!(
    store.lease_hints().get(&tenant_id),
    Some(Some(lease_ms)) if lease_ms <= now_ms
  ) {
    store.lease_hints().invalidate(&tenant_id);
  }
}

pub(crate) async fn tenant_has_cron_state<S: KvStore + Clone>(
  store: &KvCronStore<S>,
  tenant_id: TenantId,
) -> CronResult<bool> {
  if earliest_due_ms_for(store, &[tenant_id]).await?.is_some() {
    return Ok(true);
  }
  if earliest_lease_ms_for(store, &[tenant_id]).await?.is_some() {
    return Ok(true);
  }
  let shard = ShardKey::from_u64(tenant_id.get());
  has_any_job_latest(store.raw_kv(), &shard)
    .await
    .map_err(map_rel_err)
}

pub(crate) async fn earliest_due_ms_for<S: KvStore + Clone>(
  store: &KvCronStore<S>,
  tenant_li: &[TenantId],
) -> CronResult<Option<u64>> {
  let (mut earliest, pending_li) = due_round_split(store.due_hints(), tenant_li);
  for tenant_id in pending_li {
    let due_ms = due_sec_ms(probe_due_sec_for(store.raw_kv(), tenant_id).await?);
    earliest = earlier(earliest, due_ms);
    store.due_hints().put(tenant_id, due_ms);
  }
  Ok(earliest)
}

async fn probe_due_sec_for<S: KvStore>(kv: &S, tenant_id: TenantId) -> CronResult<Option<i64>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Uint8(tenant_id.get()), Datum::Bool(true)],
    &mut start,
  )
  .map_err(map_rel_err)?;
  let end = ordkey::prefix_end(&start)
    .ok_or_else(|| CronErr::Store(Box::from("invalid due peek upper bound")))?;
  let hit_li = range_job_due_latest(
    kv,
    &IndexRange {
      shard,
      start,
      end,
      reverse: false,
      limit: 1,
    },
  )
  .await
  .map_err(map_rel_err)?;
  let Some((_, handle)) = hit_li.into_iter().next() else {
    return Ok(None);
  };
  let mut pk = JobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
  pk.tenant_id = tenant_id.get();
  let Some(row) = get_job_latest(kv, &pk).await.map_err(map_rel_err)? else {
    return Ok(None);
  };
  Ok(row.enabled.then_some(row.next_fire_sec))
}

pub(crate) async fn earliest_lease_ms_for<S: KvStore + Clone>(
  store: &KvCronStore<S>,
  tenant_li: &[TenantId],
) -> CronResult<Option<u64>> {
  let (mut earliest, pending_li) = lease_round_split(store.lease_hints(), tenant_li);
  for tenant_id in pending_li {
    let lease_ms = probe_lease_ms_for(store.raw_kv(), tenant_id).await?;
    earliest = earlier(earliest, lease_ms);
    store.lease_hints().put(tenant_id, lease_ms);
  }
  Ok(earliest)
}

async fn probe_lease_ms_for<S: KvStore>(kv: &S, tenant_id: TenantId) -> CronResult<Option<u64>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut earliest: Option<u64> = None;
  // Probe both active `Running` leases and unretired `Orphaned` leases (`lease_until_ms >= 1`)
  // so a removed job's in-flight run still drives its deadline wakeup for retirement.
  for (state, lease_floor) in [(RUN_STATE_RUNNING, None), (RUN_STATE_ORPHANED, Some(1_u64))] {
    let mut prefix = Vec::new();
    try_encode_spi_key_col(
      &[Datum::Uint8(tenant_id.get()), Datum::Uint1(state)],
      &mut prefix,
    )
    .map_err(map_rel_err)?;
    let start = match lease_floor {
      Some(floor) => {
        let mut buf = Vec::new();
        try_encode_spi_key_col(
          &[
            Datum::Uint8(tenant_id.get()),
            Datum::Uint1(state),
            Datum::Uint8(floor),
          ],
          &mut buf,
        )
        .map_err(map_rel_err)?;
        buf
      }
      None => prefix.clone(),
    };
    let end = ordkey::prefix_end(&prefix)
      .ok_or_else(|| CronErr::Store(Box::from("invalid lease peek upper bound")))?;
    let hit_li = range_run_state_lease_latest(
      kv,
      &IndexRange {
        shard: shard.clone(),
        start,
        end,
        reverse: false,
        limit: 1,
      },
    )
    .await
    .map_err(map_rel_err)?;
    let Some((_, handle)) = hit_li.into_iter().next() else {
      continue;
    };
    let mut pk = RunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
    pk.tenant_id = tenant_id.get();
    let Some(row) = get_run_latest(kv, &pk).await.map_err(map_rel_err)? else {
      continue;
    };
    let matched = if lease_floor.is_some() {
      row.state == RUN_STATE_ORPHANED && row.lease_until_ms > 0
    } else {
      row.state == RUN_STATE_RUNNING
    };
    if matched {
      let lease_ms = row.lease_until_ms;
      earliest = Some(earliest.map_or(lease_ms, |cur| cur.min(lease_ms)));
    }
  }
  Ok(earliest)
}

/// Retires all expired `RUN_STATE_ORPHANED` runs (`1 <= lease_until_ms <= now_ms`) for `tenant_id`.
pub(crate) async fn retire_expired_orphans<S: KvStore + Clone>(
  store: &KvCronStore<S>,
  tenant_id: TenantId,
  now_ms: u64,
  batch_limit: usize,
) -> CronResult<()> {
  // A tick may have claimed the job whose cached deadline already elapsed, so refresh that
  // tenant's due and lease hints on the next wake probe.
  mark_reached(store, tenant_id, now_ms);
  let kv = store.raw_kv();
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut prefix = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(RUN_STATE_ORPHANED),
    ],
    &mut prefix,
  )
  .map_err(map_rel_err)?;
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(RUN_STATE_ORPHANED),
      Datum::Uint8(1),
    ],
    &mut start,
  )
  .map_err(map_rel_err)?;
  let end = if let Some(next_ms) = now_ms.checked_add(1) {
    let mut buf = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(RUN_STATE_ORPHANED),
        Datum::Uint8(next_ms),
      ],
      &mut buf,
    )
    .map_err(map_rel_err)?;
    buf
  } else {
    ordkey::prefix_end(&prefix)
      .ok_or_else(|| CronErr::Store(Box::from("invalid orphan retire upper bound")))?
  };
  // Skip opening a write transaction when no expired orphan is visible at LATEST.
  let probe_li = range_run_state_lease_latest(
    kv,
    &IndexRange {
      shard: shard.clone(),
      start: start.clone(),
      end: end.clone(),
      reverse: false,
      limit: batch_limit.min(1),
    },
  )
  .await
  .map_err(map_rel_err)?;
  if probe_li.is_empty() {
    return Ok(());
  }
  let finished_sec = now_ms.saturating_div(1000).min(i64::MAX as u64) as i64;
  let mut conflict_attempt = 0usize;
  loop {
    let mut txn = CronKvTxn::begin(kv).await.map_err(map_rel_err)?;
    let hit_li = txn
      .range_run_state_lease(&IndexRange {
        shard: shard.clone(),
        start: start.clone(),
        end: end.clone(),
        reverse: false,
        limit: batch_limit,
      })
      .await
      .map_err(map_rel_err)?;
    let fetched = hit_li.len();
    let mut mutated = false;
    for (_, handle) in hit_li {
      let mut pk = RunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      pk.tenant_id = tenant_id.get();
      let Some(mut row) = txn.get_run(&pk).await.map_err(map_rel_err)? else {
        continue;
      };
      if row.state != RUN_STATE_ORPHANED || row.lease_until_ms == 0 || row.lease_until_ms > now_ms {
        continue;
      }
      row.lease_until_ms = 0;
      row.finished_sec = finished_sec;
      if row.err_msg.is_none() {
        row.err_msg = Some(String::from("orphaned"));
      }
      if row.return_message.is_empty() {
        row.return_message = String::from("orphaned");
      }
      txn.put_run(&row).await.map_err(map_rel_err)?;
      mutated = true;
    }
    if mutated {
      match txn.commit().await {
        Ok(_) => {
          store.invalidate_hints(tenant_id);
          if fetched < batch_limit {
            return Ok(());
          }
          conflict_attempt = 0;
        }
        Err(RelErr::Kv(kv_err)) if matches!(kv_err.as_ref(), KvErr::KeyLocked) => {
          return Err(CronErr::KeyLocked);
        }
        Err(err) if is_lease_conflict(&err) && conflict_attempt < 3 => {
          conflict_attempt += 1;
          continue;
        }
        Err(err) => return Err(map_rel_err(err)),
      }
    } else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Ok(());
    }
  }
}

/// Marks active `Running` runs of a deleted job as orphaned without scanning completed history.
pub(crate) async fn mark_removed_job_orphans<S: KvStore>(
  txn: &mut CronKvTxn<'_, S>,
  tenant_id: TenantId,
  job_id: JobId,
) -> CronResult<()> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(RUN_STATE_RUNNING),
    ],
    &mut start,
  )
  .map_err(map_rel_err)?;
  let end = ordkey::prefix_end(&start)
    .ok_or_else(|| CronErr::Store(Box::from("invalid orphan scan upper bound")))?;
  loop {
    let hit_li = txn
      .range_run_state_lease(&IndexRange {
        shard: shard.clone(),
        start: start.clone(),
        end: end.clone(),
        reverse: false,
        limit: ORPHAN_SCAN_PAGE,
      })
      .await
      .map_err(map_rel_err)?;
    let page_len = hit_li.len();
    let mut cursor_handle: Option<(Vec<u8>, u64)> = None;
    for (idx, (_, handle)) in hit_li.iter().enumerate() {
      let mut pk = RunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      let is_last = idx + 1 == page_len && page_len >= ORPHAN_SCAN_PAGE;
      if pk.job_id != job_id.get() && !is_last {
        continue;
      }
      pk.tenant_id = tenant_id.get();
      let Some(mut row) = txn.get_run(&pk).await.map_err(map_rel_err)? else {
        continue;
      };
      if is_last {
        cursor_handle = Some((handle.as_slice().to_vec(), row.lease_until_ms));
      }
      if pk.job_id == job_id.get() && row.state == RUN_STATE_RUNNING {
        row.state = RUN_STATE_ORPHANED;
        txn.put_run(&row).await.map_err(map_rel_err)?;
      }
    }
    if page_len < ORPHAN_SCAN_PAGE {
      break;
    }
    if cursor_handle.is_none() {
      for (_, handle) in hit_li.iter().rev() {
        let mut pk = RunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
        pk.tenant_id = tenant_id.get();
        if let Some(row) = txn.get_run(&pk).await.map_err(map_rel_err)? {
          cursor_handle = Some((handle.as_slice().to_vec(), row.lease_until_ms));
          break;
        }
      }
    }
    let Some((last_handle, last_lease_ms)) = cursor_handle else {
      break;
    };
    let mut idx_bytes = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(RUN_STATE_RUNNING),
        Datum::Uint8(last_lease_ms),
      ],
      &mut idx_bytes,
    )
    .map_err(map_rel_err)?;
    let physical = non_unique_index_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      IDX_RUN_STATE_LEASE,
      false,
      (&idx_bytes, &last_handle),
    )
    .map_err(map_rel_err)?;
    let (prefix, _) = index_range_bounds(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      IDX_RUN_STATE_LEASE,
      (false, false),
      (&[], &[]),
    )
    .map_err(map_rel_err)?;
    let Some(suffix) = physical.as_slice().strip_prefix(prefix.as_slice()) else {
      return Err(CronErr::Store(Box::from("cron_run index prefix mismatch")));
    };
    let mut next_start = suffix.to_vec();
    next_start.push(0);
    if next_start.as_slice() <= start.as_slice() || next_start.as_slice() >= end.as_slice() {
      break;
    }
    start = next_start;
  }
  Ok(())
}

/// Fetches a job by `(tenant_id, username, name)` in O(1) via `IDX_JOB_NAME`.
pub(crate) async fn get_job_by_name_in<S: KvStore>(
  kv: &S,
  tenant_id: TenantId,
  username: &str,
  name: &str,
) -> CronResult<Option<CronJobMeta>> {
  let txn = CronKvTxn::begin(kv).await.map_err(map_rel_err)?;
  let row = txn
    .lookup_job_row_by_owner_name(tenant_id.get(), username, name)
    .await
    .map_err(map_rel_err)?;
  txn.rollback().await.map_err(map_rel_err)?;
  row
    .map(|(_, row)| row_to_job(&row).and_then(check_job_contract))
    .transpose()
}

/// Removes a job identified by `key` or `(tenant_id, username, name)` and marks active runs orphaned.
pub(crate) async fn remove_job_in<S: KvStore + Clone>(
  store: &KvCronStore<S>,
  tenant_id: TenantId,
  target: Result<JobRowKey, (&str, &str)>,
) -> CronResult<bool> {
  let kv = store.raw_kv();
  let mut txn = CronKvTxn::begin(kv).await.map_err(map_rel_err)?;
  let (key, old_row) = match target {
    Ok(key) => {
      let Some(row) = txn.get_job(&key).await.map_err(map_rel_err)? else {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(false);
      };
      (key, row)
    }
    Err((username, name)) => {
      let Some(hit) = txn
        .lookup_job_row_by_owner_name(tenant_id.get(), username, name)
        .await
        .map_err(map_rel_err)?
      else {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(false);
      };
      hit
    }
  };
  txn
    .remove_job_row(&key, &old_row)
    .await
    .map_err(map_rel_err)?;
  if let Some(job_id) = JobId::new(key.job_id) {
    mark_removed_job_orphans(&mut txn, tenant_id, job_id).await?;
  }
  txn.commit().await.map_err(map_rel_err)?;
  store.invalidate_hints(tenant_id);
  Ok(true)
}
