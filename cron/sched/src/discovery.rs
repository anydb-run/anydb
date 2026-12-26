//! Active colocated shard discovery and due/lease index probes for `KvCronStore`.

use anydb_rel_sys::{
  CRON_JOB_IDX_DUE, CRON_JOB_IDX_NAME, CRON_RUN_IDX_STATE_LEASE, CRON_RUN_ORPHANED,
  CRON_RUN_RUNNING, CronJobRow, CronJobRowKey, CronRunRow, CronRunRowKey,
};
use anydb_spi_cron::{CronErr, CronJobMeta, CronResult};
use anydb_spi_kv::{KeyRange, KvErr, KvStore};
use anydb_spi_rel::{
  IndexRange, RelErr, RelIndex, RelKey, RelScan, RelStaticTable, RelTxn, RowRange, ShardKey,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, Datum, JobId, SchemaId, TableId, TenantId};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, rel_colocated_domain_range, rel_table_range,
  try_encode_spi_key_col,
};

use crate::codec::{is_lease_conflict, map_kv_err, map_rel_err, row_to_job};

const ORPHAN_SCAN_PAGE: usize = 256;

/// Seeks distinct colocated tenant shards holding `CRON_JOB` or `CRON_RUN` rows via `anydb_store` bounds.
/// Returns `(tenant_id, saw_cron_job)` pairs so callers can skip redundant probes when `CRON_JOB` is present.
pub(crate) async fn discover_colocated_tenants<S: KvStore>(
  store: &S,
) -> CronResult<Vec<(TenantId, bool)>> {
  let mut tenant_li = Vec::new();
  let (mut cursor, end) = rel_colocated_domain_range();
  loop {
    let range = KeyRange::forward(cursor, end.clone(), 1);
    let pair_li = store.scan(&range, None, None).await.map_err(map_kv_err)?;
    let Some(pair) = pair_li.into_iter().next() else {
      break;
    };
    let decoded = match decode_kv_key(&pair.key).map_err(map_rel_err)? {
      Some(
        DecodedKey::Row { table, shard, .. }
        | DecodedKey::Index { table, shard, .. }
        | DecodedKey::Fts { table, shard, .. },
      ) => Some((table, shard)),
      None => None,
    };
    if let Some((table, shard)) = decoded
      && shard.len() == 8
      && let Ok(tenant_raw) = <[u8; 8]>::try_from(shard)
    {
      if table.get() < sys_table_id::CRON_JOB.get() {
        let (cron_cursor, _) =
          rel_table_range(true, shard, sys_table_id::CRON_JOB).map_err(map_rel_err)?;
        cursor = cron_cursor;
        continue;
      }
      let raw_id = u64::from_be_bytes(tenant_raw);
      if (table == sys_table_id::CRON_JOB || table == sys_table_id::CRON_RUN)
        && let Some(tid) = TenantId::new(raw_id)
      {
        tenant_li.push((tid, table == sys_table_id::CRON_JOB));
      }
      let Some(next_id) = raw_id.checked_add(1) else {
        break;
      };
      let next_shard = ShardKey::from_u64(next_id);
      let (next_cursor, _) =
        rel_table_range(true, next_shard.as_slice(), TableId::new(0)).map_err(map_rel_err)?;
      cursor = next_cursor;
      continue;
    }
    let mut next = pair.key;
    next.push(0);
    cursor = next;
  }
  Ok(tenant_li)
}

pub(crate) async fn tenant_has_cron_state<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
) -> CronResult<bool> {
  if earliest_due_sec_for(rel, &[tenant_id]).await?.is_some() {
    return Ok(true);
  }
  if earliest_lease_ms_for(rel, &[tenant_id]).await?.is_some() {
    return Ok(true);
  }
  if has_unretired_orphan(rel, tenant_id).await? {
    return Ok(true);
  }
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .map_err(map_rel_err)?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let range = RowRange::all_in_shard(shard, 1);
  let mut scan = txn
    .scan(sys_table_id::CRON_JOB, &range)
    .await
    .map_err(map_rel_err)?;
  let mut batch = anydb_spi_rel::RowBatch::new();
  let has_job = scan.next_batch(&mut batch, 1).await.map_err(map_rel_err)? > 0;
  txn.rollback().await.map_err(map_rel_err)?;
  Ok(has_job)
}

pub(crate) async fn earliest_due_sec_for<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_li: &[TenantId],
) -> CronResult<Option<i64>> {
  let mut earliest: Option<i64> = None;
  for &tenant_id in tenant_li {
    let txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await
      .map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[Datum::Uint8(tenant_id.get()), Datum::Bool(true)],
      &mut start,
    )
    .map_err(map_rel_err)?;
    let end = ordkey::prefix_end(&start)
      .ok_or_else(|| CronErr::Store(Box::from("invalid due peek upper bound")))?;
    let handle_li = RelIndex::range(
      rel,
      &txn,
      sys_table_id::CRON_JOB,
      CRON_JOB_IDX_DUE,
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
    if let Some(handle) = handle_li.into_iter().next() {
      let mut pk = CronJobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CronJobRow::get(&txn, &pk).await.map_err(map_rel_err)?
        && row.enabled
      {
        earliest = Some(earliest.map_or(row.next_fire_sec, |cur| cur.min(row.next_fire_sec)));
      }
    }
    txn.rollback().await.map_err(map_rel_err)?;
  }
  Ok(earliest)
}

pub(crate) async fn earliest_lease_ms_for<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_li: &[TenantId],
) -> CronResult<Option<u64>> {
  let mut earliest: Option<u64> = None;
  for &tenant_id in tenant_li {
    let txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .map_err(map_rel_err)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(CRON_RUN_RUNNING),
      ],
      &mut start,
    )
    .map_err(map_rel_err)?;
    let end = ordkey::prefix_end(&start)
      .ok_or_else(|| CronErr::Store(Box::from("invalid lease peek upper bound")))?;
    let handle_li = RelIndex::range(
      rel,
      &txn,
      sys_table_id::CRON_RUN,
      CRON_RUN_IDX_STATE_LEASE,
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
    if let Some(handle) = handle_li.into_iter().next() {
      let mut pk = CronRunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CronRunRow::get(&txn, &pk).await.map_err(map_rel_err)?
        && row.state == CRON_RUN_RUNNING
      {
        earliest = Some(earliest.map_or(row.lease_until_ms, |cur| cur.min(row.lease_until_ms)));
      }
    }
    txn.rollback().await.map_err(map_rel_err)?;
  }
  Ok(earliest)
}

/// Reports whether `tenant_id` holds any unretired `CRON_RUN_ORPHANED` run (`lease_until_ms >= 1`).
async fn has_unretired_orphan<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
) -> CronResult<bool> {
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_RUN,
    )
    .await
    .map_err(map_rel_err)?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut prefix = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(CRON_RUN_ORPHANED),
    ],
    &mut prefix,
  )
  .map_err(map_rel_err)?;
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(CRON_RUN_ORPHANED),
      Datum::Uint8(1),
    ],
    &mut start,
  )
  .map_err(map_rel_err)?;
  let end = ordkey::prefix_end(&prefix)
    .ok_or_else(|| CronErr::Store(Box::from("invalid orphan probe upper bound")))?;
  let handle_li = RelIndex::range(
    rel,
    &txn,
    sys_table_id::CRON_RUN,
    CRON_RUN_IDX_STATE_LEASE,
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
  txn.rollback().await.map_err(map_rel_err)?;
  Ok(!handle_li.is_empty())
}

/// Retires all expired `CRON_RUN_ORPHANED` runs (`1 <= lease_until_ms <= now_ms`) for `tenant_id`.
pub(crate) async fn retire_expired_orphans<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
  now_ms: u64,
  batch_limit: usize,
) -> CronResult<()> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut prefix = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(CRON_RUN_ORPHANED),
    ],
    &mut prefix,
  )
  .map_err(map_rel_err)?;
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(CRON_RUN_ORPHANED),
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
        Datum::Uint1(CRON_RUN_ORPHANED),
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
  let finished_sec = now_ms.saturating_div(1000).min(i64::MAX as u64) as i64;
  let mut conflict_attempt = 0usize;
  loop {
    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await
      .map_err(map_rel_err)?;
    let handle_li = RelIndex::range(
      rel,
      &txn,
      sys_table_id::CRON_RUN,
      CRON_RUN_IDX_STATE_LEASE,
      &IndexRange {
        shard: shard.clone(),
        start: start.clone(),
        end: end.clone(),
        reverse: false,
        limit: batch_limit,
      },
    )
    .await
    .map_err(map_rel_err)?;
    let fetched = handle_li.len();
    let mut mutated = false;
    for handle in handle_li {
      let mut pk = CronRunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      pk.tenant_id = tenant_id.get();
      let Some(mut row) = CronRunRow::get(&txn, &pk).await.map_err(map_rel_err)? else {
        continue;
      };
      if row.state != CRON_RUN_ORPHANED || row.lease_until_ms == 0 || row.lease_until_ms > now_ms {
        continue;
      }
      row.lease_until_ms = 0;
      row.finished_sec = finished_sec;
      if row.err_msg.is_none() {
        row.err_msg = Some(String::from("orphaned"));
      }
      CronRunRow::put(&mut txn, &row).await.map_err(map_rel_err)?;
      mutated = true;
    }
    if mutated {
      match txn.commit().await {
        Ok(_) => {
          if fetched < batch_limit {
            return Ok(());
          }
          conflict_attempt = 0;
        }
        Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
          return Err(CronErr::KeyLocked);
        }
        Err(err) if is_lease_conflict(&err) && conflict_attempt < 3 => {
          conflict_attempt += 1;
          continue;
        }
        Err(err) if is_lease_conflict(&err) => return Ok(()),
        Err(err) => return Err(map_rel_err(err)),
      }
    } else {
      txn.rollback().await.map_err(map_rel_err)?;
      return Ok(());
    }
  }
}

/// Marks active `Running` runs of a deleted job as orphaned without scanning completed history.
pub(crate) async fn mark_removed_job_orphans<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &mut T,
  tenant_id: TenantId,
  job_id: JobId,
) -> CronResult<()> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut start = Vec::new();
  try_encode_spi_key_col(
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint1(CRON_RUN_RUNNING),
    ],
    &mut start,
  )
  .map_err(map_rel_err)?;
  let end = ordkey::prefix_end(&start)
    .ok_or_else(|| CronErr::Store(Box::from("invalid orphan scan upper bound")))?;
  loop {
    let handle_li = RelIndex::range(
      rel,
      txn,
      sys_table_id::CRON_RUN,
      CRON_RUN_IDX_STATE_LEASE,
      &IndexRange {
        shard: shard.clone(),
        start: start.clone(),
        end: end.clone(),
        reverse: false,
        limit: ORPHAN_SCAN_PAGE,
      },
    )
    .await
    .map_err(map_rel_err)?;
    let page_len = handle_li.len();
    let mut cursor_row: Option<(&[u8], u64)> = None;
    for (idx, handle) in handle_li.iter().enumerate() {
      let mut pk = CronRunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      let is_last = idx + 1 == page_len && page_len >= ORPHAN_SCAN_PAGE;
      if pk.job_id != job_id.get() && !is_last {
        continue;
      }
      pk.tenant_id = tenant_id.get();
      let Some(mut row) = CronRunRow::get(txn, &pk).await.map_err(map_rel_err)? else {
        continue;
      };
      if is_last {
        cursor_row = Some((handle.as_slice(), row.lease_until_ms));
      }
      if pk.job_id == job_id.get() && row.state == CRON_RUN_RUNNING {
        row.state = CRON_RUN_ORPHANED;
        CronRunRow::put(txn, &row).await.map_err(map_rel_err)?;
      }
    }
    if page_len < ORPHAN_SCAN_PAGE {
      break;
    }
    if cursor_row.is_none() {
      for handle in handle_li.iter().rev() {
        let mut pk = CronRunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
        pk.tenant_id = tenant_id.get();
        if let Some(row) = CronRunRow::get(txn, &pk).await.map_err(map_rel_err)? {
          cursor_row = Some((handle.as_slice(), row.lease_until_ms));
          break;
        }
      }
    }
    let Some((last_handle, last_lease_ms)) = cursor_row else {
      break;
    };
    let mut next_start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(CRON_RUN_RUNNING),
        Datum::Uint8(last_lease_ms),
      ],
      &mut next_start,
    )
    .map_err(map_rel_err)?;
    next_start.push(0);
    next_start.extend_from_slice(last_handle);
    let handle_len = u32::try_from(last_handle.len())
      .map_err(|_| CronErr::Store(Box::from("cron_run handle length overflows u32")))?;
    next_start.extend_from_slice(&handle_len.to_be_bytes());
    next_start.push(0);
    if next_start.as_slice() <= start.as_slice() || next_start.as_slice() >= end.as_slice() {
      break;
    }
    start = next_start;
  }
  Ok(())
}

/// Performs an O(1) unique-index lookup for `(tenant_id, name)` via `CRON_JOB_IDX_NAME`.
pub(crate) async fn lookup_job_key_by_name<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &T,
  tenant_id: TenantId,
  name: &str,
) -> CronResult<Option<CronJobRowKey>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle_li = rel
    .lookup(
      txn,
      sys_table_id::CRON_JOB,
      &shard,
      CRON_JOB_IDX_NAME,
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    )
    .await
    .map_err(map_rel_err)?;
  let Some(handle) = handle_li.into_iter().next() else {
    return Ok(None);
  };
  let mut pk = CronJobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
  pk.tenant_id = tenant_id.get();
  Ok(Some(pk))
}

/// Fetches a job by `(tenant_id, name)` in O(1) via `CRON_JOB_IDX_NAME`.
pub(crate) async fn get_job_by_name_in<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
  name: &str,
) -> CronResult<Option<CronJobMeta>> {
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .map_err(map_rel_err)?;
  let Some(key) = lookup_job_key_by_name(rel, &txn, tenant_id, name).await? else {
    txn.rollback().await.map_err(map_rel_err)?;
    return Ok(None);
  };
  let row = CronJobRow::get(&txn, &key).await.map_err(map_rel_err)?;
  txn.rollback().await.map_err(map_rel_err)?;
  row.map(row_to_job).transpose()
}

/// Removes a job identified by `key` or `(tenant_id, name)` and marks active runs orphaned.
pub(crate) async fn remove_job_in<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
  target: Result<CronJobRowKey, &str>,
) -> CronResult<bool> {
  let mut txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::CRON_JOB,
    )
    .await
    .map_err(map_rel_err)?;
  let key = match target {
    Ok(key) => key,
    Err(name) => {
      let Some(key) = lookup_job_key_by_name(rel, &txn, tenant_id, name).await? else {
        txn.rollback().await.map_err(map_rel_err)?;
        return Ok(false);
      };
      key
    }
  };
  if CronJobRow::get(&txn, &key)
    .await
    .map_err(map_rel_err)?
    .is_none()
  {
    txn.rollback().await.map_err(map_rel_err)?;
    return Ok(false);
  }
  CronJobRow::remove(&mut txn, &key)
    .await
    .map_err(map_rel_err)?;
  if let Some(job_id) = JobId::new(key.job_id) {
    mark_removed_job_orphans(rel, &mut txn, tenant_id, job_id).await?;
  }
  txn.commit().await.map_err(map_rel_err)?;
  Ok(true)
}
