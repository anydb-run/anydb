//! Snapshot-isolated per-core KV transaction maintaining `cron_job` and `cron_run` rows and indexes.

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence,
};
use anydb_spi_rel::{
  DecodedKey, Handle, IndexRange, RelErr, RelKey, RelResult, RelRow, RowBuilder, RowKeyAad,
  ShardKey, decode_kv_key, index_range_bounds, match_row_key, prefix_upper, row_key, row_prefix,
  try_encode_spi_key_col, unique_index_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Datum, IndexId, KeyspaceId, TableId};

use super::{
  IDX_JOB_DUE, IDX_JOB_NAME, IDX_RUN_STATE_LEASE, JobRecord, JobRowIndex, JobRowKey, RunRecord,
  RunRowIndex, RunRowKey, decode_row,
};

/// Snapshot-isolated per-core KV transaction maintaining `cron_job` and `cron_run` rows and indexes.
pub(crate) struct CronKvTxn<'a, S: KvStore> {
  kv: &'a S,
  kv_txn: S::Txn,
  fence_li: Vec<ShardFence>,
}

impl<'a, S: KvStore> CronKvTxn<'a, S> {
  pub(crate) async fn begin(kv: &'a S) -> RelResult<Self> {
    let kv_txn = kv.begin(None).await?;
    Ok(Self {
      kv,
      kv_txn,
      fence_li: Vec::new(),
    })
  }

  fn record_fence(&mut self, key: &[u8]) -> RelResult<()> {
    let fence = self.kv.shard_fence(key)?;
    if !self.fence_li.iter().any(|f| f.shard == fence.shard) {
      self.fence_li.push(fence);
    }
    Ok(())
  }

  fn stage_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    Ok(self.kv_txn.put(key, val)?)
  }

  fn stage_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    Ok(self.kv_txn.delete(key)?)
  }

  pub(crate) async fn get_job(&self, key: &JobRowKey) -> RelResult<Option<JobRecord>> {
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      handle.as_slice(),
    )?;
    let Some(val) = self.kv_txn.get(rkey.as_slice(), None).await? else {
      return Ok(None);
    };
    Ok(Some(decode_row::<JobRecord>(
      shard.as_slice(),
      handle.as_slice(),
      &val,
    )?))
  }

  pub(crate) async fn put_job(&mut self, row: &JobRecord) -> RelResult<()> {
    let key = row.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      handle.as_slice(),
    )?;

    let mut encoded = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), rkey.as_slice());
    let mut builder = RowBuilder::new_with_aad(&mut encoded, aad);
    row.encode(&mut builder)?;

    let old = self.kv_txn.get(rkey.as_slice(), None).await?;
    let (new_name_key, new_due_key) = row.index_keys(handle.as_slice())?;

    if let Some(existing) = self.kv_txn.get(&new_name_key, None).await?
      && existing.as_slice() != handle.as_slice()
    {
      return Err(RelErr::UniqueViolation {
        index: IDX_JOB_NAME,
      });
    }

    if let Some(old_bytes) = old {
      let old_row = decode_row::<JobRecord>(shard.as_slice(), handle.as_slice(), &old_bytes)?;
      let (old_name_key, old_due_key) = old_row.index_keys(handle.as_slice())?;
      self.stage_delete(old_name_key)?;
      self.stage_delete(old_due_key)?;
    }

    self.stage_put(new_name_key, handle.into_vec())?;
    self.stage_put(new_due_key, Vec::new())?;
    self.stage_put(rkey.into_vec(), encoded)
  }

  /// Deletes a job row and its indexes using the caller-supplied already-decoded row.
  pub(crate) async fn remove_job_row(
    &mut self,
    key: &JobRowKey,
    old_row: &JobRecord,
  ) -> RelResult<()> {
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      handle.as_slice(),
    )?;
    let (old_name_key, old_due_key) = old_row.index_keys(handle.as_slice())?;
    self.stage_delete(old_name_key)?;
    self.stage_delete(old_due_key)?;
    self.stage_delete(rkey.into_vec())
  }

  pub(crate) async fn scan_jobs(
    &self,
    shard: &ShardKey,
    start_handle: &[u8],
    limit: usize,
  ) -> RelResult<Vec<JobRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?;
    let mut start = prefix.clone();
    start.extend_from_slice(start_handle);
    let end = prefix_upper(&prefix)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange.into());
    }
    self.scan_rows_forward(start, end, limit).await
  }

  pub(crate) async fn lookup_job_by_owner_name(
    &self,
    tenant_id: u64,
    username: &str,
    name: &str,
  ) -> RelResult<Option<JobRowKey>> {
    let hit = self
      .lookup_job_row_by_owner_name(tenant_id, username, name)
      .await?;
    Ok(hit.map(|(key, _)| key))
  }

  /// Resolves one job via `IDX_JOB_NAME` and returns its key together with the decoded row.
  pub(crate) async fn lookup_job_row_by_owner_name(
    &self,
    tenant_id: u64,
    username: &str,
    name: &str,
  ) -> RelResult<Option<(JobRowKey, JobRecord)>> {
    let shard = ShardKey::from_u64(tenant_id);
    let mut key_bytes = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id),
        Datum::Text(username),
        Datum::Text(name),
      ],
      &mut key_bytes,
    )?;
    let ukey = unique_index_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      IDX_JOB_NAME,
      &key_bytes,
    )?;
    let Some(handle) = self.kv_txn.get(ukey.as_slice(), None).await? else {
      return Ok(None);
    };
    let mut pk = JobRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id;
    let Some(row) = self.get_job(&pk).await? else {
      return Ok(None);
    };
    if row.name.as_str() != name || row.username.as_str() != username {
      return Ok(None);
    }
    Ok(Some((pk, row)))
  }

  pub(crate) async fn range_job_due(
    &self,
    range: &IndexRange,
  ) -> RelResult<Vec<(Vec<u8>, Handle)>> {
    self
      .scan_index_band(sys_table_id::CRON_JOB, IDX_JOB_DUE, true, range)
      .await
  }

  pub(crate) async fn get_run(&self, key: &RunRowKey) -> RelResult<Option<RunRecord>> {
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      handle.as_slice(),
    )?;
    let Some(val) = self.kv_txn.get(rkey.as_slice(), None).await? else {
      return Ok(None);
    };
    Ok(Some(decode_row::<RunRecord>(
      shard.as_slice(),
      handle.as_slice(),
      &val,
    )?))
  }

  pub(crate) async fn put_run(&mut self, row: &RunRecord) -> RelResult<()> {
    let key = row.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      handle.as_slice(),
    )?;

    let mut encoded = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), rkey.as_slice());
    let mut builder = RowBuilder::new_with_aad(&mut encoded, aad);
    row.encode(&mut builder)?;

    if let Some(old_bytes) = self.kv_txn.get(rkey.as_slice(), None).await? {
      let old_row = decode_row::<RunRecord>(shard.as_slice(), handle.as_slice(), &old_bytes)?;
      let old_idx_key = old_row.index_key(handle.as_slice())?;
      self.stage_delete(old_idx_key)?;
    }

    let new_idx_key = row.index_key(handle.as_slice())?;
    self.stage_put(new_idx_key, Vec::new())?;
    self.stage_put(rkey.into_vec(), encoded)
  }

  pub(crate) async fn scan_runs_forward(
    &self,
    shard: &ShardKey,
    start_handle: &[u8],
    limit: usize,
  ) -> RelResult<Vec<RunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_RUN)?;
    let mut start = prefix.clone();
    start.extend_from_slice(start_handle);
    let end = prefix_upper(&prefix)?;
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange.into());
    }
    self.scan_rows_forward(start, end, limit).await
  }

  pub(crate) async fn remove_run(&mut self, row: &RunRecord) -> RelResult<()> {
    let key = row.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let rkey = row_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      handle.as_slice(),
    )?;
    let idx_key = row.index_key(handle.as_slice())?;
    self.stage_delete(idx_key)?;
    self.stage_delete(rkey.into_vec())
  }

  pub(crate) async fn scan_runs_reverse(
    &self,
    shard: &ShardKey,
    start_handle: &[u8],
    end_handle: &[u8],
    limit: usize,
  ) -> RelResult<Vec<RunRecord>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_RUN)?;
    let mut start = prefix.clone();
    start.extend_from_slice(start_handle);
    let end = if end_handle.is_empty() {
      prefix_upper(&prefix)?
    } else {
      let mut upper = prefix;
      upper.extend_from_slice(end_handle);
      upper
    };
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange.into());
    }
    self.scan_rows_reverse(start, end, limit).await
  }

  pub(crate) async fn range_run_state_lease(
    &self,
    range: &IndexRange,
  ) -> RelResult<Vec<(Vec<u8>, Handle)>> {
    self
      .scan_index_band(sys_table_id::CRON_RUN, IDX_RUN_STATE_LEASE, false, range)
      .await
  }

  pub(crate) async fn commit(mut self) -> RelResult<CommitRes> {
    if self.fence_li.is_empty() {
      self.fence_li.push(self.kv.shard_fence(&[])?);
    }
    Ok(self.kv_txn.commit(&self.fence_li, None).await?)
  }

  pub(crate) async fn rollback(self) -> RelResult<()> {
    Ok(self.kv_txn.rollback().await?)
  }

  async fn scan_rows_forward<R: RelRow>(
    &self,
    mut start: Vec<u8>,
    end: Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<R>> {
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    while out.len() < limit {
      let remaining = limit - out.len();
      batch.clear();
      let range = KeyRange::forward(start.clone(), end.clone(), remaining);
      let status = match self.kv_txn.scan_into(&range, &mut batch, None).await {
        Ok(status) => status,
        Err(KvErr::RowTooLarge) => return Err(RelErr::RowTooLarge),
        Err(err) => return Err(err.into()),
      };
      for (key, val) in batch.iter() {
        let Some((shard, handle)) = match_row_key(key, R::TABLE) else {
          return Err(RelErr::Internal(Box::from("invalid cron row key")));
        };
        out.push(decode_row::<R>(shard, handle, val)?);
      }
      match status {
        ScanStatus::Exhausted | ScanStatus::More(ScanStop::Limit) => break,
        ScanStatus::More(ScanStop::BatchFull) => {
          let Some((last_key, _)) = batch.iter().last() else {
            return Err(RelErr::Internal(Box::from(
              "scan_into returned BatchFull with empty batch",
            )));
          };
          start = last_key.to_vec();
          start.push(0);
          if !end.is_empty() && start >= end {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn scan_rows_reverse<R: RelRow>(
    &self,
    start: Vec<u8>,
    mut end: Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<R>> {
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    while out.len() < limit {
      let remaining = limit - out.len();
      batch.clear();
      let range = KeyRange::reverse(start.clone(), end.clone(), remaining);
      let status = match self.kv_txn.scan_into(&range, &mut batch, None).await {
        Ok(status) => status,
        Err(KvErr::RowTooLarge) => return Err(RelErr::RowTooLarge),
        Err(err) => return Err(err.into()),
      };
      for (key, val) in batch.iter() {
        let Some((shard, handle)) = match_row_key(key, R::TABLE) else {
          return Err(RelErr::Internal(Box::from("invalid cron row key")));
        };
        out.push(decode_row::<R>(shard, handle, val)?);
      }
      match status {
        ScanStatus::Exhausted | ScanStatus::More(ScanStop::Limit) => break,
        ScanStatus::More(ScanStop::BatchFull) => {
          let Some((last_key, _)) = batch.iter().last() else {
            return Err(RelErr::Internal(Box::from(
              "scan_into returned BatchFull with empty batch",
            )));
          };
          end = last_key.to_vec();
          if end <= start {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn scan_index_band(
    &self,
    table: TableId,
    index: IndexId,
    fixed8: bool,
    range: &IndexRange,
  ) -> RelResult<Vec<(Vec<u8>, Handle)>> {
    let Some(kv_range) = index_band_range(table, index, fixed8, range)? else {
      return Ok(Vec::new());
    };
    let pair_li = self.kv_txn.scan(&kv_range, None).await?;
    decode_index_pair_li(pair_li)
  }
}

/// Computes the physical KV range of one index band, or `None` when it cannot return any hit.
fn index_band_range(
  table: TableId,
  index: IndexId,
  fixed8: bool,
  range: &IndexRange,
) -> RelResult<Option<KeyRange>> {
  if range.limit == 0 {
    return Ok(None);
  }
  let bounds = index_range_bounds(
    true,
    range.shard.as_slice(),
    table,
    index,
    (false, fixed8),
    (range.start.as_slice(), range.end.as_slice()),
  )?;
  Ok(Some(KeyRange {
    start: bounds.0,
    end: bounds.1,
    reverse: range.reverse,
    limit: range.limit,
  }))
}

/// Decodes index scan pairs into `(decoded index key, row handle)` entries.
fn decode_index_pair_li(pair_li: Vec<KvPair>) -> RelResult<Vec<(Vec<u8>, Handle)>> {
  let mut hit_li = Vec::with_capacity(pair_li.len());
  for KvPair { key: k, val: v } in pair_li {
    match decode_kv_key(&k)? {
      Some(DecodedKey::Index { key, handle, .. }) => {
        let resolved = if handle.is_empty() {
          v
        } else {
          handle.to_vec()
        };
        hit_li.push((key.to_vec(), Handle::new(resolved)));
      }
      Some(_) | None => {
        return Err(RelErr::Internal(Box::from(
          "unexpected non-index key in index range scan",
        )));
      }
    }
  }
  Ok(hit_li)
}

/// Scans one index band at the latest committed snapshot without opening a transaction.
async fn scan_index_band_latest<S: KvStore>(
  kv: &S,
  table: TableId,
  index: IndexId,
  fixed8: bool,
  range: &IndexRange,
) -> RelResult<Vec<(Vec<u8>, Handle)>> {
  let Some(kv_range) = index_band_range(table, index, fixed8, range)? else {
    return Ok(Vec::new());
  };
  let pair_li = kv.scan(&kv_range, None, None).await?;
  decode_index_pair_li(pair_li)
}

/// Reports whether `shard` holds any `cron_job` row at the latest committed snapshot.
pub(crate) async fn has_any_job_latest<S: KvStore>(kv: &S, shard: &ShardKey) -> RelResult<bool> {
  let prefix = row_prefix(true, shard.as_slice(), sys_table_id::CRON_JOB)?;
  let end = prefix_upper(&prefix)?;
  let range = KeyRange::forward(prefix, end, 1);
  let pair_li = kv.scan(&range, None, None).await?;
  Ok(!pair_li.is_empty())
}

/// Reads one `cron_job` row at the latest committed snapshot without opening a transaction.
pub(crate) async fn get_job_latest<S: KvStore>(
  kv: &S,
  key: &JobRowKey,
) -> RelResult<Option<JobRecord>> {
  let shard = key.shard_key();
  let handle = key.to_handle();
  let rkey = row_key(
    true,
    shard.as_slice(),
    sys_table_id::CRON_JOB,
    handle.as_slice(),
  )?;
  let Some(val) = kv.get(rkey.as_slice(), None, None).await? else {
    return Ok(None);
  };
  Ok(Some(decode_row::<JobRecord>(
    shard.as_slice(),
    handle.as_slice(),
    &val,
  )?))
}

/// Reads one `cron_run` row at the latest committed snapshot without opening a transaction.
pub(crate) async fn get_run_latest<S: KvStore>(
  kv: &S,
  key: &RunRowKey,
) -> RelResult<Option<RunRecord>> {
  let shard = key.shard_key();
  let handle = key.to_handle();
  let rkey = row_key(
    true,
    shard.as_slice(),
    sys_table_id::CRON_RUN,
    handle.as_slice(),
  )?;
  let Some(val) = kv.get(rkey.as_slice(), None, None).await? else {
    return Ok(None);
  };
  Ok(Some(decode_row::<RunRecord>(
    shard.as_slice(),
    handle.as_slice(),
    &val,
  )?))
}

/// Scans one `IDX_JOB_DUE` band at the latest committed snapshot without opening a transaction.
pub(crate) async fn range_job_due_latest<S: KvStore>(
  kv: &S,
  range: &IndexRange,
) -> RelResult<Vec<(Vec<u8>, Handle)>> {
  scan_index_band_latest(kv, sys_table_id::CRON_JOB, IDX_JOB_DUE, true, range).await
}

/// Scans one `IDX_RUN_STATE_LEASE` band at the latest snapshot without opening a transaction.
pub(crate) async fn range_run_state_lease_latest<S: KvStore>(
  kv: &S,
  range: &IndexRange,
) -> RelResult<Vec<(Vec<u8>, Handle)>> {
  scan_index_band_latest(
    kv,
    sys_table_id::CRON_RUN,
    IDX_RUN_STATE_LEASE,
    false,
    range,
  )
  .await
}
