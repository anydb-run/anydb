//! Wire-compatible SPI KV table, key, row, and index helpers for R03 `cron_job` (20) and `cron_run` (21).

use anydb_spi_type::RowScratch;
mod txn;

pub(crate) use anydb_spi_rel::{
  CRON_JOB_IDX_DUE as IDX_JOB_DUE, CRON_JOB_IDX_NAME as IDX_JOB_NAME,
  CRON_RUN_FAILED as RUN_STATE_FAILED, CRON_RUN_IDX_STATE_LEASE as IDX_RUN_STATE_LEASE,
  CRON_RUN_ORPHANED as RUN_STATE_ORPHANED, CRON_RUN_RUNNING as RUN_STATE_RUNNING,
  CRON_RUN_SUCCEEDED as RUN_STATE_SUCCEEDED, CronJobRow as JobRecord, CronJobRowKey as JobRowKey,
  CronRunRow as RunRecord, CronRunRowKey as RunRowKey,
};
use anydb_spi_rel::{
  RelResult, RelRow, ShardKey, decode_static_row_at, non_unique_index_key, try_encode_spi_key_col,
  unique_index_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::Datum;
pub(crate) use txn::{
  CronKvTxn, get_job_latest, get_run_latest, has_any_job_latest, range_job_due_latest,
  range_run_state_lease_latest,
};

/// Computes the `(name, due)` secondary index keys of one `cron_job` row.
pub(crate) trait JobRowIndex {
  /// Returns the unique name index key and non-unique due index key for `handle`.
  fn index_keys(&self, handle: &[u8]) -> RelResult<(Vec<u8>, Vec<u8>)>;
}

impl JobRowIndex for JobRecord {
  fn index_keys(&self, handle: &[u8]) -> RelResult<(Vec<u8>, Vec<u8>)> {
    let shard = ShardKey::from_u64(self.tenant_id);
    let mut name_bytes = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(self.tenant_id),
        Datum::Text(&self.username),
        Datum::Text(&self.name),
      ],
      &mut name_bytes,
    )?;
    let name_key = unique_index_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      IDX_JOB_NAME,
      &name_bytes,
    )?;

    let mut due_bytes = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(self.tenant_id),
        Datum::Bool(self.enabled),
        Datum::Int8(self.next_fire_sec),
      ],
      &mut due_bytes,
    )?;
    let due_key = non_unique_index_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_JOB,
      IDX_JOB_DUE,
      true,
      (&due_bytes, handle),
    )?;
    Ok((name_key.into_vec(), due_key.into_vec()))
  }
}

/// Computes the non-unique lease index key of one `cron_run` row.
pub(crate) trait RunRowIndex {
  /// Returns the `(tenant_id, state, lease_until_ms)` index key for `handle`.
  fn index_key(&self, handle: &[u8]) -> RelResult<Vec<u8>>;
}

impl RunRowIndex for RunRecord {
  fn index_key(&self, handle: &[u8]) -> RelResult<Vec<u8>> {
    let shard = ShardKey::from_u64(self.tenant_id);
    let mut idx_bytes = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(self.tenant_id),
        Datum::Uint1(self.state),
        Datum::Uint8(self.lease_until_ms),
      ],
      &mut idx_bytes,
    )?;
    let key = non_unique_index_key(
      true,
      shard.as_slice(),
      sys_table_id::CRON_RUN,
      IDX_RUN_STATE_LEASE,
      false,
      (&idx_bytes, handle),
    )?;
    Ok(key.into_vec())
  }
}

/// Decodes one self-contained row payload into typed row `R` after verifying AAD for `(shard, handle)`.
pub(crate) fn decode_row<R: RelRow>(shard: &[u8], handle: &[u8], raw: &[u8]) -> RelResult<R> {
  let mut scratch = RowScratch::new();
  decode_static_row_at::<R>(R::TABLE, shard, handle, raw, &mut scratch)
}
