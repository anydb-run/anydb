//! `cron_job` / `cron_run` relation adapter helpers shared by `cron_sched` and the PG cron backend.
//!
//! Row models, row/contract mapping, and the action wire format live in
//! `anydb_spi_rel`; this module only binds them to the shared clock and to the
//! physical row AAD of the R03 static tables.

use anydb_spi_cron::CronJobMeta;
use anydb_spi_rel::{
  CRON_JOB_SCHEMA, CRON_RUN_SCHEMA, CronJobRow, CronRunRow, RelKey, RelResult, RelRow, RowBuilder,
  RowKeyAad, decode_static_row_at, static_row_aad_key,
};
pub use anydb_spi_rel::{action_from_wire, row_to_job, row_to_run, wire_from_action};
use anydb_spi_type::{KeyspaceId, RowScratch};

/// Maps one job metadata record into its persisted `cron_job` row.
#[must_use]
pub fn job_to_row(
  job: &CronJobMeta,
  existing: Option<&CronJobRow>,
  owner_epoch: u64,
) -> CronJobRow {
  anydb_spi_rel::job_to_row_at(job, existing, owner_epoch, anydb_base::now_ms())
}

/// Encodes one `cron_job` row bound to its physical table location AAD.
pub fn encode_job_row(row: &CronJobRow) -> RelResult<Vec<u8>> {
  encode_job_row_at(row)
}

/// Encodes one `cron_run` row bound to its physical table location AAD.
pub fn encode_run_row(row: &CronRunRow) -> RelResult<Vec<u8>> {
  encode_run_row_at(row)
}

/// Encodes one `cron_job` row bound to its physical table location AAD.
pub fn encode_job_row_at(row: &CronJobRow) -> RelResult<Vec<u8>> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(
    CRON_JOB_SCHEMA.table_id,
    shard.as_slice(),
    handle.as_slice(),
  )?;
  let mut buf = Vec::new();
  let mut builder =
    RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &kv_key));
  row.encode(&mut builder)?;
  Ok(buf)
}

/// Encodes one `cron_run` row bound to its physical table location AAD.
pub fn encode_run_row_at(row: &CronRunRow) -> RelResult<Vec<u8>> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(
    CRON_RUN_SCHEMA.table_id,
    shard.as_slice(),
    handle.as_slice(),
  )?;
  let mut buf = Vec::new();
  let mut builder =
    RowBuilder::new_with_aad(&mut buf, RowKeyAad::new(KeyspaceId::default(), &kv_key));
  row.encode(&mut builder)?;
  Ok(buf)
}

/// Decodes one `cron_job` row payload after verifying AAD for `(shard, handle)`.
pub fn decode_job_row(shard: &[u8], handle: &[u8], bytes: &[u8]) -> RelResult<CronJobRow> {
  decode_job_row_at(shard, handle, bytes)
}

/// Decodes one `cron_run` row payload after verifying AAD for `(shard, handle)`.
pub fn decode_run_row(shard: &[u8], handle: &[u8], bytes: &[u8]) -> RelResult<CronRunRow> {
  decode_run_row_at(shard, handle, bytes)
}

/// Decodes one `cron_job` row after verifying checksum AAD for `(shard, handle)`.
pub fn decode_job_row_at(shard: &[u8], handle: &[u8], bytes: &[u8]) -> RelResult<CronJobRow> {
  let mut scratch = RowScratch::new();
  decode_static_row_at::<CronJobRow>(CRON_JOB_SCHEMA.table_id, shard, handle, bytes, &mut scratch)
}

/// Decodes one `cron_run` row after verifying checksum AAD for `(shard, handle)`.
pub fn decode_run_row_at(shard: &[u8], handle: &[u8], bytes: &[u8]) -> RelResult<CronRunRow> {
  let mut scratch = RowScratch::new();
  decode_static_row_at::<CronRunRow>(CRON_RUN_SCHEMA.table_id, shard, handle, bytes, &mut scratch)
}
