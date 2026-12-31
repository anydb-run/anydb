//! R03 row codecs, action wire conversion, and error mapping for `SqlTxnCronService`.

use anydb_rel_sys::{CronJobRow, CronRunRow};
pub(super) use anydb_rel_sys::{job_to_row, row_to_job, row_to_run};
use anydb_spi_cron::{CronErr, CronResult};
use anydb_spi_kv::KvErr;
use anydb_spi_rel::RelErr;
use anydb_store::Error as StoreError;

pub(super) fn encode_job_row(row: &CronJobRow) -> CronResult<Vec<u8>> {
  anydb_rel_sys::encode_job_row_at(row).map_err(map_rel_err)
}

pub(super) fn encode_run_row(row: &CronRunRow) -> CronResult<Vec<u8>> {
  anydb_rel_sys::encode_run_row_at(row).map_err(map_rel_err)
}

pub(super) fn decode_job_row(shard: &[u8], handle: &[u8], bytes: &[u8]) -> CronResult<CronJobRow> {
  anydb_rel_sys::decode_job_row_at(shard, handle, bytes).map_err(map_rel_err)
}

pub(super) fn decode_run_row(shard: &[u8], handle: &[u8], bytes: &[u8]) -> CronResult<CronRunRow> {
  anydb_rel_sys::decode_run_row_at(shard, handle, bytes).map_err(map_rel_err)
}

pub(super) fn map_store_err(err: StoreError) -> CronErr {
  match err.sqlstate() {
    "55P03" => CronErr::KeyLocked,
    "40001" | "40P01" => CronErr::EpochFenced,
    _ => CronErr::Store(err.to_string().into()),
  }
}

pub(super) fn map_rel_err(err: RelErr) -> CronErr {
  match err {
    RelErr::Kv(ref kv) => match kv.as_ref() {
      KvErr::KeyLocked => CronErr::KeyLocked,
      KvErr::Conflict
      | KvErr::AlreadyExists
      | KvErr::StaleEpoch { .. }
      | KvErr::NotOwner { .. } => CronErr::EpochFenced,
      _ => CronErr::Store(kv.to_string().into()),
    },
    RelErr::UniqueViolation { .. } => CronErr::EpochFenced,
    RelErr::Serialization(_) => CronErr::EpochFenced,
    RelErr::NotFound(_) => CronErr::JobNotFound,
    other => CronErr::Store(other.to_string().into()),
  }
}
