//! Object storage key helpers and error mapping for shard-scoped LSM engines.

use anydb_kv_format::FormatErr;
use anydb_spi_obj::{Epoch, ObjErr, ObjKey};

use crate::error::{LsmErr, LsmResult};

/// Page size used when replaying sealed WAL segments via [`anydb_spi_obj::ObjListPaginated`].
pub const WAL_LIST_PAGE_SIZE: usize = 64;

/// Formats the canonical object key for a shard's authoritative Manifest.
pub(crate) fn manifest_key(shard_id: u64) -> LsmResult<ObjKey> {
  parse_key(&format!("shard/{shard_id}/manifest"))
}

/// Formats the immutable CAS claim key for `(shard_id, epoch, version)`.
pub(crate) fn manifest_cas_key(shard_id: u64, epoch: Epoch, ver: u64) -> LsmResult<ObjKey> {
  parse_key(&format!(
    "shard/{shard_id}/manifest/cas/{:020}/{ver:020}",
    epoch.0
  ))
}

/// Formats the object key string for one immutable SST generation.
pub(crate) fn sst_key_str(shard_id: u64, sst_id: u64) -> String {
  format!("shard/{shard_id}/sst/{sst_id:020}")
}

/// Formats the lexicographical key prefix for all sealed WAL segments of `shard_id`.
pub(crate) fn wal_prefix(shard_id: u64) -> String {
  format!("shard/{shard_id}/wal/")
}

/// Formats the sealed WAL segment key starting at `first_seq`.
pub fn wal_key_str(shard_id: u64, first_seq: u64) -> String {
  format!("shard/{shard_id}/wal/{first_seq:020}")
}

/// Parses the sealed WAL segment key starting at `first_seq`.
pub(crate) fn wal_key(shard_id: u64, first_seq: u64) -> LsmResult<ObjKey> {
  parse_key(&wal_key_str(shard_id, first_seq))
}

/// Formats the explicit unsealed WAL tail key starting at `first_seq`.
pub fn wal_tail_key_str(shard_id: u64, first_seq: u64) -> String {
  format!("shard/{shard_id}/wal_tail/{first_seq:020}")
}

/// Parses the explicit unsealed WAL tail key starting at `first_seq`.
pub(crate) fn wal_tail_key(shard_id: u64, first_seq: u64) -> LsmResult<ObjKey> {
  parse_key(&wal_tail_key_str(shard_id, first_seq))
}

/// Extracts the exact 20-digit starting sequence number from a sealed WAL object key.
pub(crate) fn parse_wal_seq(prefix: &str, key: &str) -> LsmResult<u64> {
  let suffix = key.strip_prefix(prefix).ok_or_else(|| {
    LsmErr::Format(FormatErr::InvalidBlock(
      format!("wal key missing expected prefix: {key}").into(),
    ))
  })?;
  if suffix.len() != 20 || !suffix.bytes().all(|b| b.is_ascii_digit()) {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!("invalid wal sequence suffix: {suffix}").into(),
    )));
  }
  suffix.parse::<u64>().map_err(|_| {
    LsmErr::Format(FormatErr::InvalidBlock(
      format!("wal sequence out of u64 range: {suffix}").into(),
    ))
  })
}

/// Validates and constructs an [`ObjKey`].
pub(crate) fn parse_key(raw: &str) -> LsmResult<ObjKey> {
  ObjKey::parse(raw).map_err(|e| LsmErr::Obj(e.to_string().into()))
}

/// Maps [`ObjErr`] into [`LsmErr`], preserving fencing epoch details.
pub(crate) fn map_obj_err(err: ObjErr) -> LsmErr {
  match err {
    ObjErr::StaleEpoch { expected, actual } => LsmErr::Fenced { expected, actual },
    other => LsmErr::Obj(other.to_string().into()),
  }
}
