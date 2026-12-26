//! Object storage key helpers and error mapping for shard-scoped LSM engines.

use anydb_kv_format::{FormatErr, SstFilterRef, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockKey, BlockKind, BlockLoader, CacheErr, CacheResult};
use anydb_spi_obj::{ListCursor, ObjErr, ObjKey, ObjStore, RangeSpec};
use hio_buf::AlignedBuf;

use crate::error::{LsmErr, LsmResult};

/// Page size used when replaying sealed WAL segments via [`anydb_spi_obj::ObjStore`].
pub const WAL_LIST_PAGE_SIZE: usize = 64;

/// Formats the canonical object key for a shard's authoritative Manifest checkpoint.
pub(crate) fn manifest_key(shard_id: u64) -> LsmResult<ObjKey> {
  parse_key(&anydb_kv_format::shard_manifest_key(shard_id))
}

/// Formats the lexicographical prefix covering incremental Manifest edits of `shard_id`.
pub(crate) fn manifest_edit_prefix(shard_id: u64) -> String {
  anydb_kv_format::manifest_edit_prefix(shard_id)
}

/// Formats the immutable incremental Manifest edit key string for `edit_seq`.
pub(crate) fn manifest_edit_key_str(shard_id: u64, edit_seq: u64) -> String {
  anydb_kv_format::manifest_edit_key(shard_id, edit_seq)
}

/// Formats and validates the immutable incremental Manifest edit key for `edit_seq`.
pub(crate) fn manifest_edit_key(shard_id: u64, edit_seq: u64) -> LsmResult<ObjKey> {
  parse_key(&manifest_edit_key_str(shard_id, edit_seq))
}

/// Extracts the numeric edit sequence from a `manifest.edit/{seq:020}` key.
pub(crate) fn parse_manifest_edit_seq(prefix: &str, key: &str) -> Option<u64> {
  anydb_kv_format::parse_manifest_edit_seq(prefix, key).ok()
}

/// Formats the object key string for one immutable SST generation.
pub(crate) fn sst_key_str(shard_id: u64, sst_id: u64) -> String {
  anydb_kv_format::shard_sst_key(shard_id, sst_id)
}

/// Derives and parses the immutable SST object key from `(shard_id, meta)`.
pub(crate) fn sst_obj_key(shard_id: u64, meta: &SstMeta) -> LsmResult<ObjKey> {
  parse_key(&meta.sst_obj_key(shard_id))
}

/// Formats the lexicographical key prefix for all sealed WAL segments of `shard_id`.
pub(crate) fn wal_prefix(shard_id: u64) -> String {
  anydb_kv_format::wal_prefix(shard_id)
}

/// Formats the sealed WAL segment key starting at `first_seq`.
pub fn wal_key_str(shard_id: u64, first_seq: u64) -> String {
  anydb_kv_format::wal_key(shard_id, first_seq)
}

/// Parses the sealed WAL segment key starting at `first_seq`.
pub(crate) fn wal_key(shard_id: u64, first_seq: u64) -> LsmResult<ObjKey> {
  parse_key(&wal_key_str(shard_id, first_seq))
}

/// Formats the explicit unsealed WAL tail key starting at `first_seq`.
pub fn wal_tail_key_str(shard_id: u64, first_seq: u64) -> String {
  anydb_kv_format::wal_tail_key(shard_id, first_seq)
}

/// Parses the explicit unsealed WAL tail key starting at `first_seq`.
pub(crate) fn wal_tail_key(shard_id: u64, first_seq: u64) -> LsmResult<ObjKey> {
  parse_key(&wal_tail_key_str(shard_id, first_seq))
}

/// Extracts the exact 20-digit starting sequence number from a sealed WAL object key.
pub(crate) fn parse_wal_seq(prefix: &str, key: &str) -> LsmResult<u64> {
  anydb_kv_format::parse_wal_seq(prefix, key).map_err(LsmErr::Format)
}

/// Advances bounded `list_page` pagination strictly when `truncated == true`.
pub(crate) fn next_list_cursor(
  truncated: bool,
  next_cursor: Option<ListCursor>,
  prefix: &str,
) -> LsmResult<Option<ListCursor>> {
  if !truncated {
    return Ok(None);
  }
  match next_cursor {
    Some(next) => Ok(Some(next)),
    None => Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!("truncated list_page missing next_cursor for prefix {prefix}").into(),
    ))),
  }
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

/// Origin block loader fetching SST byte ranges from [`ObjStore`] into [`AlignedBuf`].
pub(crate) struct ObjBlockLoader<'a, O> {
  obj: &'a O,
  obj_key: &'a ObjKey,
}

impl<'a, O> ObjBlockLoader<'a, O> {
  /// Creates an origin block loader bound to `obj` and `obj_key`.
  #[inline]
  pub(crate) const fn new(obj: &'a O, obj_key: &'a ObjKey) -> Self {
    Self { obj, obj_key }
  }
}

impl<O: ObjStore> BlockLoader for ObjBlockLoader<'_, O> {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    let range = RangeSpec {
      off: key.block_off,
      len: key.block_len,
    };
    let bytes = self
      .obj
      .range_read(self.obj_key, range)
      .await
      .map_err(|e| CacheErr::OriginUnavailable(e.to_string().into()))?;
    if bytes.len() != key.block_len as usize {
      return Err(CacheErr::OriginUnavailable(
        format!(
          "short SST block read for {}: expected {}, got {}",
          self.obj_key,
          key.block_len,
          bytes.len()
        )
        .into(),
      ));
    }
    if key.kind == BlockKind::Filter {
      SstFilterRef::decode(&bytes).map_err(|_| CacheErr::CorruptChecksum)?;
    } else if key.kind == BlockKind::Index {
      SstIndexRef::decode_checked(&bytes).map_err(|_| CacheErr::CorruptChecksum)?;
    }
    Ok(AlignedBuf::from_slice(&bytes))
  }
}
