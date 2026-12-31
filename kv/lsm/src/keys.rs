//! Object storage key helpers and error mapping for shard-scoped LSM engines.

use core::{cell::RefCell, cmp::Ordering};
use std::rc::Rc;

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, SstFilterRef, SstIndexRef, SstMeta, peek_block_codec,
};
use anydb_spi_cache::{BlockKey, BlockKind, BlockLoader, CacheErr, CachePayload, CacheResult};
use anydb_spi_obj::{ListPage, ListPageReq, ObjErr, ObjKey, ObjStore, RangeSpec};
use arena_btree::KeyCmp;

use crate::error::{LsmErr, LsmResult};
pub(crate) use crate::read_session::SstReadSession;

/// Page size used when replaying sealed WAL segments via [`anydb_spi_obj::ObjStore`].
pub const WAL_LIST_PAGE_SIZE: usize = 64;

/// Compares internal keys according to `domain` (`user_key` first + 13B suffix for `UserKeyPrefix`).
#[inline]
pub(crate) fn compare_domain_keys(domain: FilterKeyDomain, a: &[u8], b: &[u8]) -> Ordering {
  domain.cmp_keys(a, b)
}

/// Total key ordering matching one shard filter key domain for the arena-backed MemTable.
///
/// `FullKey` is raw lexicographical byte order, so leaf LCP compression stays enabled. The
/// `UserKeyPrefix` split order is not raw byte order and therefore disables the LCP shortcut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DomainKeyCmp(FilterKeyDomain);

impl DomainKeyCmp {
  /// Creates a comparator reproducing the ordering implied by `domain`.
  #[inline]
  pub(crate) const fn new(domain: FilterKeyDomain) -> Self {
    Self(domain)
  }
}

impl KeyCmp for DomainKeyCmp {
  #[inline]
  fn use_lcp(&self) -> bool {
    self.0 == FilterKeyDomain::FullKey
  }

  #[inline]
  fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Ordering {
    self.0.cmp_keys(a, b)
  }
}

/// Returns the smaller key under `domain` ordering.
#[inline]
pub(crate) fn domain_min<'a>(domain: FilterKeyDomain, a: &'a [u8], b: &'a [u8]) -> &'a [u8] {
  if compare_domain_keys(domain, a, b) == Ordering::Greater {
    b
  } else {
    a
  }
}

/// Returns the larger key under `domain` ordering.
#[inline]
pub(crate) fn domain_max<'a>(domain: FilterKeyDomain, a: &'a [u8], b: &'a [u8]) -> &'a [u8] {
  if compare_domain_keys(domain, a, b) == Ordering::Less {
    b
  } else {
    a
  }
}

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

/// Extracts the exact 20-digit starting sequence number from a sealed WAL object key.
pub(crate) fn parse_wal_seq(prefix: &str, key: &str) -> LsmResult<u64> {
  anydb_kv_format::parse_wal_seq(prefix, key).map_err(LsmErr::Format)
}

/// Validate the entire page before consuming entries or issuing deletes.
/// A final page may include a redundant cursor, which must never be followed.
pub(crate) async fn checked_list_page(
  obj: &impl ObjStore,
  req: &ListPageReq,
) -> LsmResult<ListPage> {
  let mut page = obj.list_page(req).await.map_err(map_obj_err)?;
  if !page.valid_for(req) {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!(
        "invalid list_page order or cursor for prefix {}",
        req.prefix
      )
      .into(),
    )));
  }
  if !page.truncated {
    page.next_cursor = None;
  }
  Ok(page)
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

/// Origin block loader fetching SST byte ranges from [`ObjStore`].
pub(crate) struct ObjBlockLoader<'a, O> {
  obj: &'a O,
  obj_key: &'a ObjKey,
  session: Option<&'a SstReadSession<'a, O>>,
  raw_err: Option<&'a RefCell<Option<LsmErr>>>,
}

impl<'a, O> ObjBlockLoader<'a, O> {
  /// Creates an origin block loader reusing an [`SstReadSession`] when present and recording
  /// structured format failures into `raw_err` for its caller.
  #[inline]
  pub(crate) const fn with_session_err(
    obj: &'a O,
    obj_key: &'a ObjKey,
    session: Option<&'a SstReadSession<'a, O>>,
    raw_err: Option<&'a RefCell<Option<LsmErr>>>,
  ) -> Self {
    Self {
      obj,
      obj_key,
      session,
      raw_err,
    }
  }
}

impl<O: ObjStore> ObjBlockLoader<'_, O> {
  async fn load_vec(&self, key: BlockKey) -> CacheResult<Vec<u8>> {
    let range = RangeSpec {
      off: key.block_off,
      len: key.block_len,
    };
    let read_res = match self.session {
      Some(sess) => sess.range_read(range).await,
      None => self.obj.range_read(self.obj_key, range).await,
    };
    let bytes = read_res.map_err(|e| CacheErr::OriginUnavailable(e.to_string().into()))?;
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
    } else if key.kind == BlockKind::Data
      && let Err(fmt_err) = peek_block_codec(&bytes)
    {
      // Corrupt data blocks must never be admitted to the cache tier.
      if let Some(cell) = self.raw_err {
        *cell.borrow_mut() = Some(LsmErr::Format(fmt_err));
      }
      return Err(CacheErr::CorruptChecksum);
    }
    Ok(bytes)
  }
}

impl<O: ObjStore> BlockLoader for ObjBlockLoader<'_, O> {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    let bytes = self.load_vec(key).await?;
    Ok(CachePayload::Slice(Rc::<[u8]>::from(bytes)))
  }
}
