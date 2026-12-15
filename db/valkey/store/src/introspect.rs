//! Key introspection shared by `OBJECT`, `MEMORY USAGE` and `MEMORY STATS`.
//!
//! Every query starts from the single metadata row of one container, so the
//! cost is one point read plus a bounded sample of external rows for the
//! nested-container estimate. No query materialises a value or walks the
//! whole database.

use core::str::from_utf8;

use anydb_base::tso_physical_ms;
use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{
    KEY_HASH_LEN, KEYSPACE_HEAD_LEN, hash_data_end, hash_data_start, set_data_end,
    set_data_start, set_index_member_end, set_index_start,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  set_inline_decode,
  store::View,
  zset_data_end, zset_data_start, zset_index_end, zset_index_start,
};

/// Fixed `v{tid}{gen}{space}{did}` head shared by every physical user key.
const KEY_HEAD_BYTE: usize = KEYSPACE_HEAD_LEN;
/// Fixed bytes of one physical metadata key before the user key.
const META_KEY_FIXED: usize = KEY_HEAD_BYTE + 1 + KEY_HASH_LEN;
/// Estimated adaptive-frame and fixed-header bytes of one metadata value.
const META_VALUE_OVERHEAD: usize = 32;
/// Estimated per-row key, frame and length overhead of one external row.
const ROW_OVERHEAD: usize = 16;
/// Estimated bytes of one list element or stream entry beyond its payload.
const ELEMENT_OVERHEAD: usize = 16;
/// Upper bound of the rows sampled by one `MEMORY USAGE` query.
pub const MEMORY_SAMPLE_MAX: usize = 64;
/// Default number of nested rows sampled by `MEMORY USAGE`.
pub const MEMORY_SAMPLE_DEFAULT: usize = 5;

/// Encoding and last-write clock of one live container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectInfo {
  /// Client-visible encoding name.
  pub encoding: &'static str,
  /// Physical millisecond clock of the container version.
  pub last_write_ms: u64,
  /// Reference count of the container value.
  pub refcount: u64,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Introspection facts of one live key.
  ///
  /// # Errors
  ///
  /// Forwards a metadata read or decode failure.
  pub async fn object_info(&self, key: &[u8]) -> Result<Option<ObjectInfo>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    let info = ObjectInfo {
      encoding: encoding_name(&meta)?,
      last_write_ms: tso_physical_ms(meta.version),
      // Every container is owned by exactly one key; the engine never shares
      // a value object between keys.
      refcount: 1,
    };
    self.defer_expired(expired_li);
    Ok(Some(info))
  }

  /// Estimated resident bytes of one live key.
  ///
  /// `samples` bounds the nested rows read for an external container. It is
  /// capped by [`MEMORY_SAMPLE_MAX`] and never triggers a full scan.
  ///
  /// # Errors
  ///
  /// Forwards a metadata or sample read failure.
  pub async fn memory_usage(&self, key: &[u8], samples: usize) -> Result<Option<usize>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    let byte = self
      .usage_of(&view, key, &meta, samples.min(MEMORY_SAMPLE_MAX))
      .await?;
    self.defer_expired(expired_li);
    Ok(Some(byte))
  }

  /// Estimates the resident bytes of one container.
  async fn usage_of(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    samples: usize,
  ) -> Result<usize> {
    let mut byte = META_KEY_FIXED
      .saturating_add(key.len())
      .saturating_add(META_VALUE_OVERHEAD)
      .saturating_add(meta.ext_header.len());
    let entry = match meta.kind {
      ValkeyType::String => match meta.encoding_tag() {
        STRING_ENC_INT64 => 8,
        STRING_ENC_INLINE => meta.ext_header.len(),
        STRING_ENC_CHUNKED => chunked_usage(meta.exact_len)?,
        _ => return Err(Error::CorruptMeta),
      },
      ValkeyType::Hash => {
        if meta.encoding_tag() == crate::HASH_ENC_INLINE {
          meta.ext_header.len()
        } else {
          let card = self.cardinality(view, meta).await?;
          self
            .sample_avg(view, &hash_range(self, meta), samples)
            .await?
            .saturating_mul(card)
        }
      }
      ValkeyType::Set => {
        if meta.encoding_tag() == crate::SET_ENC_INLINE {
          meta.ext_header.len()
        } else {
          let card = self.cardinality(view, meta).await?;
          let data = self
            .sample_avg(view, &set_data_range(self, meta), samples)
            .await?;
          let index = self
            .sample_avg(view, &set_index_range(self, meta), samples)
            .await?;
          data.saturating_add(index).saturating_mul(card)
        }
      }
      ValkeyType::ZSet => {
        if meta.encoding_tag() == crate::ZSET_ENC_INLINE {
          meta.ext_header.len()
        } else {
          let card = self.cardinality(view, meta).await?;
          let data = self
            .sample_avg(view, &zset_data_range(self, meta), samples)
            .await?;
          let index = self
            .sample_avg(view, &zset_index_range(self, meta), samples)
            .await?;
          data.saturating_add(index).saturating_mul(card)
        }
      }
      ValkeyType::List => self
        .cardinality(view, meta)
        .await?
        .saturating_mul(ELEMENT_OVERHEAD),
      ValkeyType::Stream => self
        .cardinality(view, meta)
        .await?
        .saturating_mul(ELEMENT_OVERHEAD),
      ValkeyType::Hll => meta.ext_header.len(),
      ValkeyType::Json => match meta.encoding_tag() {
        crate::JSON_ENC_INLINE => meta.ext_header.len(),
        crate::JSON_ENC_CHUNKED => chunked_usage(meta.exact_len)?,
        _ => return Err(Error::CorruptMeta),
      },
    };
    byte = byte.saturating_add(entry);
    Ok(byte)
  }

  /// Element count of one container, resolving a sharded length.
  async fn cardinality(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<usize> {
    let cnt = self.counter_total(view, meta).await?;
    usize::try_from(cnt).map_err(|_| Error::Overflow)
  }

  /// Average physical bytes of the rows sampled in one range.
  async fn sample_avg(
    &self,
    view: &View<'_, B>,
    range: &(Vec<u8>, Vec<u8>),
    samples: usize,
  ) -> Result<usize> {
    if samples == 0 {
      return Ok(ROW_OVERHEAD);
    }
    let limit = u32::try_from(samples).map_err(|_| Error::Overflow)?;
    let pair_li = self.view_scan(view, &range.0, &range.1, limit).await?;
    if pair_li.is_empty() {
      return Ok(ROW_OVERHEAD);
    }
    let total = pair_li.iter().fold(0_usize, |acc, (row_key, row_val)| {
      acc
        .saturating_add(row_key.len())
        .saturating_add(row_val.len())
    });
    Ok(total / pair_li.len())
  }
}

/// Resident bytes of one chunked string-like value.
fn chunked_usage(exact_len: i64) -> Result<usize> {
  let len = usize::try_from(exact_len).map_err(|_| Error::CorruptMeta)?;
  let chunks = len.div_ceil(crate::STRING_CHUNK_BYTES).max(1);
  Ok(len.saturating_add(chunks.saturating_mul(ROW_OVERHEAD + KEY_HEAD_BYTE + 13)))
}

/// Client-visible encoding name of one live container.
fn encoding_name(meta: &ValkeyMeta) -> Result<&'static str> {
  Ok(match meta.kind {
    ValkeyType::String => match meta.encoding_tag() {
      STRING_ENC_INLINE => "embstr",
      STRING_ENC_INT64 => "int",
      STRING_ENC_CHUNKED => "raw",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Hash => match meta.encoding_tag() {
      crate::HASH_ENC_INLINE => "listpack",
      crate::HASH_ENC_EXTERNAL => "hashtable",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Set => match meta.encoding_tag() {
      crate::SET_ENC_INLINE => {
        if inline_is_intset(&meta.ext_header)? {
          "intset"
        } else {
          "listpack"
        }
      }
      crate::SET_ENC_EXTERNAL => "hashtable",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::ZSet => match meta.encoding_tag() {
      crate::ZSET_ENC_INLINE => "listpack",
      crate::ZSET_ENC_EXTERNAL => "skiplist",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::List => match meta.encoding_tag() {
      crate::LIST_ENC_INLINE => "listpack",
      crate::LIST_ENC_CHUNKED | crate::LIST_ENC_AUTOID => "quicklist",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Stream => "stream",
    ValkeyType::Hll => match meta.encoding_tag() {
      crate::HLL_ENC_SPARSE | crate::HLL_ENC_DENSE => "raw",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Json => match meta.encoding_tag() {
      crate::JSON_ENC_INLINE | crate::JSON_ENC_CHUNKED => "json",
      _ => return Err(Error::CorruptMeta),
    },
  })
}

/// Whether every member of an inline set is a canonical decimal integer.
fn inline_is_intset(raw: &[u8]) -> Result<bool> {
  let member_li = set_inline_decode(raw)?;
  if member_li.is_empty() {
    return Ok(false);
  }
  Ok(member_li.iter().all(|member| is_canonical_i64(member)))
}

/// Whether one raw member is the canonical text of a signed 64-bit integer.
fn is_canonical_i64(raw: &[u8]) -> bool {
  let Ok(text) = from_utf8(raw) else {
    return false;
  };
  match text.parse::<i64>() {
    Ok(value) => value.to_string() == text,
    Err(_) => false,
  }
}

/// Physical data-row range of one external hash.
fn hash_range<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  meta: &ValkeyMeta,
) -> (Vec<u8>, Vec<u8>) {
  (
    hash_data_start(store.tenant_id, store.phys_db.get(), meta.version),
    hash_data_end(store.tenant_id, store.phys_db.get(), meta.version),
  )
}

/// Physical data-row range of one external set.
fn set_data_range<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  meta: &ValkeyMeta,
) -> (Vec<u8>, Vec<u8>) {
  (
    set_data_start(store.tenant_id, store.phys_db.get(), meta.version),
    set_data_end(store.tenant_id, store.phys_db.get(), meta.version),
  )
}

/// Physical sampling-index range of one external set.
fn set_index_range<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  meta: &ValkeyMeta,
) -> (Vec<u8>, Vec<u8>) {
  (
    set_index_start(store.tenant_id, store.phys_db.get(), meta.version),
    set_index_member_end(store.tenant_id, store.phys_db.get(), meta.version),
  )
}

/// Physical data-row range of one external sorted set.
fn zset_data_range<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  meta: &ValkeyMeta,
) -> (Vec<u8>, Vec<u8>) {
  (
    zset_data_start(store.tenant_id, store.phys_db.get(), meta.version),
    zset_data_end(store.tenant_id, store.phys_db.get(), meta.version),
  )
}

/// Physical score-index range of one external sorted set.
fn zset_index_range<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  meta: &ValkeyMeta,
) -> (Vec<u8>, Vec<u8>) {
  (
    zset_index_start(store.tenant_id, store.phys_db.get(), meta.version),
    zset_index_end(store.tenant_id, store.phys_db.get(), meta.version),
  )
}
