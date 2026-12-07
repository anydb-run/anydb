//! Physical access to sparse bitmap metadata and chunk rows.
//!
//! Read-only commands share one snapshot. Every mutation reads the metadata
//! inside its optimistic transaction, so a concurrent writer of the same
//! bitmap forces a prewrite conflict instead of a lost update. Only non-zero
//! chunks are stored; clearing the last set bit deletes the chunk row.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::{
    BITMAP_CHUNK_BYTES, BITMAP_ENC_EXTERNAL, BITMAP_SWEEP_PAGE, bitmap_chunk_index,
    bitmap_chunk_key, bitmap_chunk_zero, bitmap_data_prefix, bitmap_data_range, bitmap_is_external,
  },
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads the metadata of one bitmap and purges an expired container.
  pub(crate) async fn bitmap_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta = self.bitmap_load_dst_view(view, key, mutation_li).await?;
    if let Some(meta) = &meta {
      if meta.kind != ValkeyType::Bitmap {
        return Err(Error::WrongType);
      }
      if !bitmap_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok(meta)
  }

  /// Loads one destination container without a type check.
  pub(crate) async fn bitmap_load_dst_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    Ok(meta_li.pop().flatten())
  }

  /// Reads one chunk row and validates its fixed size.
  pub(crate) async fn bitmap_chunk_get(
    &self,
    view: &View<'_, B>,
    version: u64,
    chunk: u32,
  ) -> Result<Option<Vec<u8>>> {
    let key = bitmap_chunk_key(self.tenant_id, self.db_id, version, chunk);
    let value = self.view_get_li(view, vec![key]).await?.pop().flatten();
    match value {
      Some(raw) => {
        if raw.len() != BITMAP_CHUNK_BYTES {
          return Err(Error::CorruptBitmap);
        }
        Ok(Some(raw))
      }
      None => Ok(None),
    }
  }

  /// Reads every stored chunk of one bitmap version.
  pub(crate) async fn bitmap_chunk_map(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<HashMap<u32, Vec<u8>>> {
    let (begin, end) = bitmap_data_range(self.tenant_id, self.db_id, version);
    let prefix = bitmap_data_prefix(self.tenant_id, self.db_id, version);
    let mut cursor = begin;
    let mut out = HashMap::with_capacity(BITMAP_SWEEP_PAGE as usize);
    loop {
      let pair_li = self
        .view_scan(view, &cursor, &end, BITMAP_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, value) in pair_li {
        if value.len() != BITMAP_CHUNK_BYTES {
          return Err(Error::CorruptBitmap);
        }
        let chunk = bitmap_chunk_index(&prefix, &key)?;
        out.insert(chunk, value);
        cursor = key;
        cursor.push(0);
      }
      if page_len < BITMAP_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Appends the put or delete mutation of one chunk row.
  pub(crate) fn bitmap_push_chunk(
    &self,
    version: u64,
    chunk: u32,
    value: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = bitmap_chunk_key(self.tenant_id, self.db_id, version, chunk);
    if bitmap_chunk_zero(value) {
      mutation_li.push(MutationEntry::delete(&key));
    } else {
      mutation_li.push(MutationEntry::put(&key, value));
    }
  }

  /// Writes one bitmap metadata row with a logical byte length.
  pub(crate) fn bitmap_push_meta(
    &self,
    key: &[u8],
    version: u64,
    len: usize,
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta = ValkeyMeta {
      kind: ValkeyType::Bitmap,
      version,
      expire_at_ms,
      encoding: BITMAP_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(len).map_err(|_| Error::TooLarge)?,
      ext_header: Vec::new(),
    };
    self.push_meta(key, &meta, mutation_li)
  }
}
