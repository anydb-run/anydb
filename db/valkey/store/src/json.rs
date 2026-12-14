//! JSON document storage over inline metadata bytes and 64 KiB chunk rows.
//!
//! A document up to [`JSON_INLINE_MAX_BYTES`] lives inside
//! `ValkeyMeta::ext_header`, so a read costs one metadata `Get`. Larger
//! documents are split into ordered `SubTag::Data` chunk rows under a fresh
//! container version; the previous version is handed to lazy GC. Reads and
//! writes happen inside one optimistic transaction, so concurrent editors of
//! the same document force a prewrite conflict instead of losing an update.

use core::{future::Future, result::Result as CoreResult};

use anydb_base::JsonbDoc;
use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{STRING_CHUNK_BYTES, STRING_MAX_BYTES, chunk_key},
  meta::encode_meta,
  store::View,
  store_ctx::VersionSeq,
};

/// Encoding tag of an inline JSON document.
pub const JSON_ENC_INLINE: u8 = 0;
/// Encoding tag of a chunked JSON document.
pub const JSON_ENC_CHUNKED: u8 = 1;
/// Largest document stored inline in the metadata row.
pub const JSON_INLINE_MAX_BYTES: usize = STRING_CHUNK_BYTES;

/// Result of one atomic document edit.
///
/// `doc` is the next state: `Some` stores the document, `None` deletes the key.
/// `value` is the command reply produced while the transaction was open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonEdit<T> {
  /// Next document state; `None` deletes the key.
  pub doc: Option<JsonbDoc>,
  /// Reply value returned to the caller.
  pub value: T,
}

/// Atomic read-modify-write access to stored JSON documents.
///
/// Implementations must isolate one edit from concurrent writers. The closure
/// runs with the current document loaded and returns the next state together
/// with an owned reply, so no document bytes escape the transaction.
pub trait JsonBlobStore {
  /// Edits one document inside a single transaction.
  fn json_edit<T, E, F>(
    &self,
    key: &[u8],
    edit: F,
  ) -> impl Future<Output = CoreResult<JsonEdit<T>, E>>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<Error>;

  /// Edits several documents inside a single transaction.
  ///
  /// `key_li` must already be deduplicated by the caller. The closure receives
  /// one slot per key and returns the next state of every slot plus one reply.
  fn json_edit_many<T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    edit: F,
  ) -> impl Future<Output = CoreResult<T, E>>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<Error>;

  /// Loads one document; a missing key yields `None`.
  fn json_load(&self, key: &[u8]) -> impl Future<Output = Result<Option<JsonbDoc>>>;

  /// Loads several documents; missing and non-JSON keys yield `None`.
  fn json_load_many(
    &self,
    key_li: &[Vec<u8>],
  ) -> impl Future<Output = Result<Vec<Option<JsonbDoc>>>>;
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Decodes the document carried by one metadata row and its chunks.
  async fn json_doc_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<JsonbDoc> {
    if meta.kind != ValkeyType::Json {
      return Err(Error::WrongType);
    }
    let raw = self.read_value_view(view, meta).await?;
    JsonbDoc::from_vec(raw).ok_or(Error::CorruptChunk)
  }

  /// Builds the metadata and chunk mutations of one JSON document write.
  async fn push_json_write(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    doc: &JsonbDoc,
    version: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let bytes = doc.as_bytes();
    if bytes.len() > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    let inline = bytes.len() <= self.inline_max_byte();
    let meta = ValkeyMeta {
      kind: ValkeyType::Json,
      version,
      expire_at_ms: old.map_or(0, |meta| meta.expire_at_ms),
      encoding: if inline {
        JSON_ENC_INLINE
      } else {
        JSON_ENC_CHUNKED
      },
      len_mode: 0,
      exact_len: i64::try_from(bytes.len()).map_err(|_| Error::TooLarge)?,
      ext_header: if inline { bytes.to_vec() } else { Vec::new() },
    };
    mutation_li.push(MutationEntry::put(
      &self.meta_key_of(key),
      &encode_meta(&meta)?,
    ));
    if !inline {
      for (idx, chunk) in bytes.chunks(STRING_CHUNK_BYTES).enumerate() {
        let idx = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
        let chunk_key = chunk_key(self.tenant_id, self.phys_db.get(), version, idx);
        mutation_li.push(MutationEntry::put(&chunk_key, chunk));
      }
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li).await?;
    }
    Ok(version)
  }

  /// Edits one document and runs `hook` in the same transaction.
  pub async fn json_edit_with_hook<H, T, E, F>(
    &self,
    key: &[u8],
    hook: &H,
    edit: F,
  ) -> CoreResult<JsonEdit<T>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let old_meta = meta_li.pop().flatten();
    let old_doc = match &old_meta {
      Some(meta) => Some(self.json_doc_view(&view, meta).await?),
      None => None,
    };
    let JsonEdit { doc: next, value } = edit(old_doc.as_ref())?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let unchanged = matches!(
      (&old_doc, &next),
      (Some(old), Some(new)) if old.as_bytes() == new.as_bytes()
    );
    if !unchanged {
      match &next {
        Some(doc) => {
          let version = self.next_version(&txn, old_meta.as_ref()).await?;
          self
            .push_json_write(key, old_meta.as_ref(), doc, version, &mut mutation_li)
            .await?;
        }
        None => {
          if let Some(meta) = &old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
        }
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await
      .map_err(E::from)?;
    Ok(JsonEdit { doc: next, value })
  }

  /// Edits several documents and runs `hook` in the same transaction.
  pub async fn json_edit_many_with_hook<H, T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    hook: &H,
    edit: F,
  ) -> CoreResult<T, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut doc_li = Vec::with_capacity(meta_li.len());
    for meta in &meta_li {
      match meta {
        Some(meta) => doc_li.push(Some(self.json_doc_view(&view, meta).await?)),
        None => doc_li.push(None),
      }
    }
    let (next_li, value) = edit(&doc_li)?;
    if next_li.len() != key_li.len() {
      return Err(Error::BadOption.into());
    }
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    for ((key, old_meta), (old_doc, next)) in key_li
      .iter()
      .zip(meta_li.iter())
      .zip(doc_li.iter().zip(next_li.iter()))
    {
      let unchanged =
        matches!((old_doc, next), (Some(old), Some(new)) if old.as_bytes() == new.as_bytes());
      if unchanged {
        continue;
      }
      match next {
        Some(doc) => {
          // The first written document reuses the transaction start timestamp;
          // later documents get their own globally unique version.
          let version = self
            .next_version_from_txn(&mut alloc, old_meta.as_ref())
            .await?;
          self
            .push_json_write(key, old_meta.as_ref(), doc, version, &mut mutation_li)
            .await?;
        }
        None => {
          if let Some(meta) = old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
        }
      }
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await
      .map_err(E::from)?;
    Ok(value)
  }
}

impl<B: KvClient + 'static> JsonBlobStore for ValkeyStore<B> {
  async fn json_edit<T, E, F>(&self, key: &[u8], edit: F) -> CoreResult<JsonEdit<T>, E>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<Error>,
  {
    self.json_edit_with_hook(key, &NoHook, edit).await
  }

  async fn json_edit_many<T, E, F>(&self, key_li: &[Vec<u8>], edit: F) -> CoreResult<T, E>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<Error>,
  {
    self.json_edit_many_with_hook(key_li, &NoHook, edit).await
  }

  async fn json_load(&self, key: &[u8]) -> Result<Option<JsonbDoc>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    if meta.kind != ValkeyType::Json {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let doc = self.json_doc_view(&view, &meta).await;
    self.defer_expired(expired_li);
    Ok(Some(doc?))
  }

  async fn json_load_many(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<JsonbDoc>>> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in &meta_li {
      match meta {
        Some(meta) if meta.kind == ValkeyType::Json => {
          out.push(Some(self.json_doc_view(&view, meta).await?));
        }
        _ => out.push(None),
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }
}
