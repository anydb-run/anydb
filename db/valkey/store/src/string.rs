//! Valkey String commands over inline metadata and 64 KiB chunk rows.
//!
//! A value up to the configured inline bound lives inside
//! `ValkeyMeta::ext_header`, so `GET` costs one metadata `Get`. Canonical
//! integers take the `STRING_ENC_INT64` fast path and stay 8 bytes wide in the
//! metadata row. Larger values are written as ordered `SubTag::Data` chunk
//! rows; `APPEND` and `SETRANGE` rewrite only the chunks they touch. Every
//! mutation reads and writes in one optimistic transaction so a concurrent
//! writer forces a conflict.

use core::result::Result as CoreResult;

use anydb_kv::KvClient;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{KeyValue, STRING_CHUNK_BYTES, STRING_MAX_BYTES, chunk_key},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INT64},
  number::{format_float, normalize_zero, parse_f64, parse_i64},
  store::{View, WriteOpt, int64_value, pair_last_index_li},
  store_ctx::VersionSeq,
  string_chunk::{SpanWrite, write_span},
};

/// Expiry form accepted by `SET`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expire {
  /// Relative seconds.
  Ex(u64),
  /// Relative milliseconds.
  Px(u64),
  /// Absolute Unix seconds.
  ExAt(u64),
  /// Absolute Unix milliseconds.
  PxAt(u64),
}

impl Expire {
  /// Converts this form into an absolute Unix-millisecond deadline.
  ///
  /// Relative zero TTLs are rejected like `SET ... EX 0` / `PX 0` in Valkey.
  /// Absolute zero deadlines remain valid and expire the key immediately.
  pub fn deadline(self, now_ms: u64) -> Result<u64> {
    let deadline = match self {
      Self::Ex(0) | Self::Px(0) => return Err(Error::BadOption),
      Self::Ex(sec) => sec
        .checked_mul(1000)
        .and_then(|delta| now_ms.checked_add(delta)),
      Self::Px(ms) => now_ms.checked_add(ms),
      Self::ExAt(sec) => sec.checked_mul(1000),
      Self::PxAt(ms) => Some(ms),
    };
    deadline.ok_or(Error::Overflow)
  }
}

/// Expiry form accepted by `GETEX`.
///
/// Every expiry form carries a signed value so a non-positive argument is
/// rejected as a protocol error instead of silently deleting the key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GetExOpt {
  /// Leave the current TTL untouched.
  #[default]
  Keep,
  /// Remove the TTL.
  Persist,
  /// Relative seconds.
  Ex(i64),
  /// Relative milliseconds.
  Px(i64),
  /// Absolute Unix seconds.
  ExAt(i64),
  /// Absolute Unix milliseconds.
  PxAt(i64),
}

impl GetExOpt {
  /// Absolute deadline of this option, or `None` when the TTL stays untouched.
  fn deadline(self, now_ms: u64) -> Result<Option<u64>> {
    let deadline = match self {
      Self::Keep => return Ok(None),
      Self::Persist => return Ok(Some(0)),
      Self::Ex(raw) => now_ms.checked_add(positive_delta(raw, 1_000)?),
      Self::Px(raw) => now_ms.checked_add(positive_delta(raw, 1)?),
      Self::ExAt(raw) => Some(positive_delta(raw, 1_000)?),
      Self::PxAt(raw) => Some(positive_delta(raw, 1)?),
    };
    deadline.ok_or(Error::Overflow).map(Some)
  }
}

/// Converts one strictly positive TTL argument into milliseconds.
fn positive_delta(raw: i64, unit_ms: u64) -> Result<u64> {
  if raw <= 0 {
    return Err(Error::BadOption);
  }
  u64::try_from(raw)
    .map_err(|_| Error::Overflow)?
    .checked_mul(unit_ms)
    .ok_or(Error::Overflow)
}

/// Options of one `SET`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetCfg {
  /// Expiry attached to the new value.
  pub expire: Option<Expire>,
  /// Only apply when the key does not exist.
  pub nx: bool,
  /// Only apply when the key already exists.
  pub xx: bool,
  /// Keep the existing TTL.
  pub keep_ttl: bool,
  /// Return the previous value.
  pub get: bool,
}

/// Result of one `SET`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetOutcome {
  /// Whether the write was applied.
  pub applied: bool,
  /// Previous value when `GET` was requested.
  pub old: Option<Vec<u8>>,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `GET`: reads one string value.
  pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let view = self.point_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let value = self.read_value_view(&view, &meta).await;
    self.defer_expired(expired_li);
    Ok(Some(value?))
  }

  /// `GETDEL`: reads and deletes one string in a single transaction.
  ///
  /// A missing key returns `None` without a write. A non-string container is a
  /// `WRONGTYPE` failure and stays untouched.
  pub async fn get_del(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType);
    }
    let value = self.read_value_view(&view, &meta).await?;
    self.push_drop(key, &meta, &mut mutation_li).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(Some(value))
  }

  /// `GETEX`: reads one string and applies an optional TTL change atomically.
  ///
  /// Every `EX`/`PX`/`EXAT`/`PXAT` argument must be strictly positive; a
  /// non-positive value is a protocol error and never deletes the key. An
  /// absolute deadline already in the past expires the key after returning
  /// its value, matching the Valkey semantics.
  pub async fn get_ex(&self, key: &[u8], expire: GetExOpt) -> Result<Option<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = expire.deadline(now)?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType);
    }
    let value = self.read_value_view(&view, &meta).await?;
    if let Some(deadline) = deadline {
      if deadline != 0 && deadline <= now {
        self.push_drop(key, &meta, &mut mutation_li).await?;
      } else {
        meta.expire_at_ms = deadline;
        self.push_meta(key, &meta, &mut mutation_li)?;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(Some(value))
  }

  /// `SET`: writes one string value with optional expiry and existence guards.
  pub async fn set(&self, key: &[u8], value: &[u8], cfg: SetCfg) -> Result<SetOutcome> {
    self.set_with_hook(key, value, cfg, &NoHook).await
  }

  /// `SET` with a secondary-index hook running in the same transaction.
  pub async fn set_with_hook<H, E>(
    &self,
    key: &[u8],
    value: &[u8],
    cfg: SetCfg,
    hook: &H,
  ) -> CoreResult<SetOutcome, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if cfg.nx && cfg.xx {
      return Err(Error::BadOption.into());
    }
    if cfg.keep_ttl && cfg.expire.is_some() {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let old_value = match (&old_meta, cfg.get) {
      (Some(meta), true) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType.into());
        }
        Some(self.read_value_view(&view, meta).await?)
      }
      _ => None,
    };
    let exists = old_meta.is_some();
    let now = self.now_ms(&view);
    let deadline = match cfg.expire {
      Some(expire) => Some(expire.deadline(now)?),
      None => None,
    };
    if (cfg.nx && exists) || (cfg.xx && !exists) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(SetOutcome {
        applied: false,
        old: old_value,
      });
    }
    if deadline.is_some_and(|deadline| deadline <= now) {
      if let Some(meta) = &old_meta {
        self.push_drop(key, meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(SetOutcome {
        applied: true,
        old: old_value,
      });
    }
    let expire_at_ms = if cfg.keep_ttl {
      old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms)
    } else {
      deadline.unwrap_or(0)
    };
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        value,
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(SetOutcome {
      applied: true,
      old: old_value,
    })
  }

  /// `MGET`: reads several string values in one metadata and chunk batch.
  ///
  /// Non-string keys yield `None`. Every external chunk of every key is fetched
  /// through one `batch_get`, so `MGET` costs one round trip regardless of the
  /// number of keys or chunks.
  pub async fn mget(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out: Vec<Option<Vec<u8>>> = vec![None; meta_li.len()];
    let mut chunk_key_li = Vec::new();
    let mut plan_li = Vec::new();
    for (idx, meta) in meta_li.iter().enumerate() {
      let Some(meta) = meta else {
        continue;
      };
      if meta.kind != ValkeyType::String {
        continue;
      }
      match meta.encoding_tag() {
        STRING_ENC_CHUNKED => {
          let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
          // The chunk count is derived from `exact_len` only. A single-chunk
          // value stays valid so a write made with a smaller inline budget is
          // readable after the budget is raised.
          if len == 0 {
            return Err(Error::CorruptMeta);
          }
          let total = len.div_ceil(STRING_CHUNK_BYTES);
          let start = chunk_key_li.len();
          for chunk_idx in 0..total {
            let idx = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
            chunk_key_li.push(chunk_key(
              self.tenant_id,
              self.phys_db.get(),
              meta.version,
              idx,
            ));
          }
          plan_li.push((idx, start, total, len));
        }
        _ => out[idx] = Some(self.read_value_view(&view, meta).await?),
      }
    }
    if !chunk_key_li.is_empty() {
      let value_li = self.view_get_li(&view, chunk_key_li).await?;
      for (out_idx, start, total, len) in plan_li {
        let mut value = Vec::with_capacity(len);
        for chunk_idx in 0..total {
          let expected = if chunk_idx + 1 == total {
            len - chunk_idx * STRING_CHUNK_BYTES
          } else {
            STRING_CHUNK_BYTES
          };
          match value_li
            .get(start + chunk_idx)
            .and_then(|slot| slot.as_ref())
          {
            Some(raw) => {
              if raw.len() != expected {
                return Err(Error::CorruptChunk);
              }
              value.extend_from_slice(raw);
            }
            None => value.resize(value.len() + expected, 0),
          }
        }
        out[out_idx] = Some(value);
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `MSET`: writes every pair atomically with no TTL.
  pub async fn mset(&self, pair_li: &[KeyValue]) -> Result<()> {
    self.mset_with_hook(pair_li, &NoHook).await
  }

  /// `MSET` with a secondary-index hook running in the same transaction.
  pub async fn mset_with_hook<H, E>(&self, pair_li: &[KeyValue], hook: &H) -> CoreResult<(), E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let idx_li = pair_last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    for (idx, old) in idx_li.iter().zip(meta_li.iter()) {
      let (key, value) = &pair_li[*idx];
      // The first pair reuses the transaction start timestamp; later pairs get
      // their own globally unique version.
      let version = self.next_version_from_txn(&mut alloc, old.as_ref()).await?;
      self
        .push_write(
          key,
          old.as_ref(),
          value,
          WriteOpt {
            version,
            expire_at_ms: 0,
          },
          &mut mutation_li,
        )
        .await?;
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await
      .map_err(E::from)
  }

  /// `MSETNX`: writes every pair only when none of the keys exists.
  pub async fn msetnx(&self, pair_li: &[KeyValue]) -> Result<bool> {
    self.msetnx_with_hook(pair_li, &NoHook).await
  }

  /// `MSETNX` with a secondary-index hook running in the same transaction.
  pub async fn msetnx_with_hook<H, E>(&self, pair_li: &[KeyValue], hook: &H) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if pair_li.is_empty() {
      return Ok(true);
    }
    let idx_li = pair_last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    if meta_li.iter().any(Option::is_some) {
      let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      self
        .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
        .await?;
      return Ok(false);
    }
    for idx in idx_li {
      let (key, value) = &pair_li[idx];
      let version = self.next_version_from_txn(&mut alloc, None).await?;
      self
        .push_write(
          key,
          None,
          value,
          WriteOpt {
            version,
            expire_at_ms: 0,
          },
          &mut mutation_li,
        )
        .await?;
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await?;
    Ok(true)
  }

  /// `INCR`: increments one integer value by one.
  pub async fn incr(&self, key: &[u8]) -> Result<i64> {
    self.incr_by(key, 1).await
  }

  /// `DECR`: decrements one integer value by one.
  pub async fn decr(&self, key: &[u8]) -> Result<i64> {
    self.incr_by(key, -1).await
  }

  /// `INCRBY`: adds a signed delta to one integer value.
  pub async fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let current = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType);
        }
        self.read_int64(&view, meta).await?
      }
      None => 0,
    };
    let next = current.checked_add(delta).ok_or(Error::Overflow)?;
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let text = next.to_string();
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(next)
  }

  /// `DECRBY`: subtracts a signed delta from one integer value.
  pub async fn decr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
    self
      .incr_by(key, delta.checked_neg().ok_or(Error::Overflow)?)
      .await
  }

  /// `INCRBYFLOAT`: adds a finite float and stores its shortest exact form.
  pub async fn incr_by_float(&self, key: &[u8], delta: f64) -> Result<f64> {
    if !delta.is_finite() {
      return Err(Error::BadFloat);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let current = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType);
        }
        parse_f64(&self.read_value_view(&view, meta).await?)?
      }
      None => 0.0,
    };
    let next = current + delta;
    if !next.is_finite() {
      return Err(Error::Overflow);
    }
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let text = format_float(next);
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(normalize_zero(next))
  }

  /// `APPEND`: appends bytes and returns the resulting length.
  pub async fn append(&self, key: &[u8], value: &[u8]) -> Result<usize> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    if let Some(meta) = &old_meta
      && meta.kind != ValkeyType::String
    {
      return Err(Error::WrongType);
    }
    let old_len = match &old_meta {
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
      None => 0,
    };
    if value.is_empty() {
      if old_meta.is_none() {
        let version = self.next_version(&txn, None).await?;
        self
          .push_write(
            key,
            None,
            &[],
            WriteOpt {
              version,
              expire_at_ms: 0,
            },
            &mut mutation_li,
          )
          .await?;
      }
      self.finish_txn(txn, mutation_li).await?;
      return Ok(old_len);
    }
    if old_len.saturating_add(value.len()) > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    let version = match &old_meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = write_span(
      self,
      &view,
      SpanWrite {
        key,
        old: old_meta.as_ref(),
        version,
        offset: old_len,
        value,
        expire_at_ms,
      },
      &mut mutation_li,
    )
    .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `GETRANGE`: returns the inclusive byte range, with negative indexes.
  pub async fn get_range(&self, key: &[u8], start: i64, end: i64) -> Result<Vec<u8>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    if meta.kind != ValkeyType::String {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let Some((begin, last)) = range_bound(len, start, end) else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    let out = self.read_slice_view(&view, &meta, begin, last).await;
    self.defer_expired(expired_li);
    out
  }

  /// `SETRANGE`: overwrites bytes at an offset and returns the new length.
  pub async fn set_range(&self, key: &[u8], offset: usize, value: &[u8]) -> Result<usize> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    if let Some(meta) = &old_meta
      && meta.kind != ValkeyType::String
    {
      return Err(Error::WrongType);
    }
    if value.is_empty() {
      let len = match &old_meta {
        Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
        None => 0,
      };
      self.finish_txn(txn, mutation_li).await?;
      return Ok(len);
    }
    let end = offset.checked_add(value.len()).ok_or(Error::TooLarge)?;
    if end > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    let version = match &old_meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = write_span(
      self,
      &view,
      SpanWrite {
        key,
        old: old_meta.as_ref(),
        version,
        offset,
        value,
        expire_at_ms,
      },
      &mut mutation_li,
    )
    .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `STRLEN`: returns the byte length of one string value.
  pub async fn str_len(&self, key: &[u8]) -> Result<usize> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    if meta.kind != ValkeyType::String {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    self.defer_expired(expired_li);
    Ok(len)
  }

  /// Reads one canonical integer, using the inline fast path when present.
  async fn read_int64(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<i64> {
    if meta.encoding_tag() == STRING_ENC_INT64 {
      return int64_value(meta);
    }
    parse_i64(&self.read_value_view(view, meta).await?)
  }
}

fn range_bound(len: usize, start: i64, end: i64) -> Option<(usize, usize)> {
  let len = i64::try_from(len).ok()?;
  if len == 0 {
    return None;
  }
  let mut begin = if start < 0 {
    len.saturating_add(start)
  } else {
    start
  };
  let mut last = if end < 0 {
    len.saturating_add(end)
  } else {
    end
  };
  if begin < 0 {
    begin = 0;
  }
  if last < 0 {
    last = 0;
  }
  if begin >= len {
    return None;
  }
  if last >= len {
    last = len - 1;
  }
  if begin > last {
    return None;
  }
  Some((begin as usize, last as usize))
}
