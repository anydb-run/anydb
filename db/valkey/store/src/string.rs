//! Valkey String commands over inline metadata and 64 KiB chunk rows.
//!
//! A value up to [`INLINE_MAX_BYTES`] lives inside `ValkeyMeta::ext_header`, so
//! `GET` costs one metadata `Get`. Larger values are written as ordered
//! `SubTag::Data` chunk rows under a fresh container version; the previous
//! version is handed to lazy GC. Every mutation reads and writes in one
//! optimistic transaction so a concurrent writer forces a conflict.

use core::str;

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyStore, ValkeyType,
  key::{KeyValue, STRING_MAX_BYTES},
  store::View,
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
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::WrongType);
    }
    let value = self.read_value_view(&view, &meta).await;
    let _ = self.purge_expired(&expired_li).await;
    Ok(Some(value?))
  }

  /// `SET`: writes one string value with optional expiry and existence guards.
  pub async fn set(&self, key: &[u8], value: &[u8], cfg: SetCfg) -> Result<SetOutcome> {
    if cfg.nx && cfg.xx {
      return Err(Error::BadOption);
    }
    if cfg.keep_ttl && cfg.expire.is_some() {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let old_meta = meta_li.pop().flatten();
    let old_value = match (&old_meta, cfg.get) {
      (Some(meta), true) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType);
        }
        Some(self.read_value_view(&view, meta).await?)
      }
      _ => None,
    };
    let exists = old_meta.is_some();
    let now = self.now_ms();
    let deadline = match cfg.expire {
      Some(expire) => Some(expire.deadline(now)?),
      None => None,
    };
    if (cfg.nx && exists) || (cfg.xx && !exists) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(SetOutcome {
        applied: false,
        old: old_value,
      });
    }
    if deadline.is_some_and(|deadline| deadline <= now) {
      if let Some(meta) = &old_meta {
        self.push_drop(key, meta, &mut mutation_li)?;
      }
      self.finish_txn(txn, mutation_li).await?;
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
    self
      .push_write(
        key,
        old_meta.as_ref(),
        value,
        expire_at_ms,
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(SetOutcome {
      applied: true,
      old: old_value,
    })
  }

  /// `MGET`: reads several string values; non-string keys yield `None`.
  pub async fn mget(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      match meta {
        Some(meta) if meta.kind == ValkeyType::String => {
          out.push(Some(self.read_value_view(&view, &meta).await?));
        }
        _ => out.push(None),
      }
    }
    let _ = self.purge_expired(&expired_li).await;
    Ok(out)
  }

  /// `MSET`: writes every pair atomically with no TTL.
  pub async fn mset(&self, pair_li: &[KeyValue]) -> Result<()> {
    let idx_li = last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    for (idx, old) in idx_li.iter().zip(meta_li.iter()) {
      let (key, value) = &pair_li[*idx];
      self
        .push_write(key, old.as_ref(), value, 0, &mut mutation_li)
        .await?;
    }
    self.finish_txn(txn, mutation_li).await
  }

  /// `MSETNX`: writes every pair only when none of the keys exists.
  pub async fn msetnx(&self, pair_li: &[KeyValue]) -> Result<bool> {
    if pair_li.is_empty() {
      return Ok(true);
    }
    let idx_li = last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    if meta_li.iter().any(Option::is_some) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    for idx in idx_li {
      let (key, value) = &pair_li[idx];
      self
        .push_write(key, None, value, 0, &mut mutation_li)
        .await?;
    }
    self.finish_txn(txn, mutation_li).await?;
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
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let old_meta = meta_li.pop().flatten();
    let current = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType);
        }
        parse_i64(&self.read_value_view(&view, meta).await?)?
      }
      None => 0,
    };
    let next = current.checked_add(delta).ok_or(Error::Overflow)?;
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let text = next.to_string();
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        expire_at_ms,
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

  /// `INCRBYFLOAT`: adds a finite float and stores its shortest text form.
  pub async fn incr_by_float(&self, key: &[u8], delta: f64) -> Result<f64> {
    if !delta.is_finite() {
      return Err(Error::BadFloat);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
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
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        expire_at_ms,
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(next)
  }

  /// `APPEND`: appends bytes and returns the resulting length.
  pub async fn append(&self, key: &[u8], value: &[u8]) -> Result<usize> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let old_meta = meta_li.pop().flatten();
    let old_value = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType);
        }
        self.read_value_view(&view, meta).await?
      }
      None => Vec::new(),
    };
    if value.is_empty() {
      if old_meta.is_none() {
        self.push_write(key, None, &[], 0, &mut mutation_li).await?;
      }
      self.finish_txn(txn, mutation_li).await?;
      return Ok(old_value.len());
    }
    if old_value.len().saturating_add(value.len()) > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    let mut out = old_value;
    out.extend_from_slice(value);
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = out.len();
    self
      .push_write(key, old_meta.as_ref(), &out, expire_at_ms, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `GETRANGE`: returns the inclusive byte range, with negative indexes.
  pub async fn get_range(&self, key: &[u8], start: i64, end: i64) -> Result<Vec<u8>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(Vec::new());
    };
    if meta.kind != ValkeyType::String {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let Some((begin, last)) = range_bound(len, start, end) else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(Vec::new());
    };
    let out = self.read_slice_view(&view, &meta, begin, last).await;
    let _ = self.purge_expired(&expired_li).await;
    out
  }

  /// `SETRANGE`: overwrites bytes at an offset and returns the new length.
  pub async fn set_range(&self, key: &[u8], offset: usize, value: &[u8]) -> Result<usize> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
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
    let mut out = match &old_meta {
      Some(meta) => self.read_value_view(&view, meta).await?,
      None => Vec::new(),
    };
    if out.len() < end {
      out.resize(end, 0);
    }
    out[offset..end].copy_from_slice(value);
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = out.len();
    self
      .push_write(key, old_meta.as_ref(), &out, expire_at_ms, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `STRLEN`: returns the byte length of one string value.
  pub async fn str_len(&self, key: &[u8]) -> Result<usize> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      let _ = self.purge_expired(&expired_li).await;
      return Ok(0);
    };
    if meta.kind != ValkeyType::String {
      let _ = self.purge_expired(&expired_li).await;
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let _ = self.purge_expired(&expired_li).await;
    Ok(len)
  }
}

fn last_index_li(pair_li: &[KeyValue]) -> Vec<usize> {
  let mut last_idx: HashMap<&[u8], usize> = HashMap::with_capacity(pair_li.len());
  for (idx, (key, _)) in pair_li.iter().enumerate() {
    last_idx.insert(key.as_slice(), idx);
  }
  let mut idx_li: Vec<usize> = last_idx.into_values().collect();
  idx_li.sort_unstable();
  idx_li
}

fn parse_i64(raw: &[u8]) -> Result<i64> {
  let text = str::from_utf8(raw).map_err(|_| Error::BadInteger)?;
  let bytes = text.as_bytes();
  let (negative, digits) = match bytes.first() {
    Some(b'-') => (true, bytes.get(1..).ok_or(Error::BadInteger)?),
    Some(b'+') => return Err(Error::BadInteger),
    Some(_) => (false, bytes),
    None => return Err(Error::BadInteger),
  };
  if digits.is_empty()
    || (digits.len() > 1 && digits.first() == Some(&b'0'))
    || (negative && digits == b"0")
    || !digits.iter().all(u8::is_ascii_digit)
  {
    return Err(Error::BadInteger);
  }
  text.parse::<i64>().map_err(|_| Error::BadInteger)
}

fn parse_f64(raw: &[u8]) -> Result<f64> {
  let text = str::from_utf8(raw).map_err(|_| Error::BadFloat)?;
  let value = text.parse::<f64>().map_err(|_| Error::BadFloat)?;
  if value.is_finite() {
    Ok(value)
  } else {
    Err(Error::BadFloat)
  }
}

fn format_float(value: f64) -> String {
  if value == 0.0 {
    String::from("0")
  } else {
    format!("{value}")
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
