//! Container-level commands: existence, deletion, rename and opaque `SCAN`.
//!
//! Deletion only removes the metadata row in the request path; the discarded
//! version interval is queued for the bounded GC drain. The expiry family lives
//! in [`crate::container_expire`]. `SCAN` walks
//! the metadata interval in physical `(hash8, key)` order and continues from
//! the last examined row, so concurrent inserts and region splits never repeat
//! or skip a key.

use core::result::Result as CoreResult;

use anydb_base::glob_match;
use anydb_kv::{KvClient, MutationEntry};
use ihash::HashSet;

use crate::{
  CounterDelta, Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  counter::is_sharded_counter_container,
  decode_meta, encode_meta,
  hash_meta::hash_all_expired,
  key::{COUNTER_SHARD_CNT, KEY_HASH_LEN, counter_slot_key, meta_db_end, meta_db_prefix},
  rand::mix64,
  store::{View, is_expired},
};

/// Rows requested from one `SCAN` page.
const SCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `SCAN` page, regardless of the requested `COUNT`.
const SCAN_MAX_COUNT: usize = 4_096;
/// Meta rows one `SCAN` call may examine per requested result.
///
/// A selective `MATCH` filter can reject many rows, so the work of one call is
/// bounded independently from the page size. The returned cursor resumes after
/// the last examined row, letting callers paginate instead of scanning the
/// whole database in a single call.
const SCAN_WORK_FACTOR: usize = 10;
/// Opaque `SCAN` cursor built from the last examined physical row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ScanCursor {
  /// A fresh scan whose position is carried by one examined meta row.
  #[default]
  Start,
  /// A fresh scan that returns whole hash buckets.
  BucketStart,
  /// Resume after one examined meta row.
  AfterKey {
    /// Hash prefix of the last examined meta row.
    hash8: [u8; KEY_HASH_LEN],
    /// User key bytes of the last examined meta row.
    key: Vec<u8>,
  },
  /// Resume at the first bucket whose hash is greater than `hash8`.
  AfterBucket {
    /// Hash prefix of the last fully drained bucket.
    hash8: [u8; KEY_HASH_LEN],
  },
}

impl ScanCursor {
  /// Cursor that starts a fresh row-positioned scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self::Start
  }

  /// Cursor that starts a fresh bucket-aligned scan.
  #[inline]
  #[must_use]
  pub const fn bucket_start() -> Self {
    Self::BucketStart
  }

  /// Whether this cursor marks a finished scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    matches!(self, Self::Start)
  }
}

/// Options of one `SCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanCfg {
  /// Optional glob matched against user keys.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched keys returned.
  pub count: usize,
}

impl ScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      SCAN_DEFAULT_COUNT
    } else {
      self.count.min(SCAN_MAX_COUNT)
    }
  }
}

/// Condition guarding one `EXPIRE` write.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExpireCond {
  /// Always apply.
  #[default]
  Always,
  /// Only apply when the key has no TTL.
  Nx,
  /// Only apply when the key already has a TTL.
  Xx,
  /// Only apply when the new deadline is later than the current one.
  Gt,
  /// Only apply when the new deadline is earlier than the current one.
  Lt,
}

impl ExpireCond {
  /// Whether the condition accepts `deadline` against the current deadline.
  ///
  /// A zero current deadline means the container is persistent, i.e. its TTL
  /// is infinite: `GT` then rejects and `LT` accepts.
  #[inline]
  #[must_use]
  pub const fn accepts(self, current: u64, deadline: u64) -> bool {
    match self {
      Self::Always => true,
      Self::Nx => current == 0,
      Self::Xx => current != 0,
      Self::Gt => current != 0 && deadline > current,
      Self::Lt => current == 0 || deadline < current,
    }
  }
}

/// One `SCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanPage {
  /// Cursor to pass to the next call; [`ScanCursor::start`] means finished.
  pub cursor: ScanCursor,
  /// Matched keys of this page.
  pub key_li: Vec<Vec<u8>>,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `EXISTS`: counts live occurrences of the supplied keys.
  pub async fn exists(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let cnt = meta_li.iter().filter(|meta| meta.is_some()).count() as u64;
    self.defer_expired(expired_li);
    Ok(cnt)
  }

  /// `DEL`: removes containers and queues their external versions for GC.
  pub async fn del(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.del_with_hook(key_li, &NoHook).await
  }

  /// `DEL` with a secondary-index hook running in the same transaction.
  pub async fn del_with_hook<H, E>(&self, key_li: &[Vec<u8>], hook: &H) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let mut seen: HashSet<&[u8]> = HashSet::default();
    let mut unique_key_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      if seen.insert(key.as_slice()) {
        unique_key_li.push(key.clone());
      }
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &unique_key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let mut cnt = 0_u64;
    for (key, meta) in unique_key_li.iter().zip(meta_li.iter()) {
      if let Some(meta) = meta {
        self.push_drop(key, meta, &mut mutation_li).await?;
        cnt += 1;
      }
    }
    let key_ref_li: Vec<&[u8]> = unique_key_li.iter().map(Vec::as_slice).collect();
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await?;
    Ok(cnt)
  }

  /// `UNLINK`: background form of `DEL`.
  pub async fn unlink(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.unlink_with_hook(key_li, &NoHook).await
  }

  /// `UNLINK` with a secondary-index hook running in the same transaction.
  pub async fn unlink_with_hook<H, E>(&self, key_li: &[Vec<u8>], hook: &H) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.del_with_hook(key_li, hook).await
  }

  /// `TYPE`: stored container kind of one live key.
  pub async fn type_of(&self, key: &[u8]) -> Result<Option<ValkeyType>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let kind = meta_li.pop().flatten().map(|meta| meta.kind);
    self.defer_expired(expired_li);
    Ok(kind)
  }

  /// `TTL`: remaining seconds, `-1` without expiry and `-2` when absent.
  pub async fn ttl(&self, key: &[u8]) -> Result<i64> {
    let pttl = self.pttl(key).await?;
    Ok(match pttl {
      -2 | -1 => pttl,
      millis => millis.saturating_add(500) / 1000,
    })
  }

  /// `PTTL`: remaining milliseconds, `-1` without expiry and `-2` when absent.
  pub async fn pttl(&self, key: &[u8]) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(-2);
    };
    let pttl = if meta.expire_at_ms == 0 {
      -1
    } else {
      let remaining = meta.expire_at_ms.saturating_sub(self.now_ms(&view));
      i64::try_from(remaining).unwrap_or(i64::MAX)
    };
    self.defer_expired(expired_li);
    Ok(pttl)
  }

  /// Buffers one metadata row write of the bound user key.
  pub fn push_meta(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = self.meta_key_of(key);
    mutation_li.push(MutationEntry::put(&meta_key, &encode_meta(meta)?));
    Ok(())
  }

  /// `PERSIST`: removes the TTL of one live key.
  pub async fn persist(&self, key: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if meta.expire_at_ms == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    meta.expire_at_ms = 0;
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `SCAN`: walks live metadata rows in opaque physical cursor order.
  ///
  /// The whole call reuses one snapshot, so a concurrent insert or region split
  /// never lets a key repeat or vanish mid-page. Expired rows are returned as
  /// absent and their cleanup is deferred to the background GC drain.
  pub async fn scan(&self, cursor: &ScanCursor, cfg: &ScanCfg) -> Result<ScanPage> {
    let count = cfg.page_size();
    let view = self.snapshot_view().await?;
    let now = self.now_ms(&view);
    let end = meta_db_end(self.tenant_id, self.phys_db.get());
    let bucket_mode = matches!(
      cursor,
      ScanCursor::BucketStart | ScanCursor::AfterBucket { .. }
    );
    let mut begin = match cursor {
      ScanCursor::Start | ScanCursor::BucketStart => {
        meta_db_prefix(self.tenant_id, self.phys_db.get())
      }
      ScanCursor::AfterKey { hash8, key } => {
        let mut next = self.meta_key_of_cursor(hash8, key);
        next.push(0);
        next
      }
      ScanCursor::AfterBucket { hash8 } => {
        let mut next = meta_db_prefix(self.tenant_id, self.phys_db.get());
        match u64::from_be_bytes(*hash8).checked_add(1) {
          Some(hash) => next.extend_from_slice(&hash.to_be_bytes()),
          None => next = end.clone(),
        }
        next
      }
    };
    let work_budget = count.saturating_mul(SCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut key_li = Vec::with_capacity(count.min(SCAN_MAX_COUNT));
    let mut last = ScanCursor::start();
    let mut exhausted = false;
    let mut expired_li = Vec::new();
    loop {
      if !bucket_mode && (key_li.len() >= count || scanned >= work_budget) {
        break;
      }
      let need = if bucket_mode {
        count
      } else {
        (count - key_li.len()).min(work_budget - scanned)
      };
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(&view, &begin, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      let mut boundary = false;
      for (meta_key, raw) in pair_li {
        let (hash8, user_key) = self.split_meta_key(&meta_key)?;
        // A bucket-aligned page never splits a hash bucket: once the page is
        // full, a row from the next bucket ends the page before it is consumed
        // and the next call resumes at that bucket.
        if bucket_mode && key_li.len() >= count {
          if !matches!(&last, ScanCursor::AfterBucket { hash8: held } if *held == hash8) {
            boundary = true;
            break;
          }
        } else if !bucket_mode && key_li.len() >= count {
          break;
        }
        begin = meta_key.clone();
        begin.push(0);
        last = if bucket_mode {
          ScanCursor::AfterBucket { hash8 }
        } else {
          ScanCursor::AfterKey {
            hash8,
            key: user_key.to_vec(),
          }
        };
        let meta = decode_meta(&raw)?;
        // A hash without a container-level TTL can still have every field
        // expired; such a container is absent from the key space just like an
        // expired container.
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          expired_li.push((user_key.to_vec(), meta));
          continue;
        }
        if let Some(pattern) = cfg.pattern.as_deref()
          && !glob_match(pattern, user_key)
        {
          continue;
        }
        key_li.push(user_key.to_vec());
      }
      scanned = scanned.saturating_add(page_len);
      if boundary {
        break;
      }
      if page_len < need as usize {
        exhausted = true;
        break;
      }
      if !bucket_mode && key_li.len() >= count {
        break;
      }
    }
    self.defer_expired(expired_li);
    Ok(ScanPage {
      cursor: if exhausted { ScanCursor::start() } else { last },
      key_li,
    })
  }

  /// `EXPIRETIME`: absolute Unix-seconds deadline, `-1` or `-2`.
  pub async fn expire_time(&self, key: &[u8]) -> Result<i64> {
    self.abs_expire_time(key, 1_000).await
  }

  /// `PEXPIRETIME`: absolute Unix-millisecond deadline, `-1` or `-2`.
  pub async fn pexpire_time(&self, key: &[u8]) -> Result<i64> {
    self.abs_expire_time(key, 1).await
  }

  /// `DBSIZE`: number of live containers.
  pub async fn db_size(&self) -> Result<u64> {
    let cfg = ScanCfg {
      pattern: None,
      count: SCAN_MAX_COUNT,
    };
    let mut cursor = ScanCursor::start();
    let mut cnt = 0_u64;
    loop {
      let page = self.scan(&cursor, &cfg).await?;
      cnt = cnt.saturating_add(u64::try_from(page.key_li.len()).unwrap_or(u64::MAX));
      cursor = page.cursor;
      if cursor.is_start() {
        break;
      }
    }
    Ok(cnt)
  }

  /// `KEYS`: every live key matching one glob.
  pub async fn keys(&self, pattern: &[u8]) -> Result<Vec<Vec<u8>>> {
    let cfg = ScanCfg {
      pattern: Some(pattern.to_vec()),
      count: SCAN_MAX_COUNT,
    };
    let mut cursor = ScanCursor::start();
    let mut out = Vec::new();
    loop {
      let page = self.scan(&cursor, &cfg).await?;
      out.extend(page.key_li);
      cursor = page.cursor;
      if cursor.is_start() {
        break;
      }
    }
    Ok(out)
  }

  /// `RANDOMKEY`: one live key sampled from a random physical cursor.
  pub async fn random_key(&self) -> Result<Option<Vec<u8>>> {
    let cfg = ScanCfg {
      pattern: None,
      count: 1,
    };
    // The local counter seeds the cursor without a TSO round trip.
    let salt = mix64(self.next_sample_seed());
    let mut cursor = ScanCursor::AfterKey {
      hash8: salt.to_be_bytes(),
      key: Vec::new(),
    };
    let mut wrapped = false;
    loop {
      let page = self.scan(&cursor, &cfg).await?;
      if let Some(key) = page.key_li.into_iter().next() {
        return Ok(Some(key));
      }
      if !page.cursor.is_start() {
        // The page was exhausted by expired rows, so keep moving forward
        // instead of reporting an empty database.
        cursor = page.cursor;
        continue;
      }
      // The random start may have skipped the head of the keyspace; retry once
      // from the very beginning before answering `None`.
      if wrapped || cursor.is_start() {
        return Ok(None);
      }
      wrapped = true;
      cursor = ScanCursor::start();
    }
  }

  /// `RENAME`: moves one container onto another key, replacing the target.
  pub async fn rename(&self, src: &[u8], dst: &[u8]) -> Result<()> {
    self.rename_with_hook(src, dst, &NoHook).await
  }

  /// `RENAME` with a secondary-index hook running in the same transaction.
  pub async fn rename_with_hook<H, E>(&self, src: &[u8], dst: &[u8], hook: &H) -> CoreResult<(), E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.rename_inner(src, dst, false, hook).await.map(|_| ())
  }

  /// `RENAMENX`: moves one container only when the target does not exist.
  pub async fn rename_nx(&self, src: &[u8], dst: &[u8]) -> Result<bool> {
    self.rename_nx_with_hook(src, dst, &NoHook).await
  }

  /// `RENAMENX` with a secondary-index hook running in the same transaction.
  pub async fn rename_nx_with_hook<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.rename_inner(src, dst, true, hook).await
  }

  async fn abs_expire_time(&self, key: &[u8], unit_ms: u64) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let out = match meta_li.pop().flatten() {
      None => -2,
      Some(meta) if meta.expire_at_ms == 0 => -1,
      Some(meta) => i64::try_from(meta.expire_at_ms / unit_ms).unwrap_or(i64::MAX),
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  async fn rename_inner<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    nx: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src == dst {
      let view = self.snapshot_view().await?;
      let (mut meta_li, expired_li) = self.load_meta_view(&view, &[src.to_vec()]).await?;
      let exists = meta_li.pop().flatten().is_some();
      self.defer_expired(expired_li);
      return match (exists, nx) {
        (true, false) => Ok(true),
        (true, true) => Ok(false),
        (false, _) => Err(Error::NoSuchKey.into()),
      };
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
        .await?;
      return Err(Error::NoSuchKey.into());
    };
    if nx && dst_meta.is_some() {
      self
        .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
        .await?;
      return Ok(false);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li).await?;
    }
    if is_sharded_counter_container(&src_meta) {
      // `RENAME` preserves the physical version under `dst`, so rewrite every
      // counter shard unchanged to conflict with concurrent sharded writers on
      // `src` without changing the summed cardinality.
      let shard_li = self.counter_value_li(&view, src_meta.version).await?;
      for (slot, val) in (0..COUNTER_SHARD_CNT).zip(shard_li) {
        let slot_key = counter_slot_key(self.tenant_id, self.phys_db.get(), src_meta.version, slot);
        mutation_li.push(MutationEntry::put(&slot_key, &CounterDelta::encode(val)));
      }
    }
    self.push_meta(dst, &src_meta, &mut mutation_li)?;
    // The version rows keep their physical version, so the source metadata
    // row is dropped without queueing GC: the target now owns that interval.
    let src_meta_key = self.meta_key_of(src);
    mutation_li.push(MutationEntry::delete(&src_meta_key));
    self
      .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
      .await?;
    Ok(true)
  }
}
