//! Container-level commands: existence, deletion, expiry and opaque `SCAN`.
//!
//! Deletion and expiry only remove the metadata row in the request path; the
//! discarded version interval is queued for the bounded GC drain. `SCAN` walks
//! the metadata interval in physical `(hash8, key)` order and continues from
//! the last examined row, so concurrent inserts and region splits never repeat
//! or skip a key.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
use ihash::HashSet;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType, decode_meta, encode_meta,
  glob::glob_match,
  hash_meta::hash_all_expired,
  key::{KEY_HASH_LEN, meta_db_end, meta_db_prefix, version_end, version_start},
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
/// Meta rows deleted per `FLUSHDB` transaction.
const FLUSH_BATCH: u32 = 256;

/// Opaque `SCAN` cursor built from the last examined physical row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanCursor {
  /// Hash prefix of the last examined meta row.
  pub hash8: [u8; KEY_HASH_LEN],
  /// User key bytes of the last examined meta row.
  pub key: Vec<u8>,
}

impl ScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self {
      hash8: [0; KEY_HASH_LEN],
      key: Vec::new(),
    }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.hash8 == [0; KEY_HASH_LEN] && self.key.is_empty()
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
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let mut cnt = 0_u64;
    for (key, meta) in unique_key_li.iter().zip(meta_li.iter()) {
      if let Some(meta) = meta {
        self.push_drop(key, meta, &mut mutation_li)?;
        cnt += 1;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `UNLINK`: background form of `DEL`.
  pub async fn unlink(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.del(key_li).await
  }

  /// `TYPE`: stored container kind of one live key.
  pub async fn type_of(&self, key: &[u8]) -> Result<Option<ValkeyType>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let kind = meta_li.pop().flatten().map(|meta| meta.kind);
    self.defer_expired(expired_li);
    Ok(kind)
  }

  /// `EXPIRE`: sets a relative TTL in seconds.
  pub async fn expire(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_ms(key, seconds, 1000).await
  }

  /// `PEXPIRE`: sets a relative TTL in milliseconds.
  pub async fn pexpire(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.expire_ms(key, millis, 1).await
  }

  /// `EXPIREAT`: sets an absolute Unix-seconds deadline.
  pub async fn expire_at(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_at_ms(key, seconds, 1000).await
  }

  /// `PEXPIREAT`: sets an absolute Unix-millisecond deadline.
  pub async fn pexpire_at(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.expire_at_ms(key, millis, 1).await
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

  /// `PERSIST`: removes the TTL of one live key.
  pub async fn persist(&self, key: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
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

  /// `FLUSHDB`: removes every container of the bound database.
  ///
  /// Each page advances an explicit cursor, so a database of millions of keys
  /// is reclaimed page by page without rescanning its head.
  pub async fn flush_db(&self) -> Result<u64> {
    let begin = meta_db_prefix(self.tenant_id, self.db_id);
    let end = meta_db_end(self.tenant_id, self.db_id);
    let mut cursor = begin;
    let mut cnt = 0_u64;
    loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let pair_li = self.view_scan(&view, &cursor, &end, FLUSH_BATCH).await?;
      if pair_li.is_empty() {
        break;
      }
      let batch_len = pair_li.len();
      let mut mutation_li = Vec::new();
      for (meta_key, raw) in &pair_li {
        let meta = decode_meta(raw)?;
        mutation_li.push(MutationEntry::delete(meta_key));
        self.push_gc(&meta, &mut mutation_li)?;
        cnt += 1;
      }
      if let Some((key, _)) = pair_li.last() {
        cursor = key.clone();
        cursor.push(0);
      }
      self.finish_txn(txn, mutation_li).await?;
      if batch_len < FLUSH_BATCH as usize {
        break;
      }
    }
    Ok(cnt)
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
    let mut begin = if cursor.is_start() {
      meta_db_prefix(self.tenant_id, self.db_id)
    } else {
      let mut key = self.meta_key_of_cursor(&cursor.hash8, &cursor.key);
      key.push(0);
      key
    };
    let end = meta_db_end(self.tenant_id, self.db_id);
    let work_budget = count.saturating_mul(SCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut key_li = Vec::with_capacity(count);
    let mut last = ScanCursor::start();
    let mut exhausted = false;
    let mut expired_li = Vec::new();
    while key_li.len() < count && scanned < work_budget {
      let need = (count - key_li.len()).min(work_budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(&view, &begin, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      for (meta_key, raw) in pair_li {
        begin = meta_key.clone();
        begin.push(0);
        let (hash8, user_key) = self.split_meta_key(&meta_key)?;
        last = ScanCursor {
          hash8,
          key: user_key.to_vec(),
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
        if key_li.len() >= count {
          break;
        }
      }
      scanned = scanned.saturating_add(page_len);
      if page_len < need as usize {
        exhausted = true;
        break;
      }
    }
    self.defer_expired(expired_li);
    Ok(ScanPage {
      cursor: if exhausted { ScanCursor::start() } else { last },
      key_li,
    })
  }

  async fn expire_ms(&self, key: &[u8], amount: i64, unit_ms: u64) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if amount <= 0 {
      self.push_drop(key, &meta, &mut mutation_li)?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(true);
    }
    let delta = u64::try_from(amount)
      .map_err(|_| Error::Overflow)?
      .checked_mul(unit_ms)
      .ok_or(Error::Overflow)?;
    let deadline = self
      .now_ms(&view)
      .checked_add(delta)
      .ok_or(Error::Overflow)?;
    self
      .store_expire(txn, mutation_li, key, meta, deadline)
      .await
  }

  async fn expire_at_ms(&self, key: &[u8], amount: i64, unit_ms: u64) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if amount <= 0 {
      self.push_drop(key, &meta, &mut mutation_li)?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(true);
    }
    let deadline = u64::try_from(amount)
      .map_err(|_| Error::Overflow)?
      .checked_mul(unit_ms)
      .ok_or(Error::Overflow)?;
    if deadline <= self.now_ms(&view) {
      self.push_drop(key, &meta, &mut mutation_li)?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(true);
    }
    self
      .store_expire(txn, mutation_li, key, meta, deadline)
      .await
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

  async fn store_expire(
    &self,
    txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    key: &[u8],
    mut meta: ValkeyMeta,
    deadline: u64,
  ) -> Result<bool> {
    meta.expire_at_ms = deadline;
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `EXPIRE` with a NX/XX/GT/LT condition.
  pub async fn expire_cond(&self, key: &[u8], seconds: i64, cond: ExpireCond) -> Result<bool> {
    self.expire_ms_cond(key, seconds, 1_000, cond).await
  }

  /// `PEXPIRE` with a NX/XX/GT/LT condition.
  pub async fn pexpire_cond(&self, key: &[u8], millis: i64, cond: ExpireCond) -> Result<bool> {
    self.expire_ms_cond(key, millis, 1, cond).await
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
    let mut cursor = ScanCursor {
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
    self.rename_inner(src, dst, false).await.map(|_| ())
  }

  /// `RENAMENX`: moves one container only when the target does not exist.
  pub async fn rename_nx(&self, src: &[u8], dst: &[u8]) -> Result<bool> {
    self.rename_inner(src, dst, true).await
  }

  /// `COPY`: duplicates one container, optionally replacing the target.
  pub async fn copy(&self, src: &[u8], dst: &[u8], replace: bool) -> Result<bool> {
    if src == dst {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::NoSuchKey);
    };
    if dst_meta.is_some() && !replace {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li)?;
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    // Inline containers own no version rows, so the copy scan would always be
    // empty and only cost one `SCAN` round trip. An external container is
    // copied page by page in bounded transactions; the target metadata row is
    // written last, so no reader ever observes a half-copied container.
    if src_meta.owns_external_rows()
      && let Err(err) = self
        .copy_version_row_li(&view, src_meta.version, version)
        .await
    {
      // Rows already pre-committed by earlier pages must not leak.
      self.enqueue_gc_version(version).await?;
      return Err(err);
    }
    self.push_meta(dst, &copied, &mut mutation_li)?;
    if let Err(err) = self.finish_txn(txn, mutation_li).await {
      // A conflicting metadata commit leaves the copied rows unreachable.
      self.enqueue_gc_version(version).await?;
      return Err(err);
    }
    Ok(true)
  }

  async fn expire_ms_cond(
    &self,
    key: &[u8],
    amount: i64,
    unit_ms: u64,
    cond: ExpireCond,
  ) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let now = self.now_ms(&view);
    let deadline = if amount <= 0 {
      0
    } else {
      u64::try_from(amount)
        .map_err(|_| Error::Overflow)?
        .checked_mul(unit_ms)
        .and_then(|delta| now.checked_add(delta))
        .ok_or(Error::Overflow)?
    };
    if !cond.accepts(meta.expire_at_ms, deadline) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    if deadline == 0 || deadline <= now {
      self.push_drop(key, &meta, &mut mutation_li)?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(true);
    }
    self
      .store_expire(txn, mutation_li, key, meta, deadline)
      .await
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

  async fn rename_inner(&self, src: &[u8], dst: &[u8], nx: bool) -> Result<bool> {
    if src == dst {
      let view = self.snapshot_view().await?;
      let (mut meta_li, expired_li) = self.load_meta_view(&view, &[src.to_vec()]).await?;
      let exists = meta_li.pop().flatten().is_some();
      self.defer_expired(expired_li);
      return match (exists, nx) {
        (true, false) => Ok(true),
        (true, true) => Ok(false),
        (false, _) => Err(Error::NoSuchKey),
      };
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::NoSuchKey);
    };
    if nx && dst_meta.is_some() {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li)?;
    }
    self.push_meta(dst, &src_meta, &mut mutation_li)?;
    // The version rows keep their physical version, so the source metadata
    // row is dropped without queueing GC: the target now owns that interval.
    let src_meta_key = self.meta_key_of(src);
    mutation_li.push(MutationEntry::delete(&src_meta_key));
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  async fn copy_version_row_li(
    &self,
    view: &View<'_, B>,
    src_version: u64,
    dst_version: u64,
  ) -> Result<()> {
    let old_prefix = version_start(self.tenant_id, self.db_id, src_version);
    let new_prefix = version_start(self.tenant_id, self.db_id, dst_version);
    let end = version_end(self.tenant_id, self.db_id, src_version);
    let mut cursor = old_prefix.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, FLUSH_BATCH).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::with_capacity(page_len);
      for (key, value) in pair_li {
        let tail = key.get(old_prefix.len()..).ok_or(Error::CorruptMeta)?;
        let mut dst_key = Vec::with_capacity(new_prefix.len() + tail.len());
        dst_key.extend_from_slice(&new_prefix);
        dst_key.extend_from_slice(tail);
        mutation_li.push(MutationEntry::put(&dst_key, &value));
        cursor = key;
        cursor.push(0);
      }
      self.commit(mutation_li).await?;
      if page_len < FLUSH_BATCH as usize {
        break;
      }
    }
    Ok(())
  }
}
