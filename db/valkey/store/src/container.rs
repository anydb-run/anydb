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
  key::{KEY_HASH_LEN, meta_db_end, meta_db_prefix},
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
    let _ = self.purge_expired(&expired_li).await;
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
    let _ = self.purge_expired(&expired_li).await;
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
      let _ = self.purge_expired(&expired_li).await;
      return Ok(-2);
    };
    let pttl = if meta.expire_at_ms == 0 {
      -1
    } else {
      let remaining = meta.expire_at_ms.saturating_sub(self.now_ms());
      i64::try_from(remaining).unwrap_or(i64::MAX)
    };
    let _ = self.purge_expired(&expired_li).await;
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
  pub async fn flush_db(&self) -> Result<u64> {
    let begin = meta_db_prefix(self.tenant_id, self.db_id);
    let end = meta_db_end(self.tenant_id, self.db_id);
    let mut cnt = 0_u64;
    loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let pair_li = self.view_scan(&view, &begin, &end, FLUSH_BATCH).await?;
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
      self.finish_txn(txn, mutation_li).await?;
      if batch_len < FLUSH_BATCH as usize {
        break;
      }
    }
    Ok(cnt)
  }

  /// `SCAN`: walks live metadata rows in opaque physical cursor order.
  pub async fn scan(&self, cursor: &ScanCursor, cfg: &ScanCfg) -> Result<ScanPage> {
    let count = cfg.page_size();
    let mut begin = if cursor.is_start() {
      meta_db_prefix(self.tenant_id, self.db_id)
    } else {
      let mut key = self.meta_key_of_cursor(&cursor.hash8, &cursor.key);
      key.push(0);
      key
    };
    let end = meta_db_end(self.tenant_id, self.db_id);
    let now = self.now_ms();
    let work_budget = count.saturating_mul(SCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut key_li = Vec::with_capacity(count);
    let mut last = ScanCursor::start();
    let mut exhausted = false;
    while key_li.len() < count && scanned < work_budget {
      let need = (count - key_li.len()).min(work_budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let pair_li = self.view_scan(&view, &begin, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::new();
      for (meta_key, raw) in pair_li {
        begin = meta_key.clone();
        begin.push(0);
        let (hash8, user_key) = self.split_meta_key(&meta_key)?;
        last = ScanCursor {
          hash8,
          key: user_key.to_vec(),
        };
        let meta = decode_meta(&raw)?;
        if is_expired(&meta, now) {
          mutation_li.push(MutationEntry::delete(&meta_key));
          self.push_gc(&meta, &mut mutation_li)?;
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
      let _ = self.finish_txn(txn, mutation_li).await;
      scanned = scanned.saturating_add(page_len);
      if page_len < need as usize {
        exhausted = true;
        break;
      }
    }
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
    let deadline = self.now_ms().checked_add(delta).ok_or(Error::Overflow)?;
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
    if deadline <= self.now_ms() {
      self.push_drop(key, &meta, &mut mutation_li)?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(true);
    }
    self
      .store_expire(txn, mutation_li, key, meta, deadline)
      .await
  }

  pub(crate) fn push_meta(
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
}
