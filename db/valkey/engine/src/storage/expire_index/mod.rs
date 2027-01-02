//! Time-segmented expiry index maintenance and bounded background reclaim.
//!
//! Only keys with a positive millisecond deadline (`1..=i64::MAX`) write an
//! index entry; persistent keys (`expiry == 0`) incur zero extra index writes.
//! Reads never write to the index.
//!
//! Background reclaim scans only `[db_head || b'X', scan_end(now_ms))` in
//! bounded batches, verifies the live entity's deadline and collection identity
//! (`tag` + 128-bit `instance`) inside the same MVCC transaction, and deletes:
//! - both entity and index entry when still due at the indexed deadline/identity;
//! - only the index entry when the entity is missing, persistent, renewed,
//!   overwritten, or rebuilt with a different instance.
//!
//! Replicas stored in `VALKEY_SPACE_ROTATION` follow explicit primary expiry
//! deletions during replay and are never swept by the local wall clock.
//! Retired collection subkeys stay isolated by their random 128-bit instance id
//! inside the generation range for bounded reclaim (matching `DEL`).

mod codec;

use core::result::Result as CoreResult;

use anydb_ddl::{VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ShardFence, push_unique_fence,
};
pub use codec::{
  EXPIRE_BUCKET_MS, ExpireReclaimErr, IndexTarget, decode_index_value, encode_index_key,
  expire_bucket, expire_bucket_bounds, expire_index_end, expire_index_prefix, expire_scan_end,
  is_valid_deadline, meta_key_from_suffix, next_scan_cursor,
};
use codec::{decode_index_key, parse_meta_key};

use super::{Batch, Failure, Result, split};

const RECLAIM_MAX_BATCH_KEYS: usize = 1024;
const RECLAIM_MAX_BATCHES: usize = 64;
const RECLAIM_COMMIT_RETRY: usize = 4;

impl From<ExpireReclaimErr> for Failure {
  fn from(_: ExpireReclaimErr) -> Self {
    Self::Storage
  }
}

/// Bounded work budget for one background expiry reclaim invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpireReclaimCfg {
  /// Maximum index entries inspected and processed per transaction batch.
  pub batch_keys: usize,
  /// Maximum transaction batches executed by one invocation.
  pub max_batches: usize,
}

impl Default for ExpireReclaimCfg {
  fn default() -> Self {
    Self {
      batch_keys: 128,
      max_batches: 8,
    }
  }
}

impl ExpireReclaimCfg {
  fn bounded(self) -> Self {
    Self {
      batch_keys: self.batch_keys.clamp(1, RECLAIM_MAX_BATCH_KEYS),
      max_batches: self.max_batches.clamp(1, RECLAIM_MAX_BATCHES),
    }
  }
}

/// Reason a bounded expiry reclaim pass stopped without mutating keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpireReclaimBlock {
  /// Target database belongs to the replica rotation space.
  ReplicaSpace,
  /// Supplied wall-clock timestamp is zero (replay mode) or exceeds `i64::MAX`.
  InvalidClock,
  /// Target generation does not match the caller's expected active generation.
  StaleGeneration,
  /// Concurrent write or shard-fence retries were exhausted for the current batch.
  Busy,
}

/// Request parameters for a guarded or resumable expiry reclaim invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpireReclaimReq<'a> {
  /// Physical database prefix to reclaim.
  pub head: ValkeyDbHead,
  /// Authoritative wall-clock timestamp in milliseconds (`1..=i64::MAX`).
  pub now_ms: u64,
  /// Bounded per-call scan and commit budget.
  pub cfg: ExpireReclaimCfg,
  /// Optional expected generation guarding against reclaiming across a rotation.
  pub expected_gen: Option<u64>,
  /// Optional resume cursor returned by an earlier bounded invocation.
  pub resume_cursor: Option<&'a [u8]>,
}

/// Summary of one bounded expiry reclaim invocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpireReclaimOutcome {
  /// Physical database targeted by this invocation.
  pub head: ValkeyDbHead,
  /// Non-empty when safety guards or contention halted reclaim early.
  pub blocked: Option<ExpireReclaimBlock>,
  /// Whether all index entries with `expire_at_ms <= now_ms` from the cursor are drained.
  pub done: bool,
  /// Cursor for resuming when `done` is `false`.
  pub next_cursor: Vec<u8>,
  /// Number of committed or completed scan batches in this invocation.
  pub batches: u32,
  /// Total index entries scanned.
  pub scanned: u64,
  /// Expired entity keys deleted alongside their index entries.
  pub deleted_entities: u64,
  /// Stale index entries removed without deleting the live entity key.
  pub stale_index: u64,
  /// Entries skipped defensively because the live deadline is still in the future.
  pub skipped_live: u64,
}

impl ExpireReclaimOutcome {
  fn blocked(head: ValkeyDbHead, reason: ExpireReclaimBlock, cursor: Vec<u8>) -> Self {
    Self {
      head,
      blocked: Some(reason),
      done: false,
      next_cursor: cursor,
      batches: 0,
      scanned: 0,
      deleted_entities: 0,
      stale_index: 0,
      skipped_live: 0,
    }
  }

  fn empty_done(head: ValkeyDbHead) -> Self {
    Self {
      head,
      blocked: None,
      done: true,
      next_cursor: Vec::new(),
      batches: 0,
      scanned: 0,
      deleted_entities: 0,
      stale_index: 0,
      skipped_live: 0,
    }
  }
}

struct IndexEntry {
  index_key: Vec<u8>,
  meta_key: Vec<u8>,
  expire_at_ms: u64,
  target: IndexTarget,
}

enum ReclaimDecision {
  DeleteEntityAndIndex,
  DeleteStaleIndex,
  Keep,
}

struct BatchStats {
  next_cursor: Option<Vec<u8>>,
  scanned: u64,
  deleted_entities: u64,
  stale_index: u64,
  skipped_live: u64,
}

enum BatchStep {
  Done(BatchStats),
  Retry,
}

fn decide_reclaim(
  entry: &IndexEntry,
  raw_entity: Option<&[u8]>,
  now_ms: u64,
) -> CoreResult<ReclaimDecision, ExpireReclaimErr> {
  if entry.expire_at_ms > now_ms {
    return Ok(ReclaimDecision::Keep);
  }
  let Some(raw) = raw_entity else {
    return Ok(ReclaimDecision::DeleteStaleIndex);
  };
  let (entity_expiry, entity_tag, entity_body) =
    split(raw).map_err(|_| ExpireReclaimErr::Storage)?;
  if entity_expiry == 0 || entity_expiry != entry.expire_at_ms {
    return Ok(ReclaimDecision::DeleteStaleIndex);
  }
  if entity_expiry > now_ms {
    return Ok(ReclaimDecision::Keep);
  }
  let entity_target = IndexTarget::from_raw(entity_tag, entity_body)?;
  if entity_target != entry.target {
    return Ok(ReclaimDecision::DeleteStaleIndex);
  }
  Ok(ReclaimDecision::DeleteEntityAndIndex)
}

fn is_retryable_commit_err(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict | KvErr::KeyLocked | KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }
  )
}

fn collect_entries(
  head: ValkeyDbHead,
  prefix: &[u8],
  batch: &KvBatch,
) -> CoreResult<Vec<IndexEntry>, ExpireReclaimErr> {
  let mut entries = Vec::with_capacity(batch.len());
  for (raw_key, raw_val) in batch.iter() {
    let decoded = decode_index_key(prefix, raw_key)?;
    let target = decode_index_value(raw_val)?;
    entries.push(IndexEntry {
      index_key: raw_key.to_vec(),
      meta_key: meta_key_from_suffix(head, decoded.k_suffix),
      expire_at_ms: decoded.expire_at_ms,
      target,
    });
  }
  Ok(entries)
}

async fn apply_batch_mutations<K: KvStore>(
  store: &K,
  txn: &mut K::Txn,
  entries: Vec<IndexEntry>,
  now_ms: u64,
  fences: &mut Vec<ShardFence>,
) -> CoreResult<(u64, u64, u64), ExpireReclaimErr> {
  let refs: Vec<&[u8]> = entries.iter().map(|e| e.meta_key.as_slice()).collect();
  let found = txn
    .batch_get(&refs, None)
    .await
    .map_err(|_| ExpireReclaimErr::Storage)?;
  if found.len() != entries.len() {
    return Err(ExpireReclaimErr::Storage);
  }
  let mut deleted_entities = 0_u64;
  let mut stale_index = 0_u64;
  let mut skipped_live = 0_u64;
  for (entry, entity_opt) in entries.into_iter().zip(found) {
    match decide_reclaim(&entry, entity_opt.as_deref(), now_ms)? {
      ReclaimDecision::DeleteEntityAndIndex => {
        push_unique_fence(store, fences, &entry.meta_key).map_err(|_| ExpireReclaimErr::Storage)?;
        txn
          .delete(entry.meta_key)
          .map_err(|_| ExpireReclaimErr::Storage)?;
        push_unique_fence(store, fences, &entry.index_key)
          .map_err(|_| ExpireReclaimErr::Storage)?;
        txn
          .delete(entry.index_key)
          .map_err(|_| ExpireReclaimErr::Storage)?;
        deleted_entities = deleted_entities.saturating_add(1);
      }
      ReclaimDecision::DeleteStaleIndex => {
        push_unique_fence(store, fences, &entry.index_key)
          .map_err(|_| ExpireReclaimErr::Storage)?;
        txn
          .delete(entry.index_key)
          .map_err(|_| ExpireReclaimErr::Storage)?;
        stale_index = stale_index.saturating_add(1);
      }
      ReclaimDecision::Keep => {
        skipped_live = skipped_live.saturating_add(1);
      }
    }
  }
  Ok((deleted_entities, stale_index, skipped_live))
}

async fn run_one_batch<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  cursor: &[u8],
  end: &[u8],
  now_ms: u64,
  batch_keys: usize,
) -> CoreResult<BatchStep, ExpireReclaimErr> {
  let prefix = expire_index_prefix(head);
  let mut txn = store
    .begin(None)
    .await
    .map_err(|_| ExpireReclaimErr::Storage)?;
  let mut raw_batch = KvBatch::new();
  let status = match txn
    .scan_into(
      &KeyRange::forward(cursor.to_vec(), end.to_vec(), batch_keys),
      &mut raw_batch,
      None,
    )
    .await
  {
    Ok(status) => status,
    Err(err) => {
      let _ = txn.rollback().await;
      return if is_retryable_commit_err(&err) {
        Ok(BatchStep::Retry)
      } else {
        Err(ExpireReclaimErr::Storage)
      };
    }
  };
  if raw_batch.is_empty() {
    let _ = txn.rollback().await;
    return Ok(BatchStep::Done(BatchStats {
      next_cursor: None,
      scanned: 0,
      deleted_entities: 0,
      stale_index: 0,
      skipped_live: 0,
    }));
  }
  let next_cursor = match status {
    ScanStatus::Exhausted => None,
    ScanStatus::More(_) => {
      let Some((last_key, _)) = raw_batch.iter().last() else {
        let _ = txn.rollback().await;
        return Err(ExpireReclaimErr::Storage);
      };
      let next = next_scan_cursor(last_key);
      (next.as_slice() < end).then_some(next)
    }
  };
  let entries = match collect_entries(head, &prefix, &raw_batch) {
    Ok(entries) => entries,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(err);
    }
  };
  let scanned = entries.len() as u64;
  let mut fences = Vec::new();
  let (deleted_entities, stale_index, skipped_live) =
    match apply_batch_mutations(store, &mut txn, entries, now_ms, &mut fences).await {
      Ok(stats) => stats,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
  if fences.is_empty() {
    let _ = txn.rollback().await;
  } else if let Err(err) = txn.commit(&fences, None).await {
    return if is_retryable_commit_err(&err) {
      Ok(BatchStep::Retry)
    } else {
      Err(ExpireReclaimErr::Storage)
    };
  }
  Ok(BatchStep::Done(BatchStats {
    next_cursor,
    scanned,
    deleted_entities,
    stale_index,
    skipped_live,
  }))
}

/// Reclaims expired keys for one physical database with default visibility checks.
///
/// Refuses to run on replica rotation spaces (`VALKEY_SPACE_ROTATION`) or with
/// an invalid wall-clock timestamp (`0` or `> i64::MAX`).
pub async fn reclaim_db_expired<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  now_ms: u64,
  cfg: ExpireReclaimCfg,
) -> CoreResult<ExpireReclaimOutcome, ExpireReclaimErr> {
  reclaim_db_expired_with(
    store,
    ExpireReclaimReq {
      head,
      now_ms,
      cfg,
      expected_gen: None,
      resume_cursor: None,
    },
  )
  .await
}

/// Reclaims expired keys using an explicit generation guard and optional resume cursor.
pub async fn reclaim_db_expired_with<K: KvStore>(
  store: &K,
  req: ExpireReclaimReq<'_>,
) -> CoreResult<ExpireReclaimOutcome, ExpireReclaimErr> {
  if req.head.space == VALKEY_SPACE_ROTATION {
    return Ok(ExpireReclaimOutcome::blocked(
      req.head,
      ExpireReclaimBlock::ReplicaSpace,
      Vec::new(),
    ));
  }
  if !is_valid_deadline(req.now_ms) {
    return Ok(ExpireReclaimOutcome::blocked(
      req.head,
      ExpireReclaimBlock::InvalidClock,
      Vec::new(),
    ));
  }
  if let Some(expected_gen) = req.expected_gen
    && req.head.org_gen != expected_gen
  {
    return Ok(ExpireReclaimOutcome::blocked(
      req.head,
      ExpireReclaimBlock::StaleGeneration,
      Vec::new(),
    ));
  }
  let prefix = expire_index_prefix(req.head);
  let end = expire_scan_end(req.head, req.now_ms);
  let mut cursor = match req.resume_cursor {
    None => prefix.to_vec(),
    Some(raw) => {
      if !raw.starts_with(prefix.as_slice()) {
        return Err(ExpireReclaimErr::InvalidCursor);
      }
      if raw >= end.as_slice() {
        return Ok(ExpireReclaimOutcome::empty_done(req.head));
      }
      raw.to_vec()
    }
  };
  let cfg = req.cfg.bounded();
  let mut outcome = ExpireReclaimOutcome {
    head: req.head,
    blocked: None,
    done: false,
    next_cursor: Vec::new(),
    batches: 0,
    scanned: 0,
    deleted_entities: 0,
    stale_index: 0,
    skipped_live: 0,
  };
  for _ in 0..cfg.max_batches {
    let mut completed = None;
    for _ in 0..RECLAIM_COMMIT_RETRY {
      match run_one_batch(store, req.head, &cursor, &end, req.now_ms, cfg.batch_keys).await? {
        BatchStep::Done(stats) => {
          completed = Some(stats);
          break;
        }
        BatchStep::Retry => {}
      }
    }
    let Some(stats) = completed else {
      outcome.blocked = Some(ExpireReclaimBlock::Busy);
      outcome.next_cursor = cursor;
      return Ok(outcome);
    };
    outcome.batches = outcome.batches.saturating_add(1);
    outcome.scanned = outcome.scanned.saturating_add(stats.scanned);
    outcome.deleted_entities = outcome
      .deleted_entities
      .saturating_add(stats.deleted_entities);
    outcome.stale_index = outcome.stale_index.saturating_add(stats.stale_index);
    outcome.skipped_live = outcome.skipped_live.saturating_add(stats.skipped_live);
    match stats.next_cursor {
      None => {
        outcome.done = true;
        outcome.next_cursor.clear();
        return Ok(outcome);
      }
      Some(next) => {
        cursor = next;
      }
    }
  }
  outcome.next_cursor = cursor;
  Ok(outcome)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Inserts or refreshes the expiry index entry for a live expiring key.
  ///
  /// Callers pass `expiry == 0` for persistent keys, which returns immediately
  /// with zero KV writes.
  pub(super) fn put_expire_index(
    &mut self,
    meta_key: &[u8],
    expiry: u64,
    target: IndexTarget,
  ) -> Result<()> {
    if expiry == 0
      || self.head.space == VALKEY_SPACE_ROTATION
      || parse_meta_key(meta_key)?.0.space == VALKEY_SPACE_ROTATION
    {
      return Ok(());
    }
    let index_key = encode_index_key(meta_key, expiry)?;
    self.put(index_key, target.encode())
  }

  /// Removes an existing expiry index entry when `expiry > 0`.
  pub(super) fn delete_expire_index(&mut self, meta_key: &[u8], expiry: u64) -> Result<()> {
    if expiry == 0
      || self.head.space == VALKEY_SPACE_ROTATION
      || parse_meta_key(meta_key)?.0.space == VALKEY_SPACE_ROTATION
    {
      return Ok(());
    }
    let index_key = encode_index_key(meta_key, expiry)?;
    self.delete(index_key)
  }

  /// Synchronizes the expiry index across a deadline transition (`old_expiry -> new_expiry`).
  ///
  /// When both deadlines are zero (persistent key), no index key is encoded or written.
  /// On primary writes (`self.now != 0`), an already-elapsed `new_expiry` is treated as
  /// deleted (`0`) so only the stale old index entry is removed.
  pub(super) fn sync_expire_index(
    &mut self,
    meta_key: &[u8],
    old_expiry: u64,
    new_expiry: u64,
    target: IndexTarget,
  ) -> Result<()> {
    let live_new = if new_expiry != 0 && self.now != 0 && new_expiry <= self.now {
      0
    } else {
      new_expiry
    };
    if old_expiry != 0 && old_expiry != live_new {
      self.delete_expire_index(meta_key, old_expiry)?;
    }
    if live_new != 0 {
      // Rewrite even when `old_expiry == live_new` so a replaced type or
      // collection instance id at the same deadline updates the index value.
      self.put_expire_index(meta_key, live_new, target)?;
    }
    Ok(())
  }
}
