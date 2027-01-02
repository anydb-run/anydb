//! Bounded reclaim of replica generations.

use anydb_base::{OrgId, now_ms};
use anydb_ddl::valkey_gen_range;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, WriteCond,
  WriteItem, WriteOp, push_unique_fence,
};
use anydb_valkey_repl::{Error, Result};

use super::{
  control_key,
  gc_codec::{
    GenerationInfo, GenerationState, ReclaimBlock, ReclaimProgress, decode_lifecycle,
    decode_position_generation, decode_progress, encode_lifecycle, encode_progress, lifecycle_key,
    progress_key,
  },
  gc_tracker::GenerationTracker,
  lease::lease_live_in_txn,
  position_key,
  reader::reader_pins_in_txn,
  staging_key, storage,
};
use crate::storage::after_key;

/// Bounded work budget of one reclaim invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReclaimCfg {
  /// Maximum keys scanned and removed in one deletion batch.
  pub batch_keys: usize,
  /// Maximum deletion batches executed by one invocation.
  pub max_batches: usize,
}

/// Alias matching the crate's configuration naming style.
pub type ReclaimConfig = ReclaimCfg;

impl Default for ReclaimCfg {
  fn default() -> Self {
    Self {
      batch_keys: 64,
      max_batches: 4,
    }
  }
}

impl ReclaimCfg {
  fn bounded(self) -> Self {
    Self {
      batch_keys: self.batch_keys.clamp(1, RECLAIM_MAX_BATCH_KEYS),
      max_batches: self.max_batches.clamp(1, RECLAIM_MAX_BATCHES),
    }
  }
}

/// Result of one bounded reclaim invocation for a single generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReclaimOutcome {
  /// Generation examined by this invocation.
  pub generation: u64,
  /// Set when protection rules skipped this generation.
  pub blocked: Option<ReclaimBlock>,
  /// Durable progress after this invocation.
  pub progress: ReclaimProgress,
  /// Number of deletion batches executed by this invocation.
  pub batches: u32,
  /// Number of live keys removed by this invocation.
  pub deleted: u64,
}

impl ReclaimOutcome {
  /// Whether the generation has no remaining data once this invocation returns.
  #[inline]
  pub const fn is_done(&self) -> bool {
    self.blocked.is_none() && self.progress.done
  }
}

const RECLAIM_SCAN_PAGE: usize = 128;
const RECLAIM_FENCE_RETRY: usize = 4;
const RECLAIM_MAX_BATCH_KEYS: usize = 1024;
const RECLAIM_MAX_BATCHES: usize = 64;

fn validate_org(org: OrgId) -> Result<()> {
  (org.get() != 0).then_some(()).ok_or(Error::Corrupt)
}

fn validate_target(org: OrgId, generation: u64) -> Result<()> {
  validate_org(org)?;
  let bad = matches!(generation, 0 | u64::MAX);
  (!bad).then_some(()).ok_or(Error::Corrupt)
}

fn outcome_blocked(
  generation: u64,
  blocked: ReclaimBlock,
  progress: ReclaimProgress,
) -> ReclaimOutcome {
  ReclaimOutcome {
    generation,
    blocked: Some(blocked),
    progress,
    batches: 0,
    deleted: 0,
  }
}

fn outcome_done(generation: u64) -> ReclaimOutcome {
  ReclaimOutcome {
    generation,
    blocked: None,
    progress: ReclaimProgress {
      done: true,
      cursor: Vec::new(),
      deleted: 0,
    },
    batches: 0,
    deleted: 0,
  }
}

async fn rollback_best_effort<T: KvTxn>(txn: T) {
  // reason: best-effort rollback before returning the primary outcome or error
  let _ = txn.rollback().await;
}

async fn outcome_busy<K: KvStore>(s: &K, o: OrgId, g: u64) -> Result<ReclaimOutcome> {
  let p = load_reclaim_progress(s, o, g).await?.unwrap_or_default();
  Ok(outcome_blocked(g, ReclaimBlock::Busy, p))
}

/// Loads durable lifecycle metadata for one generation.
pub async fn load_generation<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
) -> Result<Option<GenerationInfo>> {
  validate_target(org, generation)?;
  let raw = store
    .get(&lifecycle_key(org, generation), None, None)
    .await
    .map_err(storage)?;
  raw.as_deref().map_or(Ok(None), |raw| {
    let (state, resource) = decode_lifecycle(raw)?;
    Ok(Some(GenerationInfo {
      generation,
      resource,
      state,
    }))
  })
}

/// Lists every recorded generation of one org.
pub async fn list_generation_info<K: KvStore>(
  store: &K,
  org: OrgId,
) -> Result<Vec<GenerationInfo>> {
  let generation_li = list_generations(store, org).await?;
  let mut out = Vec::with_capacity(generation_li.len());
  for generation in generation_li {
    if let Some(info) = load_generation(store, org, generation).await? {
      out.push(info);
    }
  }
  Ok(out)
}

/// Loads durable reclaim progress for one generation.
pub async fn load_reclaim_progress<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
) -> Result<Option<ReclaimProgress>> {
  validate_target(org, generation)?;
  let raw = store
    .get(&progress_key(org, generation), None, None)
    .await
    .map_err(storage)?;
  raw
    .as_deref()
    .map_or(Ok(None), |raw| Ok(Some(decode_progress(raw)?)))
}

/// Reclaims one retired or abandoned generation with bounded batches.
///
/// The current visible generation, actively staging receivers and pinned
/// readers are never deleted. A staging generation is atomically marked
/// `Reclaiming` before any deletion so receivers can no longer publish it.
/// Durable progress lets a caller resume after an interruption without
/// repeating completed work.
pub async fn reclaim_generation<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  tracker: &GenerationTracker,
  cfg: ReclaimCfg,
) -> Result<ReclaimOutcome> {
  validate_target(org, generation)?;
  let meta_key = lifecycle_key(org, generation);
  let Some(raw) = store.get(&meta_key, None, None).await.map_err(storage)? else {
    return Ok(outcome_done(generation));
  };
  let (_, resource) = decode_lifecycle(&raw)?;
  let position = position_key(org, resource);
  if let Some(outcome) =
    prepare_reclaim(store, org, generation, &meta_key, &position, tracker).await?
  {
    return Ok(outcome);
  }
  let mut txn = store.begin(None).await.map_err(storage)?;
  let lock_key_li: [&[u8]; 2] = [meta_key.as_slice(), position.as_slice()];
  let locked = txn
    .lock_keys(
      &lock_key_li,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await;
  match locked {
    Ok(()) => reclaim_locked(store, org, generation, txn, tracker, cfg).await,
    Err(KvErr::KeyLocked) => {
      rollback_best_effort(txn).await;
      outcome_busy(store, org, generation).await
    }
    Err(err) => {
      rollback_best_effort(txn).await;
      Err(storage(err))
    }
  }
}

/// Reclaims every recorded generation of one org with the same bounded budget.
pub async fn reclaim_generations<K: KvStore>(
  store: &K,
  org: OrgId,
  tracker: &GenerationTracker,
  cfg: ReclaimCfg,
) -> Result<Vec<ReclaimOutcome>> {
  validate_org(org)?;
  let generation_li = list_generations(store, org).await?;
  let mut out = Vec::with_capacity(generation_li.len());
  for generation in generation_li {
    out.push(reclaim_generation(store, org, generation, tracker, cfg).await?);
  }
  Ok(out)
}

/// Whether the resource's receiver still fills `generation`.
///
/// A staging marker only protects its generation while the single-writer lease
/// of the resource is live; after a crash the marker outlives the lease and the
/// half-written generation becomes an orphan.
async fn staging_active_in_txn<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  generation: u64,
  now: u64,
) -> Result<bool> {
  let key = staging_key(org, resource);
  let Some(raw) = txn.get(&key, None).await.map_err(storage)? else {
    return Ok(false);
  };
  let marker: [u8; 8] = raw.try_into().map_err(|_| Error::Corrupt)?;
  if u64::from_be_bytes(marker) != generation {
    return Ok(false);
  }
  lease_live_in_txn(txn, org, resource, now).await
}

async fn block_reason<T: KvTxn>(
  txn: &T,
  org: OrgId,
  generation: u64,
  state: GenerationState,
  resource: u64,
  tracker: &GenerationTracker,
) -> Result<Option<ReclaimBlock>> {
  let pos_key = position_key(org, resource);
  let position = txn.get(&pos_key, None).await.map_err(storage)?;
  let visible = state == GenerationState::Visible
    || match position.as_deref() {
      Some(raw) => decode_position_generation(raw).map_or(true, |current| current == generation),
      None => false,
    };
  if visible {
    return Ok(Some(ReclaimBlock::Visible));
  }
  let now = now_ms();
  let active = tracker.staging_count(generation) > 0
    || (state == GenerationState::Staging
      && staging_active_in_txn(txn, org, resource, generation, now).await?);
  let staging = matches!(
    state,
    GenerationState::Staging | GenerationState::Reclaiming
  );
  if active && staging {
    return Ok(Some(ReclaimBlock::Staging));
  }
  if tracker.reader_count(generation) > 0 {
    return Ok(Some(ReclaimBlock::Readers));
  }
  if reader_pins_in_txn(txn, org, resource, generation, now).await? {
    return Ok(Some(ReclaimBlock::Readers));
  }
  Ok(None)
}

enum Prepare {
  Outcome(ReclaimOutcome),
  Ready,
  Transition(u64),
}

async fn prepare_meta<T: KvTxn>(
  txn: &T,
  org: OrgId,
  generation: u64,
  meta_key: &[u8],
  tracker: &GenerationTracker,
) -> Result<Prepare> {
  let Some(raw) = txn.get(meta_key, None).await.map_err(storage)? else {
    return Ok(Prepare::Outcome(outcome_done(generation)));
  };
  let (state, resource) = decode_lifecycle(&raw)?;
  let (start, _) = valkey_gen_range(org.get(), generation);
  let stored = txn
    .get(&progress_key(org, generation), None)
    .await
    .map_err(storage)?;
  let progress = if let Some(raw) = stored.as_deref() {
    decode_progress(raw)?
  } else {
    ReclaimProgress {
      cursor: start,
      ..Default::default()
    }
  };
  if let Some(blocked) = block_reason(txn, org, generation, state, resource, tracker).await? {
    return Ok(Prepare::Outcome(outcome_blocked(
      generation, blocked, progress,
    )));
  }
  if progress.done {
    return Ok(Prepare::Outcome(ReclaimOutcome {
      generation,
      blocked: None,
      progress,
      batches: 0,
      deleted: 0,
    }));
  }
  if state == GenerationState::Staging {
    return Ok(Prepare::Transition(resource));
  }
  Ok(Prepare::Ready)
}

async fn prepare_reclaim<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  meta_key: &[u8],
  position: &[u8],
  tracker: &GenerationTracker,
) -> Result<Option<ReclaimOutcome>> {
  let mut txn = store.begin(None).await.map_err(storage)?;
  let lock_key_li: [&[u8]; 2] = [meta_key, position];
  match txn
    .lock_keys(
      &lock_key_li,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
  {
    Ok(()) => {}
    Err(KvErr::KeyLocked) => {
      rollback_best_effort(txn).await;
      return Ok(Some(outcome_busy(store, org, generation).await?));
    }
    Err(err) => {
      rollback_best_effort(txn).await;
      return Err(storage(err));
    }
  }
  let prepared = prepare_meta(&txn, org, generation, meta_key, tracker).await;
  match prepared {
    Ok(Prepare::Outcome(outcome)) => {
      rollback_best_effort(txn).await;
      Ok(Some(outcome))
    }
    Ok(Prepare::Ready) => {
      rollback_best_effort(txn).await;
      Ok(None)
    }
    Ok(Prepare::Transition(resource)) => {
      let value = match encode_lifecycle(GenerationState::Reclaiming, resource) {
        Ok(value) => value,
        Err(err) => {
          rollback_best_effort(txn).await;
          return Err(err);
        }
      };
      txn.put(meta_key.to_vec(), value).map_err(storage)?;
      let fence = store.shard_fence(meta_key).map_err(storage)?;
      txn.commit(&[fence], None).await.map_err(storage)?;
      Ok(None)
    }
    Err(err) => {
      rollback_best_effort(txn).await;
      Err(err)
    }
  }
}

async fn finish_reclaimed_generation<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  mut txn: K::Txn,
) -> Result<()> {
  let meta_key = lifecycle_key(org, generation);
  let q_key = progress_key(org, generation);
  let mut fences = Vec::new();
  if let Err(err) = push_unique_fence(store, &mut fences, &meta_key)
    .and_then(|()| push_unique_fence(store, &mut fences, &q_key))
  {
    rollback_best_effort(txn).await;
    return Err(storage(err));
  }
  if let Err(err) = txn.delete(meta_key).and_then(|()| txn.delete(q_key)) {
    rollback_best_effort(txn).await;
    return Err(storage(err));
  }
  txn.commit(&fences, None).await.map_err(storage)?;
  Ok(())
}

async fn reclaim_locked<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  txn: K::Txn,
  tracker: &GenerationTracker,
  cfg: ReclaimCfg,
) -> Result<ReclaimOutcome> {
  let meta_key = lifecycle_key(org, generation);
  let Some(raw) = (match txn.get(&meta_key, None).await {
    Ok(raw) => raw,
    Err(err) => {
      rollback_best_effort(txn).await;
      return Err(storage(err));
    }
  }) else {
    rollback_best_effort(txn).await;
    return Ok(outcome_done(generation));
  };
  let (state, resource) = match decode_lifecycle(&raw) {
    Ok(pair) => pair,
    Err(err) => {
      rollback_best_effort(txn).await;
      return Err(err);
    }
  };
  let (start, end) = valkey_gen_range(org.get(), generation);
  let stored = match txn.get(&progress_key(org, generation), None).await {
    Ok(stored) => stored,
    Err(err) => {
      rollback_best_effort(txn).await;
      return Err(storage(err));
    }
  };
  let mut progress = match stored.as_deref() {
    Some(raw) => match decode_progress(raw) {
      Ok(progress) => progress,
      Err(err) => {
        rollback_best_effort(txn).await;
        return Err(err);
      }
    },
    None => ReclaimProgress {
      done: false,
      cursor: start.clone(),
      deleted: 0,
    },
  };
  if progress.cursor.is_empty() {
    progress.cursor = start.clone();
  }
  if progress.cursor < start || progress.cursor > end {
    rollback_best_effort(txn).await;
    return Err(Error::Corrupt);
  }
  match block_reason(&txn, org, generation, state, resource, tracker).await {
    Ok(Some(blocked)) => {
      rollback_best_effort(txn).await;
      return Ok(outcome_blocked(generation, blocked, progress));
    }
    Ok(None) => {}
    Err(err) => {
      rollback_best_effort(txn).await;
      return Err(err);
    }
  }
  if progress.done {
    finish_reclaimed_generation(store, org, generation, txn).await?;
    return Ok(ReclaimOutcome {
      generation,
      blocked: None,
      progress,
      batches: 0,
      deleted: 0,
    });
  }
  let cfg = cfg.bounded();
  let batch_keys = cfg.batch_keys;
  let max_batches = cfg.max_batches;
  let mut batch_count = 0_usize;
  let mut total_deleted = 0_u64;
  let mut batch = KvBatch::new();
  while batch_count < max_batches {
    let range = KeyRange::forward(progress.cursor.clone(), end.clone(), batch_keys);
    let status = match txn.scan_into(&range, &mut batch, None).await {
      Ok(status) => status,
      Err(err) => {
        rollback_best_effort(txn).await;
        return Err(storage(err));
      }
    };
    if batch.is_empty() {
      if matches!(status, ScanStatus::More(_)) {
        rollback_best_effort(txn).await;
        return Err(Error::Corrupt);
      }
      progress.cursor = end.clone();
      progress.done = true;
      finish_reclaimed_generation(store, org, generation, txn).await?;
      return Ok(ReclaimOutcome {
        generation,
        blocked: None,
        progress,
        batches: saturating_u32(batch_count),
        deleted: total_deleted,
      });
    }
    let Some(last_key) = batch.iter().last().map(|(raw_key, _)| raw_key) else {
      rollback_best_effort(txn).await;
      return Err(Error::Corrupt);
    };
    let exhausted = matches!(status, ScanStatus::Exhausted);
    let mut boundary = after_key(last_key);
    if boundary > end {
      boundary = end.clone();
    }
    let removed = match delete_data_range(store, &progress.cursor, &boundary).await {
      Ok(removed) => removed,
      Err(err) => {
        rollback_best_effort(txn).await;
        return Err(err);
      }
    };
    progress.deleted = progress.deleted.saturating_add(removed);
    total_deleted = total_deleted.saturating_add(removed);
    batch_count += 1;
    if boundary >= end || exhausted {
      progress.cursor = end.clone();
      progress.done = true;
      finish_reclaimed_generation(store, org, generation, txn).await?;
      return Ok(ReclaimOutcome {
        generation,
        blocked: None,
        progress,
        batches: saturating_u32(batch_count),
        deleted: total_deleted,
      });
    }
    progress.cursor = boundary;
    if let Err(err) = persist_progress(store, org, generation, &progress).await {
      rollback_best_effort(txn).await;
      return Err(err);
    }
  }
  rollback_best_effort(txn).await;
  Ok(ReclaimOutcome {
    generation,
    blocked: None,
    progress,
    batches: saturating_u32(batch_count),
    deleted: total_deleted,
  })
}

fn saturating_u32(val: usize) -> u32 {
  let Ok(n) = u32::try_from(val) else {
    return u32::MAX;
  };
  n
}

async fn list_generations<K: KvStore>(store: &K, org: OrgId) -> Result<Vec<u64>> {
  validate_org(org)?;
  let txn = store.begin(None).await.map_err(storage)?;
  let result = scan_lifecycle(&txn, org).await;
  let _ = txn.rollback().await;
  result
}

async fn scan_lifecycle<T: KvTxn>(txn: &T, org: OrgId) -> Result<Vec<u64>> {
  let begin = control_key(org, b'l');
  let end = control_key(org, b'm');
  let mut cursor = begin.clone();
  let mut batch = KvBatch::new();
  let mut out = Vec::new();
  loop {
    let range = KeyRange::forward(cursor.clone(), end.clone(), RECLAIM_SCAN_PAGE);
    let status = txn
      .scan_into(&range, &mut batch, None)
      .await
      .map_err(storage)?;
    let mut last_key = None;
    for (raw_key, val) in batch.iter() {
      let raw = raw_key
        .strip_prefix(begin.as_slice())
        .ok_or(Error::Corrupt)?;
      let word: [u8; 8] = raw.try_into().map_err(|_| Error::Corrupt)?;
      let generation = u64::from_be_bytes(word);
      if matches!(generation, 0 | u64::MAX) {
        return Err(Error::Corrupt);
      }
      decode_lifecycle(val)?;
      out.push(generation);
      last_key = Some(raw_key);
    }
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = last_key.ok_or(Error::Corrupt)?;
        cursor = after_key(last);
        if cursor >= end {
          break;
        }
      }
    }
  }
  Ok(out)
}

async fn persist_progress<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  progress: &ReclaimProgress,
) -> Result<()> {
  let key = progress_key(org, generation);
  let fence = store.shard_fence(&key).map_err(storage)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(encode_progress(progress)?),
    cond: WriteCond::None,
  };
  store
    .write_batch(&[fence], &[item], None)
    .await
    .map_err(storage)?;
  Ok(())
}

async fn delete_data_range<K: KvStore>(store: &K, start: &[u8], end: &[u8]) -> Result<u64> {
  if start >= end {
    return Ok(0);
  }
  for _ in 0..RECLAIM_FENCE_RETRY {
    let fence = store.shard_fence(start).map_err(storage)?;
    match store.delete_range(&[fence], start, end, None).await {
      Ok(count) => return Ok(count),
      Err(KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }) => {}
      Err(err) => return Err(storage(err)),
    }
  }
  Err(Error::Link("reclaim shard fence changed repeatedly"))
}
