//! Single-database `FLUSHDB [(ASYNC | SYNC)]` generation publication and bounded reclaim.
//!
//! Each logical database `(org, resource, db)` publishes its active physical
//! generation independently under `b'd' || resource || db`, leaving all other
//! databases in the same org and resource untouched.
//!
//! `FLUSHDB ASYNC` performs constant O(1) foreground KV work: it atomically
//! allocates a fresh high-bit generation from the dedicated flush allocator
//! (`b'h'`), rotates the DB slot, and persists a reclaim task
//! (`b'f' || resource || db || old_gen`).
//!
//! `FLUSHDB SYNC` performs the same atomic publish and then drives bounded
//! reclamation for that exact retired generation until completion (or stops
//! cleanly if aborted or blocked by active readers; the published empty
//! generation and durable reclaim task remain active for recovery).
//!
//! Note: when reclaiming the initial generation of `db == 0` where
//! `old_gen == resource`, `protect_functions` limits `delete_range` to `M..N`,
//! `V..W`, and `X..Y` so the persistent function directory at `b"Ffunctions"`
//! is preserved.

mod codec;

use anydb_base::{OrgId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, push_unique_fence,
};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
pub use codec::{
  DbSlot, FlushMode, FlushTask, check_flush_access, db_slot_key, flush_task_key, parse_flush_mode,
};
use codec::{
  FLUSH_BLOCKED, FLUSH_BUSY, FLUSH_CANCELED, FLUSH_GEN_BASE, decode_db_slot, decode_flush_gen,
  decode_flush_task, decode_reader_lease_pins, decode_task_identity, encode_db_slot,
  encode_flush_task, flush_gen_alloc_key, flush_task_prefix, flush_task_prefix_end,
  next_available_flush_gen, next_scan_cursor, reader_resource_end, reader_resource_prefix,
  reclaim_phase_bounds, validate_flush_resource, validate_gen, validate_org,
};
use hio_sync::AbortToken;

use crate::{Failure, Result, Session, replica::GenerationTracker, storage::OK};

const RECLAIM_MAX_BATCH_KEYS: usize = 1024;
const RECLAIM_MAX_BATCHES: usize = 64;
const RECLAIM_FENCE_RETRY: usize = 4;
const CONTROL_SCAN_PAGE: usize = 128;

/// Bounded work budget for one retired-database reclaim invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushReclaimCfg {
  /// Maximum keys scanned and deleted per reclaim batch.
  pub batch_keys: usize,
  /// Maximum batches executed by one reclaim invocation.
  pub max_batches: usize,
}

impl Default for FlushReclaimCfg {
  fn default() -> Self {
    Self {
      batch_keys: 256,
      max_batches: 8,
    }
  }
}

impl FlushReclaimCfg {
  fn bounded(self) -> Self {
    Self {
      batch_keys: self.batch_keys.clamp(1, RECLAIM_MAX_BATCH_KEYS),
      max_batches: self.max_batches.clamp(1, RECLAIM_MAX_BATCHES),
    }
  }
}

/// Reason a retired-database reclaim pass stopped without deleting keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushReclaimBlock {
  /// Target generation matches the database's currently active generation.
  Active,
  /// In-process or durable reader leases still pin the retired generation.
  Readers,
  /// Another reclaim task currently holds the flush task lock.
  Busy,
}

/// Target coordinates identifying one pending retired-database reclaim task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushTaskTarget {
  /// Owning organization identifier.
  pub org: OrgId,
  /// Resource identifier inside the organization.
  pub resource: u64,
  /// Logical database identifier.
  pub db: u64,
  /// Retired physical generation to reclaim.
  pub retired_gen: u64,
}

/// Summary of one bounded retired-database reclaim invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FlushReclaimOutcome {
  /// Logical database targeted by this invocation.
  pub db: u64,
  /// Retired physical generation targeted by this invocation.
  pub retired_gen: u64,
  /// Non-empty when protection rules or contention stopped reclamation early.
  pub blocked: Option<FlushReclaimBlock>,
  /// Whether the retired database range and task record are completely gone.
  pub done: bool,
  /// Number of batches completed in this invocation.
  pub batches: u32,
  /// Total keys deleted in this invocation.
  pub deleted: u64,
}

/// Summary of an atomic single-database `FLUSHDB` generation publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FlushPublishOutcome {
  /// Logical database rotated by this publish.
  pub db: u64,
  /// Previous physical generation queued for reclamation.
  pub retired_gen: u64,
  /// Newly published active physical generation.
  pub active_gen: u64,
  /// New monotonic flush epoch written to the database slot.
  pub epoch: u64,
}

enum BatchOutcome {
  Continue { deleted: u64 },
  Done { deleted: u64 },
  EmptyMore,
  Blocked(FlushReclaimBlock),
}

/// Loads the published active generation slot of one logical database, if flushed before.
pub async fn load_db_slot<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  db: u64,
) -> Result<Option<DbSlot>> {
  validate_org(org)?;
  let raw = store
    .get(&db_slot_key(org, resource, db), None, None)
    .await?;
  raw.as_deref().map(decode_db_slot).transpose()
}

/// Resolves the active physical [`ValkeyDbHead`] for a session command.
///
/// Replica spaces (`VALKEY_SPACE_ROTATION`) follow their replicated checkpoint
/// generation directly without reading primary database flush slots.
pub async fn resolve_db_head<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  resource: u64,
) -> Result<ValkeyDbHead> {
  if head.space == VALKEY_SPACE_ROTATION {
    return Ok(head);
  }
  let Some(slot) = load_db_slot(store, head.org_id, resource, head.db_id).await? else {
    return Ok(head);
  };
  Ok(ValkeyDbHead::new(
    head.org_id,
    slot.active_gen,
    head.space,
    head.db_id,
  ))
}

/// Atomically rotates one logical database to a fresh empty generation in O(1) KV ops.
pub async fn publish_flush_db<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  db: u64,
  fallback_gen: u64,
) -> Result<FlushPublishOutcome> {
  validate_org(org)?;
  validate_flush_resource(resource)?;
  validate_gen(fallback_gen)?;
  let slot_k = db_slot_key(org, resource, db);
  let alloc_k = flush_gen_alloc_key(org);
  let mut txn = store.begin(None).await?;
  let lock_keys: [&[u8]; 2] = [slot_k.as_slice(), alloc_k.as_slice()];
  match txn
    .lock_keys(
      &lock_keys,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
  {
    Ok(()) => {}
    Err(KvErr::KeyLocked) => {
      let _ = txn.rollback().await;
      return Err(FLUSH_BUSY);
    }
    Err(_) => {
      let _ = txn.rollback().await;
      return Err(Failure::Storage);
    }
  }
  let res = async {
    let current = txn
      .get(&slot_k, None)
      .await?
      .as_deref()
      .map(decode_db_slot)
      .transpose()?;
    let (old_gen, old_epoch) = match current {
      Some(slot) => (slot.active_gen, slot.epoch),
      None => (fallback_gen, 0),
    };
    validate_gen(old_gen)?;
    let new_epoch = old_epoch.checked_add(1).ok_or(Failure::Storage)?;
    let last_alloc = match txn.get(&alloc_k, None).await? {
      None => FLUSH_GEN_BASE,
      Some(raw) => decode_flush_gen(&raw)?,
    };
    let new_gen = next_available_flush_gen(last_alloc, resource, old_gen)?;
    let task_k = flush_task_key(org, resource, db, old_gen);
    let task = FlushTask {
      db_id: db,
      retired_gen: old_gen,
      protect_functions: db == 0 && old_gen == resource,
      phase: 0,
      deleted: 0,
      cursor: Vec::new(),
    };
    let mut fences = Vec::new();
    push_unique_fence(store, &mut fences, &alloc_k)?;
    txn.put(alloc_k, new_gen.to_be_bytes().to_vec())?;
    push_unique_fence(store, &mut fences, &slot_k)?;
    txn.put(
      slot_k,
      encode_db_slot(DbSlot {
        active_gen: new_gen,
        epoch: new_epoch,
      }),
    )?;
    push_unique_fence(store, &mut fences, &task_k)?;
    txn.put(task_k, encode_flush_task(&task))?;
    Ok((
      FlushPublishOutcome {
        db,
        retired_gen: old_gen,
        active_gen: new_gen,
        epoch: new_epoch,
      },
      fences,
    ))
  }
  .await;
  match res {
    Ok((outcome, fences)) => {
      txn.commit(&fences, None).await?;
      Ok(outcome)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

async fn has_live_reader_lease<T: KvTxn>(
  txn: &T,
  org: OrgId,
  resource: u64,
  retired_gen: u64,
  now_ms: u64,
) -> Result<bool> {
  let start = reader_resource_prefix(org, resource);
  let end = reader_resource_end(org, resource);
  let mut cursor = start;
  let mut batch = KvBatch::new();
  loop {
    let status = txn
      .scan_into(
        &KeyRange::forward(cursor, end.clone(), CONTROL_SCAN_PAGE),
        &mut batch,
        None,
      )
      .await?;
    for (_, val) in batch.iter() {
      let (expire_ms, gens) = decode_reader_lease_pins(val)?;
      if expire_ms > now_ms && gens.contains(&retired_gen) {
        return Ok(true);
      }
    }
    match status {
      ScanStatus::Exhausted => return Ok(false),
      ScanStatus::More(_) => {
        let Some((last_key, _)) = batch.iter().last() else {
          return Err(Failure::Storage);
        };
        let next = next_scan_cursor(last_key);
        if next >= end {
          return Ok(false);
        }
        cursor = next;
      }
    }
  }
}

async fn delete_data_range<K: KvStore>(store: &K, start: &[u8], end: &[u8]) -> Result<u64> {
  if start >= end {
    return Ok(0);
  }
  for _ in 0..RECLAIM_FENCE_RETRY {
    let fence = store.shard_fence(start)?;
    match store.delete_range(&[fence], start, end, None).await {
      Ok(removed) => return Ok(removed),
      Err(KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }) => {}
      Err(_) => return Err(Failure::Storage),
    }
  }
  Err(Failure::Storage)
}

async fn run_reclaim_batch<K: KvStore>(
  store: &K,
  target: FlushTaskTarget,
  now_ms: u64,
  tracker: Option<&GenerationTracker>,
  batch_keys: usize,
) -> Result<BatchOutcome> {
  let task_k = flush_task_key(target.org, target.resource, target.db, target.retired_gen);
  let slot_k = db_slot_key(target.org, target.resource, target.db);
  let mut txn = store.begin(None).await?;
  let lock_keys: [&[u8]; 1] = [task_k.as_slice()];
  match txn
    .lock_keys(
      &lock_keys,
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
  {
    Ok(()) => {}
    Err(KvErr::KeyLocked) => {
      let _ = txn.rollback().await;
      return Ok(BatchOutcome::Blocked(FlushReclaimBlock::Busy));
    }
    Err(_) => {
      let _ = txn.rollback().await;
      return Err(Failure::Storage);
    }
  }
  let res = async {
    let Some(raw_task) = txn.get(&task_k, None).await? else {
      return Ok((BatchOutcome::Done { deleted: 0 }, Vec::new()));
    };
    let mut task = decode_flush_task(target.db, target.retired_gen, &raw_task)?;
    let active_gen = txn
      .get(&slot_k, None)
      .await?
      .as_deref()
      .map(decode_db_slot)
      .transpose()?
      .map(|slot| slot.active_gen);
    if active_gen == Some(target.retired_gen) {
      return Ok((BatchOutcome::Blocked(FlushReclaimBlock::Active), Vec::new()));
    }
    if tracker.is_some_and(|t| t.reader_count(target.retired_gen) > 0)
      || has_live_reader_lease(
        &txn,
        target.org,
        target.resource,
        target.retired_gen,
        now_ms,
      )
      .await?
    {
      return Ok((
        BatchOutcome::Blocked(FlushReclaimBlock::Readers),
        Vec::new(),
      ));
    }
    let head = ValkeyDbHead::new(
      target.org,
      target.retired_gen,
      VALKEY_SPACE_IDENTITY,
      target.db,
    );
    let Some((range_start, range_end)) =
      reclaim_phase_bounds(head, task.protect_functions, task.phase)
    else {
      let mut fences = Vec::new();
      push_unique_fence(store, &mut fences, &task_k)?;
      txn.delete(task_k)?;
      return Ok((BatchOutcome::Done { deleted: 0 }, fences));
    };
    let cursor = if task.cursor.is_empty() {
      range_start.clone()
    } else {
      task.cursor.clone()
    };
    if cursor < range_start || cursor > range_end {
      return Err(Failure::Storage);
    }
    let mut scan_batch = KvBatch::new();
    let status = txn
      .scan_into(
        &KeyRange::forward(cursor.clone(), range_end.clone(), batch_keys),
        &mut scan_batch,
        None,
      )
      .await?;
    let (removed, done) = if scan_batch.is_empty() {
      match status {
        ScanStatus::Exhausted => {
          task.phase = task.phase.saturating_add(1);
          task.cursor.clear();
          let more_phases =
            reclaim_phase_bounds(head, task.protect_functions, task.phase).is_some();
          (0, !more_phases)
        }
        ScanStatus::More(_) => {
          return Ok((BatchOutcome::EmptyMore, Vec::new()));
        }
      }
    } else {
      let boundary = match status {
        ScanStatus::Exhausted => range_end.clone(),
        ScanStatus::More(_) => {
          let Some((last_key, _)) = scan_batch.iter().last() else {
            return Err(Failure::Storage);
          };
          let next = next_scan_cursor(last_key);
          next.min(range_end.clone())
        }
      };
      let removed = delete_data_range(store, &cursor, &boundary).await?;
      task.deleted = task.deleted.saturating_add(removed);
      if boundary >= range_end || matches!(status, ScanStatus::Exhausted) {
        task.phase = task.phase.saturating_add(1);
        task.cursor.clear();
        let more_phases = reclaim_phase_bounds(head, task.protect_functions, task.phase).is_some();
        (removed, !more_phases)
      } else {
        task.cursor = boundary;
        (removed, false)
      }
    };
    let mut fences = Vec::new();
    push_unique_fence(store, &mut fences, &task_k)?;
    if done {
      txn.delete(task_k)?;
      Ok((BatchOutcome::Done { deleted: removed }, fences))
    } else {
      txn.put(task_k, encode_flush_task(&task))?;
      Ok((BatchOutcome::Continue { deleted: removed }, fences))
    }
  }
  .await;
  match res {
    Ok((outcome, fences)) => {
      if fences.is_empty() {
        let _ = txn.rollback().await;
      } else {
        txn.commit(&fences, None).await?;
      }
      Ok(outcome)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

/// Reclaims one retired database generation using bounded batches.
pub async fn reclaim_retired_db<K: KvStore>(
  store: &K,
  target: FlushTaskTarget,
  now_ms: u64,
  tracker: Option<&GenerationTracker>,
  cfg: FlushReclaimCfg,
) -> Result<FlushReclaimOutcome> {
  validate_org(target.org)?;
  validate_gen(target.retired_gen)?;
  let cfg = cfg.bounded();
  let mut outcome = FlushReclaimOutcome {
    db: target.db,
    retired_gen: target.retired_gen,
    blocked: None,
    done: false,
    batches: 0,
    deleted: 0,
  };
  for _ in 0..cfg.max_batches {
    match run_reclaim_batch(store, target, now_ms, tracker, cfg.batch_keys).await? {
      BatchOutcome::Continue { deleted } => {
        outcome.batches = outcome.batches.saturating_add(1);
        outcome.deleted = outcome.deleted.saturating_add(deleted);
      }
      BatchOutcome::Done { deleted } => {
        outcome.batches = outcome.batches.saturating_add(1);
        outcome.deleted = outcome.deleted.saturating_add(deleted);
        outcome.done = true;
        return Ok(outcome);
      }
      BatchOutcome::EmptyMore => {}
      BatchOutcome::Blocked(reason) => {
        outcome.blocked = Some(reason);
        return Ok(outcome);
      }
    }
  }
  Ok(outcome)
}

/// Lists all unfinished retired-database reclaim tasks belonging to `(org, resource)`.
pub async fn list_flush_tasks<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
) -> Result<Vec<FlushTask>> {
  validate_org(org)?;
  let prefix = flush_task_prefix(org, resource);
  let end = flush_task_prefix_end(org, resource);
  let mut cursor = prefix.clone();
  let mut batch = KvBatch::new();
  let mut out = Vec::new();
  loop {
    let status = store
      .scan_into(
        &KeyRange::forward(cursor, end.clone(), CONTROL_SCAN_PAGE),
        None,
        &mut batch,
        None,
      )
      .await?;
    for (raw_key, raw_val) in batch.iter() {
      let Some((db_id, retired_gen)) = decode_task_identity(&prefix, raw_key) else {
        continue;
      };
      out.push(decode_flush_task(db_id, retired_gen, raw_val)?);
    }
    match status {
      ScanStatus::Exhausted => return Ok(out),
      ScanStatus::More(_) => {
        let Some((last_key, _)) = batch.iter().last() else {
          return Err(Failure::Storage);
        };
        let next = next_scan_cursor(last_key);
        if next >= end {
          return Ok(out);
        }
        cursor = next;
      }
    }
  }
}

/// Reclaims every pending retired-database task belonging to `(org, resource)`.
pub async fn reclaim_pending_dbs<K: KvStore>(
  store: &K,
  org: OrgId,
  resource: u64,
  now_ms: u64,
  tracker: Option<&GenerationTracker>,
  cfg: FlushReclaimCfg,
) -> Result<Vec<FlushReclaimOutcome>> {
  let tasks = list_flush_tasks(store, org, resource).await?;
  let mut out = Vec::with_capacity(tasks.len());
  for task in tasks {
    let target = FlushTaskTarget {
      org,
      resource,
      db: task.db_id,
      retired_gen: task.retired_gen,
    };
    out.push(reclaim_retired_db(store, target, now_ms, tracker, cfg).await?);
  }
  Ok(out)
}

/// Executes `FLUSHDB [(ASYNC | SYNC)]` and advances `session.generation` to the new active slot.
pub async fn exec_flush_db_session<K: KvStore>(
  store: &K,
  session: &mut Session,
  args: &[CmdArg<'_>],
  tracker: Option<&GenerationTracker>,
  abort: &AbortToken,
) -> Result<Reply> {
  check_flush_access(&session.access)?;
  let mode = parse_flush_mode(args)?;
  let published = publish_flush_db(
    store,
    session.org,
    session.resource.get(),
    session.db,
    session.generation,
  )
  .await?;
  session.generation = published.active_gen;
  if matches!(mode, FlushMode::Async) {
    return Ok(Reply::status(OK));
  }
  let target = FlushTaskTarget {
    org: session.org,
    resource: session.resource.get(),
    db: published.db,
    retired_gen: published.retired_gen,
  };
  let cfg = FlushReclaimCfg::default();
  loop {
    if abort.check().is_err() {
      return Err(FLUSH_CANCELED);
    }
    let outcome = reclaim_retired_db(store, target, now_ms(), tracker, cfg).await?;
    if outcome.done {
      return Ok(Reply::status(OK));
    }
    if outcome.blocked.is_some() || outcome.batches == 0 {
      return Err(FLUSH_BLOCKED);
    }
  }
}

/// Executes `FLUSHDB [(ASYNC | SYNC)]` with default reclaim settings.
pub async fn exec_flush_db<K: KvStore>(
  store: &K,
  session: &Session,
  args: &[CmdArg<'_>],
  tracker: Option<&GenerationTracker>,
  abort: &AbortToken,
) -> Result<Reply> {
  exec_flush_db_with_cfg(
    store,
    session,
    args,
    tracker,
    FlushReclaimCfg::default(),
    abort,
  )
  .await
}

/// Executes `FLUSHDB [(ASYNC | SYNC)]` using an explicit bounded reclaim configuration.
///
/// In `SYNC` mode, the empty generation is published before reclamation runs;
/// if canceled or blocked, the new generation and reclaim task stay durable.
async fn exec_flush_db_with_cfg<K: KvStore>(
  store: &K,
  session: &Session,
  args: &[CmdArg<'_>],
  tracker: Option<&GenerationTracker>,
  cfg: FlushReclaimCfg,
  abort: &AbortToken,
) -> Result<Reply> {
  check_flush_access(&session.access)?;
  let mode = parse_flush_mode(args)?;
  let published = publish_flush_db(
    store,
    session.org,
    session.resource.get(),
    session.db,
    session.generation,
  )
  .await?;
  if matches!(mode, FlushMode::Async) {
    return Ok(Reply::status(OK));
  }
  let target = FlushTaskTarget {
    org: session.org,
    resource: session.resource.get(),
    db: published.db,
    retired_gen: published.retired_gen,
  };
  loop {
    if abort.check().is_err() {
      return Err(FLUSH_CANCELED);
    }
    let outcome = reclaim_retired_db(store, target, now_ms(), tracker, cfg).await?;
    if outcome.done {
      return Ok(Reply::status(OK));
    }
    if outcome.blocked.is_some() || outcome.batches == 0 {
      return Err(FLUSH_BLOCKED);
    }
  }
}
