//! R03 `KvUsageStore` over `KvRelEngine` / `KvStore` with bounded sorted blind puts.

use core::{array, cell::Cell, result::Result as CoreResult, time::Duration};

use anydb_base::{
  KeyRange, TimeoutBudget, TimeoutKind, Tso,
  hio_ctrl::{ExpBackoff, cas_backoff_wait},
  now_instant,
};
use anydb_rel_sys::{
  TenantRow, UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow, UsageMetaDeltaRowKey, UsagePubRow,
  UsagePubRowKey, UsageRollupRow, UsageRollupRowKey,
};
use anydb_spi_kv::{KeyRange as SpiKeyRange, KvErr, KvStore, KvTxn, ShardFence, WriteCond};
use anydb_spi_rel::{DecodedKey, RelKey, RelRow, decode_kv_key};
use anydb_spi_type::{EngineId, KeyBuf, TableId};
use hio_exec::{join_all, sleep, yield_now};
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};
use ordkey::next_key;

use crate::{
  Error, Result,
  bucket::{UsageRow, UsageTarget},
  cancel::{cold_fut, ensure_live, race},
  key::{
    decode_tenant_row, decode_usage_delta_row, decode_usage_meta_delta_row, decode_usage_pub_row,
    decode_usage_rollup_row, normalize_ancestor_targets, split_row_key, tenant_row_key,
  },
  store::UsageStore,
};

pub const REQUEST_SOURCE: &str = "internal_usage";
/// Bounded optimistic retry rounds of one target write batch.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows fetched per pagination round of a scan or delete.
const SCAN_PAGE_CNT: usize = 256;
/// Target row count per blind-overwrite transaction.
pub const WRITE_BATCH_CNT: usize = 512;
/// Bounded topology-refresh retry rounds while a shard is relocating or acquiring its lease.
const MAX_TOPO_STALE_ROUND: u32 = 40;
/// Safety ceiling on topology-stale retries when governed by an explicit deadline budget.
const MAX_DEADLINE_TOPO_STALE_ROUND: u32 = 256;
/// Maximum serialized mutation bytes per chunk to keep batches bounded.
const WRITE_BATCH_BYTE_LIMIT: usize = 224 * 1024;
/// Bounded exponential backoff between topology-stale commit retries.
const TOPO_STALE_BACKOFF: ExpBackoff = ExpBackoff::new(25_000, 150_000, 63);
/// Maximum concurrent chunk transactions submitted per wave.
pub const WRITE_CONCURRENCY: usize = 8;
/// Number of engine keyspace slots (`SYS`, `PG`, `S3`, `MAIL`, `DNS`, `WORKER`, reserved).
pub const ENGINE_CNT: usize = 8;

#[inline]
const fn engine_slot_idx(engine: EngineId) -> usize {
  (engine.get() as usize) % ENGINE_CNT
}

/// Outcome of one bounded CAS commit attempt.
pub(crate) enum CasAttempt<T> {
  /// The attempt completed with `T`.
  Done(T),
  /// The optimistic commit lost a CAS race and may be retried.
  Conflict,
  /// Synchronous routing saw a cold or relocating shard and must wait for lease acquisition.
  TopoStale(KvErr),
}

/// Transaction mutation operation used by usage folding and lifecycle updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnOp {
  Put(Vec<u8>),
  PutCond(Vec<u8>, WriteCond),
  Delete,
}

/// Single key mutation staged inside a [`KvTxn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TxnMutation {
  pub(crate) key: Vec<u8>,
  pub(crate) op: TxnOp,
}

impl TxnMutation {
  pub(crate) fn put(key: &[u8], val: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: TxnOp::Put(val.to_vec()),
    }
  }

  pub(crate) fn delete(key: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: TxnOp::Delete,
    }
  }

  pub(crate) fn put_if_present(key: &[u8], val: &[u8]) -> Self {
    Self {
      key: key.to_vec(),
      op: TxnOp::PutCond(val.to_vec(), WriteCond::IfPresent),
    }
  }
}

#[inline]
pub(crate) const fn is_cas_conflict(err: &KvErr) -> bool {
  // Include StaleEpoch and NotOwner because synchronous shard_fence checks on
  // cold shards trigger async topology refresh and must back off in retry_cas.
  matches!(
    err,
    KvErr::Conflict
      | KvErr::KeyLocked
      | KvErr::AlreadyExists
      | KvErr::StaleEpoch { .. }
      | KvErr::NotOwner { .. }
  )
}

/// Maps `KvErr::LockTimeout` onto the exact expired `TimeoutKind` in `budget` when available.
pub(crate) fn map_kv_err(err: KvErr, budget: TimeoutBudget) -> Error {
  if matches!(err, KvErr::LockTimeout)
    && let Some(kind) = budget.expired_kind_now()
  {
    return Error::Timeout(kind);
  }
  Error::Kv(err)
}

/// Reads a consistent snapshot timestamp from `backend` without committing writes.
pub(crate) async fn snapshot_ts<B: KvStore>(backend: &B, budget: TimeoutBudget) -> Result<HlcTs> {
  let deadline = budget.effective_deadline_checked()?;
  let txn = backend
    .begin(deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let ts = txn.start_ts();
  let _ = txn.rollback().await;
  Ok(ts)
}

/// Applies and commits a sorted list of mutations inside an open transaction.
pub(crate) async fn commit_txn_mutations<B: KvStore>(
  backend: &B,
  mut txn: B::Txn,
  mut mutation_li: Vec<TxnMutation>,
  budget: TimeoutBudget,
) -> CoreResult<HlcTs, KvErr> {
  mutation_li.sort_unstable_by(|l, r| l.key.cmp(&r.key));
  let mut fence_li: Vec<ShardFence> = Vec::new();
  let mut seen_shards = HashSet::new();
  for item in mutation_li {
    let fence = match backend.shard_fence(&item.key) {
      Ok(fence) => fence,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if !fence_li
      .last()
      .is_some_and(|existing| existing.shard == fence.shard)
      && seen_shards.insert(fence.shard.clone())
    {
      fence_li.push(fence);
    }
    let stage_res = match item.op {
      TxnOp::Put(val) => txn.put_cond(item.key, val, WriteCond::None),
      TxnOp::PutCond(val, cond) => txn.put_cond(item.key, val, cond),
      TxnOp::Delete => txn.delete(item.key),
    };
    if let Err(err) = stage_res {
      let _ = txn.rollback().await;
      return Err(err);
    }
  }
  let deadline = match budget.effective_deadline_checked() {
    Ok(deadline) => deadline,
    Err(_) => {
      let _ = txn.rollback().await;
      return Err(KvErr::LockTimeout);
    }
  };
  let res = txn.commit(&fence_li, deadline).await?;
  Ok(res.commit_ts)
}

/// Opens a fresh transaction and commits a list of mutations atomically.
pub(crate) async fn commit_mutation_li<B: KvStore>(
  backend: &B,
  mutation_li: Vec<TxnMutation>,
  budget: TimeoutBudget,
) -> CoreResult<HlcTs, KvErr> {
  let deadline = match budget.effective_deadline_checked() {
    Ok(deadline) => deadline,
    Err(_) => return Err(KvErr::LockTimeout),
  };
  let txn = backend.begin(deadline).await?;
  commit_txn_mutations(backend, txn, mutation_li, budget).await
}

/// Classifies one KV commit result into a completed attempt or retryable conflict.
pub(crate) fn cas_commit_result<T, V>(
  result: CoreResult<V, KvErr>,
  value: T,
) -> Result<CasAttempt<T>> {
  match result {
    Ok(_) => Ok(CasAttempt::Done(value)),
    Err(err @ (KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. })) => {
      Ok(CasAttempt::TopoStale(err))
    }
    Err(err) if is_cas_conflict(&err) => Ok(CasAttempt::Conflict),
    Err(KvErr::LockTimeout) => Err(Error::Timeout(TimeoutKind::Lock)),
    Err(err) => Err(Error::Kv(err)),
  }
}

/// Runs one optimistic commit attempt with bounded CAS backoff retries.
pub(crate) async fn retry_cas<T, F, Fut>(budget: TimeoutBudget, mut attempt: F) -> Result<T>
where
  F: FnMut(u32) -> Fut,
  Fut: Future<Output = Result<CasAttempt<T>>>,
{
  let mut round = 0_u32;
  let mut topo_round = 0_u32;
  loop {
    match attempt(round).await? {
      CasAttempt::Done(value) => return Ok(value),
      CasAttempt::Conflict => {
        let next = round.saturating_add(1);
        if next >= MAX_CAS_ROUND {
          return Err(Error::Conflict {
            rounds: MAX_CAS_ROUND,
          });
        }
        cas_backoff_wait(next, budget.effective_deadline())
          .await
          .map_err(|err| budget.backoff_error(err))?;
        round = next;
      }
      CasAttempt::TopoStale(err) => {
        let next = topo_round.saturating_add(1);
        let step_ms = TOPO_STALE_BACKOFF.ceiling_us(next.saturating_sub(1)) / 1_000;
        let wait_dur = match budget.effective_deadline() {
          Some(dl) => {
            let now = now_instant();
            if now >= dl {
              return Err(Error::Timeout(
                budget.expired_kind_or_default(now, TimeoutKind::Statement),
              ));
            }
            if next >= MAX_DEADLINE_TOPO_STALE_ROUND {
              return Err(Error::Kv(err));
            }
            Duration::from_millis(step_ms).min(dl.saturating_duration_since(now))
          }
          None => {
            if next >= MAX_TOPO_STALE_ROUND {
              return Err(Error::Kv(err));
            }
            Duration::from_millis(step_ms)
          }
        };
        sleep(wait_dur).await;
        budget.check_now()?;
        topo_round = next;
      }
    }
  }
}

/// Raw usage store backed by [`KvStore`] and mounted R03 `KvRelEngine` tables.
pub struct KvUsageStore<B: KvStore + 'static> {
  sys: B,
  engine_slot: [Option<B>; ENGINE_CNT],
  engine_ids: [Option<EngineId>; ENGINE_CNT],
  backend_ids: [Option<EngineId>; ENGINE_CNT],
  folded_hour: [Cell<u64>; ENGINE_CNT],
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Creates a store with only the control-plane keyspace attached.
  pub fn new(sys: B) -> Self {
    Self {
      sys,
      engine_slot: array::from_fn(|_| None),
      engine_ids: [None; ENGINE_CNT],
      backend_ids: [None; ENGINE_CNT],
      folded_hour: array::from_fn(|_| Cell::new(0)),
    }
  }

  /// Attaches one engine keyspace store.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineId, client: B) -> Self {
    let slot = engine_slot_idx(engine);
    self.backend_ids[slot] = Some(engine);
    self.engine_slot[slot] = Some(client);
    self.engine_ids[slot] = Some(engine);
    self
  }

  /// Share a physical keyspace and its discovery scan, keeping separate rollups.
  /// Only the keyspace owner may consume untagged metadata deltas.
  #[must_use]
  pub fn with_shared_engine(mut self, engine: EngineId, owner: EngineId) -> Self {
    let slot = engine_slot_idx(engine);
    self.engine_ids[slot] = Some(engine);
    self.backend_ids[slot] = Some(owner);
    self
  }

  pub(crate) fn backend_id(&self, engine: EngineId) -> Result<EngineId> {
    let slot = engine_slot_idx(engine);
    self.backend_ids[slot]
      .filter(|owner| {
        self.engine_ids[slot] == Some(engine)
          && self.engine_ids[engine_slot_idx(*owner)] == Some(*owner)
      })
      .ok_or(Error::MissingTarget(UsageTarget::Engine(engine)))
  }

  // A dedicated target exposes its physical range for reconciliation. Shared
  // targets additionally restrict row ownership on reads and blind writes.
  fn shared_scope(&self, target: UsageTarget) -> Result<Option<(EngineId, EngineId)>> {
    let UsageTarget::Engine(engine) = target else {
      return Ok(None);
    };
    let owner = self.backend_id(engine)?;
    let shared = self
      .backend_ids
      .iter()
      .filter(|id| **id == Some(owner))
      .nth(1)
      .is_some();
    Ok(shared.then_some((engine, owner)))
  }

  /// Returns every registered engine target in slot order.
  #[must_use]
  pub fn registered_targets(&self) -> Vec<UsageTarget> {
    self
      .engine_ids
      .iter()
      .filter_map(|engine_id| engine_id.map(UsageTarget::Engine))
      .collect()
  }

  /// Reads one control-plane `tenant` row from the sys keyspace.
  pub(crate) async fn read_tenant_row(
    &self,
    tenant_id: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<TenantRow>> {
    ensure_live(budget, abort)?;
    let deadline = budget.effective_deadline_checked()?;
    let key = tenant_row_key(tenant_id);
    let raw = self
      .sys
      .get(key.as_slice(), None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    raw
      .map(|bytes| decode_tenant_row(key.as_slice(), &bytes))
      .transpose()
  }

  /// Loads unique non-zero ancestors of `tenant_id` from its control-plane row.
  pub(crate) async fn load_ancestor_ids(
    &self,
    tenant_id: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<u64>> {
    match self.read_tenant_row(tenant_id, budget, abort).await? {
      Some(row) => Ok(normalize_ancestor_targets(tenant_id, &row.ancestor_path)),
      None => Ok(Vec::new()),
    }
  }

  /// Control-plane keyspace backend.
  #[inline]
  pub(crate) const fn sys(&self) -> &B {
    &self.sys
  }

  /// Backend that owns `target`.
  pub(crate) fn client(&self, target: UsageTarget) -> Result<&B> {
    match target {
      UsageTarget::Sys => Ok(&self.sys),
      UsageTarget::Engine(engine) => self.engine_slot[engine_slot_idx(self.backend_id(engine)?)]
        .as_ref()
        .ok_or(Error::MissingTarget(target)),
    }
  }

  pub(crate) fn folded_hour(&self, target: UsageTarget) -> u64 {
    match target {
      UsageTarget::Sys => 0,
      UsageTarget::Engine(engine) => self.folded_hour[engine_slot_idx(engine)].get(),
    }
  }

  pub(crate) fn advance_folded_hour(&self, target: UsageTarget, hour: u64) {
    if let UsageTarget::Engine(engine) = target {
      let slot = &self.folded_hour[engine_slot_idx(engine)];
      slot.set(slot.get().max(hour));
    }
  }

  /// Validates and commits the rows of one keyspace in concurrent bounded sorted batches.
  async fn write_bounded(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let backend = self.client(target)?;
    let mut target_row_li: Vec<&UsageRow> =
      row_li.iter().filter(|row| row.target == target).collect();
    if target_row_li.is_empty() {
      return Ok(());
    }
    if target == UsageTarget::Sys {
      return Err(Error::InvalidUsage);
    }
    let scope = self.shared_scope(target)?;
    for row in &target_row_li {
      validate_write_row(scope, row)?;
    }
    target_row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let chunk_range_li = chunk_ranges(&target_row_li);
    for wave in chunk_range_li.chunks(WRITE_CONCURRENCY) {
      ensure_live(budget, abort)?;
      join_all(
        wave
          .iter()
          .map(|&(start, end)| write_chunk(backend, &target_row_li[start..end], budget, abort)),
      )
      .await
      .into_iter()
      .try_fold((), |(), res| res)?;
    }
    Ok(())
  }

  /// Deletes the rows of one keyspace page by page up to the folded watermark.
  async fn delete_bounded(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let backend = self.client(target)?;
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(());
    };
    let watermark = self.folded_hour(target);
    let UsageTarget::Engine(engine) = target else {
      return Ok(());
    };
    let owner = self.backend_id(engine)?;
    if watermark == 0 {
      return Ok(());
    }
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let page = retry_cas(budget, |_round| {
        let cursor = cursor.clone();
        let end = end.clone();
        async move {
          ensure_live(budget, abort)?;
          let deadline = budget.effective_deadline_checked()?;
          let txn = cold_fut(|| backend.begin(deadline))
            .await
            .map_err(|err| map_kv_err(err, budget))?;
          let scan_range = SpiKeyRange::forward(cursor, end, SCAN_PAGE_CNT);
          let pair_li = cold_fut(|| txn.scan(&scan_range, deadline))
            .await
            .map_err(|err| map_kv_err(err, budget))?;
          if pair_li.is_empty() {
            let _ = txn.rollback().await;
            return Ok(CasAttempt::Done(None));
          }
          let page_cnt = pair_li.len();
          let last_key = pair_li
            .last()
            .map(|pair| pair.key.clone())
            .ok_or(Error::CorruptValue)?;
          let mut mutation_li = Vec::new();
          for pair in &pair_li {
            match deletion_before_watermark(&pair.key, engine, owner, watermark) {
              Ok(true) => mutation_li.push(TxnMutation::delete(&pair.key)),
              Ok(false) => {}
              Err(err) => {
                let _ = txn.rollback().await;
                return Err(err);
              }
            }
          }
          if mutation_li.is_empty() {
            let _ = txn.rollback().await;
            return Ok(CasAttempt::Done(Some((page_cnt, last_key))));
          }
          let result = cold_fut(|| commit_txn_mutations(backend, txn, mutation_li, budget)).await;
          cas_commit_result(result, Some((page_cnt, last_key)))
        }
      })
      .await?;
      let Some((page_cnt, last_key)) = page else {
        break;
      };
      cursor = next_key(&last_key);
      if page_cnt < SCAN_PAGE_CNT {
        break;
      }
      yield_now().await;
    }
    Ok(())
  }

  /// Streams one keyspace range page by page into `on_row`.
  pub async fn scan_stream<F: FnMut(UsageRow) -> Result<()>>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
    mut on_row: F,
  ) -> Result<()> {
    let backend = self.client(target)?;
    let scope = self.shared_scope(target)?;
    let owner = scope.map_or(
      match target {
        UsageTarget::Sys => EngineId::SYS,
        UsageTarget::Engine(engine) => engine,
      },
      |(_, owner)| owner,
    );
    cold_fut(|| {
      race(budget, abort, async {
        let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
          return Ok(());
        };
        let ts = snapshot_ts(backend, budget).await?;
        loop {
          ensure_live(budget, abort)?;
          if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
            break;
          }
          let deadline = budget.effective_deadline_checked()?;
          let scan_range = SpiKeyRange::forward(cursor.clone(), end.clone(), SCAN_PAGE_CNT);
          let pair_li = cold_fut(|| backend.scan(&scan_range, Some(ts), deadline))
            .await
            .map_err(|err| map_kv_err(err, budget))?;
          if pair_li.is_empty() {
            break;
          }
          let next = pair_li
            .last()
            .filter(|_| pair_li.len() == SCAN_PAGE_CNT)
            .map(|pair| next_key(&pair.key));
          for pair in pair_li {
            if let Some((id, _)) = usage_row_scope(&pair.key, owner)?
              && let Some((engine, _)) = scope
              && id != engine
            {
              continue;
            }
            on_row(UsageRow {
              target,
              key: KeyBuf::from(pair.key),
              value: KeyBuf::from(pair.val),
            })?;
          }
          let Some(next) = next else {
            break;
          };
          cursor = next;
          yield_now().await;
        }
        Ok(())
      })
    })
    .await?
  }
}

impl<B: KvStore + 'static> UsageStore for KvUsageStore<B> {
  async fn writer_epoch(&self) -> Result<u64> {
    let ts = snapshot_ts(&self.sys, TimeoutBudget::empty()).await?;
    let tso = Tso::compose(ts.physical_ms, u64::from(ts.logical)).map_err(Error::Base)?;
    Ok(tso.get())
  }

  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.write_bounded(target, row_li, budget, abort),
      )
    })
    .await?
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    let mut row_li = Vec::new();
    self
      .scan_stream(target, range, budget, abort, |row| {
        row_li.push(row);
        Ok(())
      })
      .await?;
    Ok(row_li)
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.delete_bounded(target, range, budget, abort),
      )
    })
    .await?
  }
}

#[inline]
fn is_usage_table(table: TableId) -> bool {
  table == UsageDeltaRow::TABLE
    || table == UsageMetaDeltaRow::TABLE
    || table == UsageRollupRow::TABLE
    || table == UsagePubRow::TABLE
}

/// Resolve the logical owner from a physical key. Only hourly deltas expire.
fn usage_scope(
  table: TableId,
  handle: &[u8],
  owner: EngineId,
) -> Result<Option<(EngineId, Option<u64>)>> {
  if table == UsageDeltaRow::TABLE {
    let pk = UsageDeltaRowKey::decode(handle).map_err(|_| Error::CorruptValue)?;
    Ok(Some((EngineId::new(pk.engine_id), Some(pk.hour_ts))))
  } else if table == UsageMetaDeltaRow::TABLE {
    let pk = UsageMetaDeltaRowKey::decode(handle).map_err(|_| Error::CorruptValue)?;
    Ok(Some((owner, Some(pk.hour_ts))))
  } else if table == UsageRollupRow::TABLE {
    let pk = UsageRollupRowKey::decode(handle).map_err(|_| Error::CorruptValue)?;
    Ok(Some((EngineId::new(pk.engine_id), None)))
  } else if table == UsagePubRow::TABLE {
    let pk = UsagePubRowKey::decode(handle).map_err(|_| Error::CorruptValue)?;
    Ok(Some((EngineId::new(pk.engine_id), None)))
  } else {
    Ok(None)
  }
}

/// Validates R03 physical key layout on usage tables and resolves `(engine_id, hour_ts)`.
fn usage_row_scope(key: &[u8], owner: EngineId) -> Result<Option<(EngineId, Option<u64>)>> {
  let Some(decoded) = decode_kv_key(key).map_err(|_| Error::CorruptValue)? else {
    return Ok(None);
  };
  let DecodedKey::Row {
    table,
    shard,
    handle,
  } = decoded
  else {
    if is_usage_table(decoded.table()) {
      return Err(Error::CorruptValue);
    }
    return Ok(None);
  };
  if !is_usage_table(table) {
    return Ok(None);
  }
  if shard.len() != 8 {
    return Err(Error::CorruptValue);
  }
  usage_scope(table, handle, owner)
}

fn deletion_before_watermark(
  key: &[u8],
  engine: EngineId,
  owner: EngineId,
  watermark: u64,
) -> Result<bool> {
  let Some((id, Some(hour))) = usage_row_scope(key, owner)? else {
    return Ok(false);
  };
  Ok(id == engine && hour < watermark)
}

/// Validates R03 key and `SROW` value encoding before issuing a blind overwrite.
fn validate_write_row(scope: Option<(EngineId, EngineId)>, row: &UsageRow) -> Result<()> {
  let (_, table_id, handle) = split_row_key(row.key.as_slice()).ok_or(Error::InvalidUsage)?;
  let owner = scope.map_or(EngineId::SYS, |(_, owner)| owner);
  let (id, _) = usage_scope(table_id, handle, owner)?.ok_or(Error::InvalidUsage)?;
  if scope.is_some_and(|(engine, _)| id != engine) {
    return Err(Error::InvalidUsage);
  }
  if table_id == UsageDeltaRow::TABLE {
    decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())?;
  } else if table_id == UsageMetaDeltaRow::TABLE {
    decode_usage_meta_delta_row(row.key.as_slice(), row.value.as_slice())?;
  } else if table_id == UsageRollupRow::TABLE {
    decode_usage_rollup_row(row.key.as_slice(), row.value.as_slice())?;
  } else if table_id == UsagePubRow::TABLE {
    decode_usage_pub_row(row.key.as_slice(), row.value.as_slice())?;
  } else {
    return Err(Error::InvalidUsage);
  }
  Ok(())
}

/// Computes contiguous `(start, end)` ranges bounded by row count and byte ceiling.
fn chunk_ranges(row_li: &[&UsageRow]) -> Vec<(usize, usize)> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  let mut byte_sum = 0_usize;
  for (idx, row) in row_li.iter().enumerate() {
    let row_byte = row.key.len().saturating_add(row.value.len());
    if idx > start
      && (idx - start >= WRITE_BATCH_CNT
        || byte_sum.saturating_add(row_byte) > WRITE_BATCH_BYTE_LIMIT)
    {
      out.push((start, idx));
      start = idx;
      byte_sum = 0;
    }
    byte_sum = byte_sum.saturating_add(row_byte);
  }
  if start < row_li.len() {
    out.push((start, row_li.len()));
  }
  out
}

/// Blind-overwrites one sorted chunk with zero `BatchGet` reads.
async fn write_chunk<B: KvStore + 'static>(
  backend: &B,
  row_li: &[&UsageRow],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<()> {
  if row_li.is_empty() {
    return Ok(());
  }
  retry_cas(budget, |_round| async move {
    ensure_live(budget, abort)?;
    let mutation_li: Vec<TxnMutation> = row_li
      .iter()
      .map(|row| TxnMutation::put(row.key.as_slice(), row.value.as_slice()))
      .collect();
    let result = cold_fut(|| commit_mutation_li(backend, mutation_li, budget)).await;
    cas_commit_result(result, ())
  })
  .await?;
  Ok(())
}
