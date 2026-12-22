//! KV-backed two-table raw usage store.
//!
//! `sys` owns the control-plane keyspace for clock/epoch helpers, while
//! `engine_slot` holds one optional store per engine keyspace. Both usage
//! tables live inside one engine keyspace, so every flush is a single-keyspace
//! blind overwrite with zero cross-keyspace transactions and zero `BatchGet`
//! reads.

use core::{
  array,
  cell::Cell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::time::Instant;

use anydb_base::{EngineKind, Error as BaseError, KeyRange, TimeoutBudget, Tso, cas_backoff_wait};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, Result as CatalogResult, commit_mutation_li,
  commit_txn_mutations, is_cas_conflict,
};
use anydb_kv_spi::{KeyRange as SpiKeyRange, KvErr, KvStore, KvTxn};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ordkey::next_key;

use crate::{
  Error, Result,
  bucket::{UsageRow, UsageTarget, decode_meta_delta, decode_raw_delta},
  cancel::{cold_fut, ensure_live, race},
  key::{
    SYS_USAGE_DB_SUMMARY, SYS_USAGE_META_LEDGER, SYS_USAGE_ORG_SUMMARY, SYS_USAGE_RAW_HOURLY,
    SYS_USAGE_USER_SUMMARY, decode_db_summary_key, decode_meta_ledger_key, decode_org_summary_key,
    decode_raw_hourly_key, decode_user_summary_key, record_table_id,
  },
  store::UsageStore,
  summary::{DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary},
};

pub const REQUEST_SOURCE: &str = "internal_usage";
/// Bounded optimistic retry rounds of one target write batch.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows fetched per pagination round of a scan or delete.
const SCAN_PAGE_CNT: usize = 256;
/// Target row count per blind-overwrite transaction.
pub const WRITE_BATCH_CNT: usize = 512;
/// Maximum serialized mutation bytes per chunk to keep batches bounded.
const WRITE_BATCH_BYTE_LIMIT: usize = 224 * 1024;
/// Maximum concurrent chunk transactions submitted per wave.
pub const WRITE_CONCURRENCY: usize = 8;
/// Number of engine keyspace slots.
pub const ENGINE_CNT: usize = EngineKind::ALL.len();
type ChunkFut<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

/// Outcome of one bounded CAS commit attempt.
pub(crate) enum CasAttempt<T> {
  /// The attempt completed with `T`.
  Done(T),
  /// The optimistic commit lost a CAS race and may be retried.
  Conflict,
}

/// Checks `budget` and returns its effective instant deadline.
pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<Instant>> {
  budget.check(Instant::now())?;
  Ok(budget.effective_deadline())
}

/// Maps `KvErr::LockTimeout` onto the exact expired `TimeoutKind` in `budget` when available.
pub(crate) fn map_kv_err(err: KvErr, budget: TimeoutBudget) -> Error {
  if matches!(err, KvErr::LockTimeout)
    && let Some(kind) = budget.expired_kind(Instant::now())
  {
    return Error::Timeout(kind);
  }
  Error::Kv(err)
}

/// Reads a consistent snapshot timestamp from `backend` without committing writes.
pub(crate) async fn snapshot_ts<B: KvStore>(
  backend: &B,
  budget: TimeoutBudget,
) -> Result<HlcTs> {
  let deadline = budget_deadline(budget)?;
  let txn = backend
    .begin(deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let ts = txn.start_ts();
  let _ = txn.rollback().await;
  Ok(ts)
}

/// Classifies one commit result into a completed attempt, retryable conflict,
/// or fatal store failure.
pub(crate) fn cas_commit_result<T, V>(
  result: CatalogResult<V>,
  value: T,
) -> Result<CasAttempt<T>> {
  match result {
    Ok(_) => Ok(CasAttempt::Done(value)),
    Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => Ok(CasAttempt::Conflict),
    Err(CatalogError::Kv(err)) => Err(Error::Kv(err)),
    Err(CatalogError::Wire(BaseError::Timeout(kind))) => Err(Error::Timeout(kind)),
    Err(CatalogError::Wire(err)) => Err(Error::Base(err)),
    Err(err) => Err(Error::Base(err.into())),
  }
}

/// Runs one optimistic commit attempt with bounded CAS backoff retries.
pub(crate) async fn retry_cas<T, F, Fut>(budget: TimeoutBudget, mut attempt: F) -> Result<T>
where
  F: FnMut(u32) -> Fut,
  Fut: Future<Output = Result<CasAttempt<T>>>,
{
  let mut round = 0_u32;
  loop {
    match attempt(round).await? {
      CasAttempt::Done(value) => return Ok(value),
      CasAttempt::Conflict => {
        let next = round.saturating_add(1);
        if next >= MAX_CAS_ROUND {
          return Err(Error::Conflict {
            attempt: MAX_CAS_ROUND,
          });
        }
        cas_backoff_wait(next, budget).await?;
        round = next;
      }
    }
  }
}

/// Raw usage store backed by one [`KvStore`] per keyspace.
pub struct KvUsageStore<B: KvStore + 'static> {
  sys: B,
  engine_slot: [Option<B>; ENGINE_CNT],
  folded_hour: [Cell<u64>; ENGINE_CNT],
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Creates a store with only the control-plane keyspace attached.
  pub fn new(sys: B) -> Self {
    Self {
      sys,
      engine_slot: array::from_fn(|_| None),
      folded_hour: array::from_fn(|_| Cell::new(0)),
    }
  }

  /// Attaches one engine keyspace store.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineKind, client: B) -> Self {
    self.engine_slot[engine as usize] = Some(client);
    self
  }

  /// Backend that owns `target`.
  pub(crate) fn client(&self, target: UsageTarget) -> Result<&B> {
    match target {
      UsageTarget::Sys => Ok(&self.sys),
      UsageTarget::Engine(engine) => self.engine_slot[engine as usize]
        .as_ref()
        .ok_or(Error::MissingTarget(target)),
    }
  }

  pub(crate) fn folded_hour(&self, target: UsageTarget) -> u64 {
    match target {
      UsageTarget::Sys => 0,
      UsageTarget::Engine(engine) => self.folded_hour[engine as usize].get(),
    }
  }

  pub(crate) fn advance_folded_hour(&self, target: UsageTarget, hour: u64) {
    if let UsageTarget::Engine(engine) = target {
      let slot = &self.folded_hour[engine as usize];
      slot.set(slot.get().max(hour));
    }
  }

  /// Validates and commits the rows of one keyspace in concurrent bounded batches.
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
    for row in &target_row_li {
      validate_write_row(target, row)?;
    }
    target_row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let chunk_range_li = chunk_ranges(&target_row_li);
    for wave in chunk_range_li.chunks(WRITE_CONCURRENCY) {
      ensure_live(budget, abort)?;
      let mut fut_li: Vec<ChunkFut<'_>> = Vec::with_capacity(wave.len());
      for &(start, end) in wave {
        let slice = &target_row_li[start..end];
        fut_li.push(Box::pin(write_chunk(backend, slice, budget, abort)));
      }
      join_all_results(fut_li).await?;
    }
    Ok(())
  }

  /// Deletes the rows of one keyspace page by page.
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
          let deadline = budget_deadline(budget)?;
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
          let mutation_li: Vec<CatalogMutation> = pair_li
            .iter()
            .filter(|pair| deletion_before_watermark(&pair.key, watermark))
            .map(|pair| CatalogMutation::delete(&pair.key))
            .collect();
          if mutation_li.is_empty() {
            let _ = txn.rollback().await;
            return Ok(CasAttempt::Done(Some((page_cnt, last_key))));
          }
          let result =
            cold_fut(|| commit_txn_mutations(backend, txn, mutation_li, budget)).await;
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
      hio::yield_now().await;
    }
    Ok(())
  }

  /// Streams one keyspace range page by page into `on_row`.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout, cancellation or `on_row` failure.
  pub async fn scan_stream<F: FnMut(UsageRow) -> Result<()>>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
    mut on_row: F,
  ) -> Result<()> {
    let backend = self.client(target)?;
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
          let deadline = budget_deadline(budget)?;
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
            on_row(UsageRow {
              target,
              key: KeyBuf::from_vec(pair.key),
              value: KeyBuf::from_vec(pair.val),
            })?;
          }
          let Some(next) = next else {
            break;
          };
          cursor = next;
          hio::yield_now().await;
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
    let tso = Tso::compose(ts.physical_ms, u64::from(ts.logical))?;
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

fn deletion_before_watermark(key: &[u8], watermark: u64) -> bool {
  match record_table_id(key) {
    Some(SYS_USAGE_RAW_HOURLY) => {
      decode_raw_hourly_key(key).is_some_and(|parsed| parsed.hour < watermark)
    }
    Some(SYS_USAGE_META_LEDGER) => {
      decode_meta_ledger_key(key).is_some_and(|parsed| parsed.hour < watermark)
    }
    _ => false,
  }
}

/// Validates key and value encoding before issuing a blind overwrite.
fn validate_write_row(target: UsageTarget, row: &UsageRow) -> Result<()> {
  if matches!(target, UsageTarget::Sys) {
    return Err(Error::InvalidUsage);
  }
  match record_table_id(&row.key) {
    Some(SYS_USAGE_RAW_HOURLY) => {
      decode_raw_hourly_key(&row.key).ok_or(Error::InvalidUsage)?;
      decode_raw_delta(&row.value)?;
    }
    Some(SYS_USAGE_META_LEDGER) => {
      decode_meta_ledger_key(&row.key).ok_or(Error::InvalidUsage)?;
      decode_meta_delta(&row.value)?;
    }
    Some(SYS_USAGE_DB_SUMMARY) => {
      decode_db_summary_key(&row.key).ok_or(Error::InvalidUsage)?;
      DbSummary::decode(&row.value)?;
    }
    Some(SYS_USAGE_USER_SUMMARY) => {
      let (_org_id, _user_id, month) =
        decode_user_summary_key(&row.key).ok_or(Error::InvalidUsage)?;
      if month == 0 {
        UserSpaceSummary::decode(&row.value)?;
      } else {
        MonthSummary::decode(&row.value)?;
      }
    }
    Some(SYS_USAGE_ORG_SUMMARY) => {
      let (_org_id, month) = decode_org_summary_key(&row.key).ok_or(Error::InvalidUsage)?;
      if month == 0 {
        OrgSpaceSummary::decode(&row.value)?;
      } else {
        MonthSummary::decode(&row.value)?;
      }
    }
    _ => return Err(Error::InvalidUsage),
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
    let mutation_li: Vec<CatalogMutation> = row_li
      .iter()
      .map(|row| CatalogMutation::put(row.key.as_slice(), row.value.as_slice()))
      .collect();
    let result = cold_fut(|| commit_mutation_li(backend, mutation_li, budget)).await;
    cas_commit_result(result, ())
  })
  .await?;
  Ok(())
}

/// Polls a bounded wave of chunk write futures concurrently without `Arc`/`Mutex`.
async fn join_all_results(mut fut_li: Vec<ChunkFut<'_>>) -> Result<()> {
  let mut done_li = vec![false; fut_li.len()];
  let mut first_err: Option<Error> = None;
  poll_fn(|cx| {
    let mut pending = false;
    for (idx, fut) in fut_li.iter_mut().enumerate() {
      if done_li[idx] {
        continue;
      }
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(())) => done_li[idx] = true,
        Poll::Ready(Err(err)) => {
          done_li[idx] = true;
          first_err.get_or_insert(err);
        }
        Poll::Pending => pending = true,
      }
    }
    if pending {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
  if let Some(err) = first_err {
    return Err(err);
  }
  Ok(())
}
