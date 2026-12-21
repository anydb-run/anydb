//! TiKV-backed two-table raw usage store.
//!
//! `sys` owns `<prefix>_sys` only for TSO helpers, while `engine_slot` holds
//! one optional client per engine keyspace. Both usage tables live inside one
//! engine keyspace, so every flush is a single-keyspace blind overwrite with
//! zero cross-keyspace transactions and zero `BatchGet` reads.

use core::{
  array,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::time::Instant;

use anydb_base::{EngineKind, KeyRange, TimeoutBudget, cas_backoff_wait, next_key};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  Error, Result,
  bucket::{UsageRow, UsageTarget, decode_raw_delta},
  cancel::{cold_fut, ensure_live, race},
  key::{
    SYS_USAGE_RAW_HOURLY, SYS_USAGE_STORAGE_CHECKPOINT, checkpoint_key, decode_checkpoint_key,
    decode_raw_hourly_key, raw_retention_range, record_table_id,
  },
  storage::StorageCheckpoint,
  store::UsageStore,
};

pub const REQUEST_SOURCE: &str = "internal_usage";
/// Bounded optimistic retry rounds of one target write batch.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows fetched per pagination round of a scan or delete.
const SCAN_PAGE_CNT: u32 = 256;
/// Target row count per blind-overwrite transaction (256..=1,024 for TiKV 1PC).
pub const WRITE_BATCH_CNT: usize = 512;
/// Maximum serialized mutation bytes per chunk to stay inside TiKV 1PC limits.
const WRITE_BATCH_BYTE_LIMIT: usize = 224 * 1024;
/// Maximum concurrent chunk transactions submitted per wave.
pub const WRITE_CONCURRENCY: usize = 8;
/// Number of engine keyspace slots.
pub const ENGINE_CNT: usize = EngineKind::ALL.len();
type ChunkFut<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;
type CheckpointGroup = ((u64, u64), Vec<(u64, i64)>);

/// Raw usage store backed by one TiKV client per keyspace.
pub struct TiKvUsageStore<B: KvClient + Clone + 'static> {
  sys: B,
  engine_slot: [Option<B>; ENGINE_CNT],
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Creates a store with only the control-plane keyspace attached.
  pub fn new(sys: B) -> Self {
    Self {
      sys,
      engine_slot: array::from_fn(|_| None),
    }
  }

  /// Attaches one engine keyspace client.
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

  /// Validates and commits the rows of one keyspace in concurrent 1PC batches.
  async fn write_bounded(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let backend = self.client(target)?;
    let mut target_row_li: Vec<&UsageRow> = row_li
      .iter()
      .filter(|row| row.target == target)
      .collect();
    if target_row_li.is_empty() {
      return Ok(());
    }
    for row in &target_row_li {
      validate_write_row(target, row)?;
    }
    target_row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let chunk_range_li = chunk_ranges(&target_row_li);
    let initial_ts = cold_fut(|| backend.tso()).await?;
    for wave in chunk_range_li.chunks(WRITE_CONCURRENCY) {
      ensure_live(budget, abort)?;
      let mut fut_li: Vec<ChunkFut<'_>> = Vec::with_capacity(wave.len());
      for &(start, end) in wave {
        let slice = &target_row_li[start..end];
        fut_li.push(Box::pin(write_chunk(
          backend,
          initial_ts,
          slice,
          budget,
          abort,
        )));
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
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let ts = backend.tso().await?;
      let pair_li = cold_fut(|| {
        backend.scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: SCAN_PAGE_CNT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
      })
      .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_cnt = pair_li.len();
      let last_key = pair_li
        .last()
        .map(|(key, _)| key.clone())
        .ok_or(Error::CorruptValue)?;
      let mutation_li: Vec<MutationEntry> = pair_li
        .iter()
        .map(|(key, _)| MutationEntry::delete(key.as_slice()))
        .collect();
      commit_mutation_li_at(
        backend,
        ts,
        mutation_li,
        last_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
      .await
      .map_err(map_commit_err)?;
      cursor = next_key(&last_key);
      if page_cnt < SCAN_PAGE_CNT as usize {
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
        let ts = backend.tso().await?;
        loop {
          ensure_live(budget, abort)?;
          if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
            break;
          }
          let pair_li = cold_fut(|| {
            backend.scan(ScanReq {
              begin: cursor.clone(),
              end: end.clone(),
              limit: SCAN_PAGE_CNT,
              ts,
              mode: ReadMode::Leader,
              busy_threshold_ms: 0,
              not_fill_cache: true,
              request_source: REQUEST_SOURCE.into(),
              budget,
              now: Instant::now(),
            })
          })
          .await?;
          if pair_li.is_empty() {
            break;
          }
          let next = pair_li
            .last()
            .filter(|_| pair_li.len() == SCAN_PAGE_CNT as usize)
            .map(|(key, _)| next_key(key));
          for (key, value) in pair_li {
            on_row(UsageRow {
              target,
              key: KeyBuf::from_vec(key),
              value: KeyBuf::from_vec(value),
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

  /// Sweeps expired raw hourly rows in `[0, end_bucket)` for every target.
  ///
  /// Each page folds its `storage_byte_delta` into the database checkpoint
  /// before deleting the scanned prefix rows, so unexpired rows are never
  /// scanned and a limited budget always makes monotonic progress.
  ///
  /// # Errors
  ///
  /// Returns cancellation or backend failures.
  pub async fn sweep_expired<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    _begin_bucket: u64,
    end_bucket: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    if end_bucket == 0 {
      return Ok(0);
    }
    let mut removed = 0_usize;
    let no_budget = TimeoutBudget::empty();
    for target in target_li {
      if matches!(target, UsageTarget::Sys) {
        continue;
      }
      let backend = self.client(target)?;
      let range = raw_retention_range(end_bucket);
      let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
        continue;
      };
      loop {
        if abort.is_aborted() {
          return Err(Error::Canceled);
        }
        if budget.expired_kind(Instant::now()).is_some() {
          break;
        }
        if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
          break;
        }
        let ts = backend.tso().await?;
        let pair_li = backend
          .scan(ScanReq {
            begin: cursor.clone(),
            end: end.clone(),
            limit: SCAN_PAGE_CNT,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: REQUEST_SOURCE.into(),
            budget: no_budget,
            now: Instant::now(),
          })
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let page_cnt = pair_li.len();
        let last_key = pair_li
          .last()
          .map(|(key, _)| key.clone())
          .ok_or(Error::CorruptValue)?;
        let mut group_map = HashMap::<(u64, u64), Vec<(u64, i64)>>::default();
        for (key, value) in &pair_li {
          let raw = decode_raw_hourly_key(key).ok_or(Error::CorruptValue)?;
          let delta = decode_raw_delta(value)?;
          group_map
            .entry((raw.org_id, raw.db_id))
            .or_default()
            .push((raw.hour, delta.storage_byte_delta));
        }
        let mut group_li: Vec<CheckpointGroup> = group_map.into_iter().collect();
        group_li.sort_unstable_by_key(|(key, _)| *key);
        let key_li: Vec<Vec<u8>> = group_li
          .iter()
          .map(|((org, db), _)| checkpoint_key(*org, *db).to_vec())
          .collect();
        let value_li = backend
          .get(GetReq {
            key_li,
            ts,
            mode: ReadMode::Leader,
            budget: no_budget,
            now: Instant::now(),
            request_source: Some(REQUEST_SOURCE.into()),
          })
          .await?;
        let mut checkpoint_row_li = Vec::with_capacity(group_li.len());
        for (idx, ((org, db), entry_li)) in group_li.iter().enumerate() {
          let old = match value_li.get(idx).and_then(Option::as_deref) {
            Some(value) => StorageCheckpoint::decode(value)?,
            None => StorageCheckpoint::default(),
          };
          let mut next = old;
          let folded_cnt = next.fold_hours(entry_li)?;
          if folded_cnt == 0 {
            continue;
          }
          let encoded = next.encode();
          checkpoint_row_li.push(UsageRow {
            target,
            key: checkpoint_key(*org, *db),
            value: KeyBuf::from_slice(&encoded),
          });
        }
        checkpoint_row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        let primary = checkpoint_row_li
          .first()
          .map(|row| row.key.as_slice())
          .or_else(|| pair_li.first().map(|(key, _)| key.as_slice()))
          .ok_or(Error::CorruptValue)?
          .to_vec();
        let mut start_ts = ts;
        for round in 0..MAX_CAS_ROUND {
          let mut mutation_li =
            Vec::with_capacity(checkpoint_row_li.len().saturating_add(pair_li.len()));
          for row in &checkpoint_row_li {
            mutation_li.push(MutationEntry::put(
              row.key.as_slice(),
              row.value.as_slice(),
            ));
          }
          for (key, _) in &pair_li {
            mutation_li.push(MutationEntry::delete(key.as_slice()));
          }
          match commit_mutation_li_at(
            backend,
            start_ts,
            mutation_li,
            primary.as_slice(),
            no_budget,
            REQUEST_SOURCE,
          )
          .await
          {
            Ok(_) => break,
            Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
              cas_backoff_wait(round.saturating_add(1), no_budget).await?;
              start_ts = backend.tso().await?;
            }
            Err(err) if is_cas_conflict(&err) => {
              return Err(Error::Conflict {
                attempt: MAX_CAS_ROUND,
              });
            }
            Err(err) => return Err(map_commit_err(err)),
          }
        }
        removed = removed.saturating_add(page_cnt);
        cursor = next_key(&last_key);
        if page_cnt < SCAN_PAGE_CNT as usize {
          break;
        }
        hio::yield_now().await;
      }
    }
    Ok(removed)
  }
}

fn map_commit_err(err: KvError) -> Error {
  Error::Kv(err)
}

impl<B: KvClient + Clone + 'static> UsageStore for TiKvUsageStore<B> {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(self.sys.tso().await?)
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
    Some(SYS_USAGE_STORAGE_CHECKPOINT) => {
      decode_checkpoint_key(&row.key).ok_or(Error::InvalidUsage)?;
      StorageCheckpoint::decode(&row.value)?;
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
async fn write_chunk<B: KvClient + Clone + 'static>(
  backend: &B,
  initial_ts: u64,
  row_li: &[&UsageRow],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<()> {
  let Some(primary) = row_li.first().map(|row| row.key.as_slice()) else {
    return Ok(());
  };
  let mut start_ts = initial_ts;
  for round in 0..MAX_CAS_ROUND {
    ensure_live(budget, abort)?;
    let mutation_li: Vec<MutationEntry> = row_li
      .iter()
      .map(|row| MutationEntry::put(row.key.as_slice(), row.value.as_slice()))
      .collect();
    match cold_fut(|| {
      commit_mutation_li_at(backend, start_ts, mutation_li, primary, budget, REQUEST_SOURCE)
    })
    .await
    {
      Ok(_) => return Ok(()),
      Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
        cold_fut(|| cas_backoff_wait(round.saturating_add(1), budget)).await?;
        start_ts = cold_fut(|| backend.tso()).await?;
      }
      Err(err) if is_cas_conflict(&err) => {
        return Err(Error::Conflict {
          attempt: MAX_CAS_ROUND,
        });
      }
      Err(err) => return Err(err.into()),
    }
  }
  Err(Error::Conflict {
    attempt: MAX_CAS_ROUND,
  })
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
