//! TiKV-backed usage store with pure blind-overwrite, high-batch concurrent 1PC writes.
//!
//! `sys` owns `<prefix>_sys`, and `engine_slot` holds one optional client per
//! engine keyspace. Dispatch is a plain array lookup, never a trait object, and
//! every transaction touches exactly one keyspace because TiKV API v2 forbids
//! a distributed transaction across them.
//!
//! Node-owned CPU and storage hourly rows include `(node_id, boot_epoch)` in
//! their key, so flushes perform zero `BatchGet` reads, zero `SYS_USAGE_FLUSH_SEQ`
//! writes, and zero cross-node CAS conflicts. Sorted keys are grouped into
//! 512-row / 224 KiB batches and submitted concurrently so single-region
//! batches commit via TiKV 1PC.

use core::{
  array,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::time::Instant;

use anydb_base::{EngineKind, KeyRange, TimeoutBudget, cas_backoff_wait, next_key};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  SYS_USAGE_CPU_HOURLY,
  bucket::{DAY_MS, HOUR_MS, UsageRow, UsageTarget},
  cancel::{cold_fut, ensure_live, race},
  cpu,
  error::{Error, Result},
  key::{
    ACTIVE_SHARD_CNT, SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY,
    SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY,
    active_shard_range, decode_active_key, org_retention_range, record_table_id,
  },
  owner::{usage_hour_from_key, validate_row},
  storage,
  store::UsageStore,
};

/// Metrics label of every internal usage request; `internal_*` is not billed.
mod ops;
mod snapshot;

pub(crate) use snapshot::Snapshot;
use ops::row_of;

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

/// Usage store backed by one TiKV client per keyspace.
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

  /// Validates and commits the rows of one keyspace in concurrent 1PC-sized batches.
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

  pub(crate) async fn snapshot<'a>(
    &'a self,
    target: UsageTarget,
    budget: TimeoutBudget,
    abort: &'a AbortToken,
  ) -> Result<Snapshot<'a, B>> {
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    Ok(Snapshot {
      backend,
      target,
      ts,
      budget,
      abort,
    })
  }

  /// Deletes the rows of one keyspace page by page, one transaction per page.
  async fn delete_bounded(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self
      .delete_bounded_filtered(target, range, |_| Ok(true), budget, abort)
      .await
      .map(|_| ())
  }

  /// Deletes only matching rows of one keyspace page by page.
  async fn delete_bounded_filtered<F>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    mut include: F,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize>
  where
    F: FnMut(&[u8]) -> Result<bool>,
  {
    let backend = self.client(target)?;
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(0);
    };
    let mut removed = 0_usize;
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let mut round = 0_u32;
      let (page_cnt, last_key, deleted_cnt) = loop {
        ensure_live(budget, abort)?;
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
          return Ok(removed);
        }
        let page_cnt = pair_li.len();
        let mut mutation_li = Vec::with_capacity(page_cnt);
        let mut last_key = Vec::new();
        let mut primary = Vec::new();
        for (key, _) in pair_li {
          last_key = key;
          if include(&last_key)? {
            primary = last_key.clone();
            mutation_li.push(MutationEntry::delete(&last_key));
          }
        }
        let deleted_cnt = mutation_li.len();
        if mutation_li.is_empty() {
          break (page_cnt, last_key, 0);
        }
        match cold_fut(|| {
          commit_mutation_li_at(backend, ts, mutation_li, &primary, budget, REQUEST_SOURCE)
        })
        .await
        {
          Ok(_) => break (page_cnt, last_key, deleted_cnt),
          Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
            round = round.saturating_add(1);
            cold_fut(|| cas_backoff_wait(round, budget)).await?;
          }
          Err(err) if is_cas_conflict(&err) => {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          Err(err) => return Err(err.into()),
        }
      };
      removed = removed.saturating_add(deleted_cnt);
      cursor = next_key(&last_key);
      if page_cnt < SCAN_PAGE_CNT as usize {
        break;
      }
      hio::yield_now().await;
    }
    Ok(removed)
  }

  /// Inserts one row only when the key is still absent.
  pub(crate) async fn put_absent(
    &self,
    target: UsageTarget,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    use anydb_kv::GetReq;
    use anydb_kv_proto::kvrpcpb::Assertion;

    let backend = self.client(target)?;
    cold_fut(|| {
      race(budget, abort, async {
        for round in 0..MAX_CAS_ROUND {
          ensure_live(budget, abort)?;
          let start_ts = cold_fut(|| backend.tso()).await?;
          let value_li = cold_fut(|| {
            backend.get(GetReq {
              key_li: vec![key.to_vec()],
              ts: start_ts,
              mode: ReadMode::Leader,
              budget,
              now: Instant::now(),
              request_source: Some(REQUEST_SOURCE.into()),
            })
          })
          .await?;
          if value_li.first().is_some_and(Option::is_some) {
            return Ok(false);
          }
          let mutation_li =
            vec![MutationEntry::put(key, value).with_assertion(Assertion::NotExist)];
          match cold_fut(|| {
            commit_mutation_li_at(backend, start_ts, mutation_li, key, budget, REQUEST_SOURCE)
          })
          .await
          {
            Ok(_) => return Ok(true),
            Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
              cold_fut(|| cas_backoff_wait(round.saturating_add(1), budget)).await?;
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
      })
    })
    .await?
  }
}

/// Validates key and value encoding before issuing a blind overwrite.
fn validate_write_row(target: UsageTarget, row: &UsageRow) -> Result<()> {
  let table = record_table_id(&row.key);
  if table == Some(SYS_USAGE_CPU_HOURLY) {
    validate_row(row, SYS_USAGE_CPU_HOURLY)?;
    cpu::validate_value(&row.value)?;
  } else if table == Some(SYS_USAGE_STORAGE_HOURLY) {
    validate_row(row, SYS_USAGE_STORAGE_HOURLY)?;
    storage::validate_value(&row.value)?;
  } else if table == Some(SYS_USAGE_ACTIVE_BUCKET) {
    if target != UsageTarget::Sys
      || !row.value.is_empty()
      || decode_active_key(&row.key).is_none()
    {
      return Err(Error::InvalidUsage);
    }
  } else if row.value.is_empty() {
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
      && (idx - start >= WRITE_BATCH_CNT || byte_sum.saturating_add(row_byte) > WRITE_BATCH_BYTE_LIMIT)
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
    if pending { Poll::Pending } else { Poll::Ready(()) }
  })
  .await;
  if let Some(err) = first_err {
    return Err(err);
  }
  Ok(())
}
