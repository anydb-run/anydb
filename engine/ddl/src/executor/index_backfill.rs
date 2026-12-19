//! Concurrent region scan, local external merge sort and bulk import of one
//! B-tree index backfill.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::time::Instant;

use anydb_base::{ColId, Error as BaseError, TimeoutBudget, TimeoutKind, next_key};
use anydb_catalog::IndexMeta;
use anydb_index::{
  Error as IndexError, IndexEntry, IndexSpec, KvMutation, Maintainer, Row, write_reorg_batch,
};
use anydb_kv::{GcPd, GetReq, KvClient, KvError, ReadMode, ScanReq};
use anydb_store::TableStore;
use hio::maybe_yield;
use hio_sync::AbortToken;

use super::{
  BACKFILL_BUSY_THRESHOLD_MS, BackfillRange, CheckpointCadence, DdlCall, DdlExecutor,
  backfill_sort::{BackfillSorter, SortEntry, SortError, SortedEntryStream},
  decode_projected,
  index_build::{BackfillCtx, BackfillRun},
  is_retryable_write,
  safepoint::BackfillBarrier,
};
use crate::{
  error::{Error, Result},
  job::{DdlJob, JobCheckpoint, TableLease},
};

/// Maximum entries committed by one bulk import chunk.
const IMPORT_ENTRY_CNT: usize = 4_096;
/// Maximum key and value bytes committed by one bulk import chunk.
const IMPORT_BYTE_CNT: usize = 4 * 1024 * 1024;
/// Retries of one conflicting import chunk after switching to reconciliation.
const CHUNK_RETRY_MAX: u8 = 8;
/// Rows decoded between cooperative cancellation checks.
const ABORT_CHECK_STRIDE: usize = 64;

/// Borrowed inputs of one main-table page scan.
struct ScanCtx<'a, B: KvClient> {
  backend: &'a B,
  store: &'a TableStore,
  index: &'a IndexMeta,
  spec: &'a IndexSpec,
  projection: &'a [ColId],
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl<B: KvClient> Clone for ScanCtx<'_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvClient> Copy for ScanCtx<'_, B> {}

/// One range page request.
struct PageReq {
  ts: u64,
  begin: Vec<u8>,
  end: Vec<u8>,
  limit: u32,
}

/// Mutable progress of one import pass: the PD barrier.
struct ImportState<'a, 'b, P: GcPd> {
  barrier: Option<&'a mut BackfillBarrier<'b, P>>,
}

/// Entries and progress of one scanned main-table page.
#[derive(Default)]
struct PageResult {
  entry_li: Vec<SortEntry>,
  scanned: usize,
  filled: bool,
  last_key: Option<Vec<u8>>,
}

/// Cursor state of one region-aligned scan range.
struct RangeState {
  cursor: Vec<u8>,
  end: Vec<u8>,
  done: bool,
}

/// Inputs of one concurrent scan group.
struct GroupReq<'a, 'b, 'c, 'd, B: KvClient, P: GcPd> {
  ctx: &'a BackfillCtx<'b>,
  range_li: &'a [BackfillRange],
  ts: u64,
  batch: u32,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  lease: &'a TableLease<'c, B>,
  lease_cadence: &'a mut CheckpointCadence,
  sorter: &'a mut BackfillSorter,
  barrier: Option<&'a mut BackfillBarrier<'d, P>>,
}

/// Rows scanned by one completed group.
struct GroupScan {
  scanned: usize,
  max_key: Option<Vec<u8>>,
}

impl<B: KvClient> DdlExecutor<B> {
  /// Backfills every row of one table into one index.
  ///
  /// The main table is scanned concurrently along region ranges, the produced
  /// index entries are sorted locally (spilling to temporary runs when needed)
  /// and the sorted result is imported in bulk. Duplicate keys are detected in
  /// the sort, while strict unique keys still carry `Assertion::NotExist` so a
  /// concurrent or resumed writer can never silently overwrite another value.
  pub(super) async fn backfill_index<P: GcPd>(
    &self,
    ctx: BackfillCtx<'_>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    run: BackfillRun<'_, P>,
  ) -> Result<usize> {
    let BackfillRun {
      batch,
      budget,
      abort,
      pd,
    } = run;
    // One snapshot timestamp protects every paginated read; the optional PD
    // barrier pins history at that timestamp until the build finishes.
    let read_ts = self.backend().tso().await?;
    let mut barrier = match pd {
      Some(pd) => {
        let nonce = self.next_task_id(read_ts, budget).await?;
        Some(BackfillBarrier::arm(pd, self.backend().keyspace(), read_ts, nonce).await?)
      }
      None => None,
    };
    let checkpoint = job.checkpoint()?;
    let start_cursor = checkpoint.cursor;
    let mut applied_n = checkpoint.applied_n;
    let index_def = checkpoint.index;
    let span = ctx.store.row_range().to_kv_bounds();
    let raw_task_li = self.backfill_task_li(&span);
    let task_li = clip_task_li(raw_task_li, &start_cursor);
    let concurrency = self.backfill_concurrency.max(1);
    let sort_byte = self.backfill_sort_byte.max(1);
    let mut checkpoint_cadence = CheckpointCadence::new();
    let mut lease_cadence = CheckpointCadence::new();
    let mut dirty = false;
    let result = async {
      let mut scanned = 0_usize;
      for group in task_li.chunks(concurrency) {
        if abort.is_aborted() {
          return Err(Error::Timeout(TimeoutKind::Statement));
        }
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        if let Some(barrier) = barrier.as_mut() {
          barrier.renew_if_due().await?;
        }
        let mut sorter = BackfillSorter::new(sort_byte);
        let group_scan = self
          .scan_group(GroupReq {
            ctx: &ctx,
            range_li: group,
            ts: read_ts,
            batch,
            budget,
            abort,
            lease,
            lease_cadence: &mut lease_cadence,
            sorter: &mut sorter,
            barrier: barrier.as_mut(),
          })
          .await?;
        let stream = sorter
          .finish()
          .map_err(|err| map_sort_error(err, ctx.index))?;
        self
          .import_entries(
            &ctx,
            stream,
            DdlCall { budget, abort },
            lease,
            ImportState {
              barrier: barrier.as_mut(),
            },
          )
          .await?;
        scanned = scanned.saturating_add(group_scan.scanned);
        applied_n = applied_n.saturating_add(group_scan.scanned as u64);
        if let Some(last_key) = group_scan.max_key {
          job.set_checkpoint(&JobCheckpoint {
            object_id: ctx.index.index_id.get(),
            cursor: next_key(&last_key),
            applied_n,
            index: index_def.clone(),
          })?;
          dirty = true;
          if checkpoint_cadence.due() {
            self.queue.checkpoint(job, lease, budget).await?;
            dirty = false;
          }
        }
      }
      if dirty {
        self.queue.checkpoint(job, lease, budget).await?;
        dirty = false;
      }
      Ok(scanned)
    }
    .await;
    let released = match barrier {
      Some(barrier) => barrier.release().await,
      None => Ok(()),
    };
    if result.is_err()
      && dirty
      && let Err(err) = self
        .queue
        .checkpoint(job, lease, super::index::cleanup_budget())
        .await
    {
      log::warn!("index backfill checkpoint of committed groups failed: {err}");
    }
    match (result, released) {
      (Ok(scanned), Ok(())) => Ok(scanned),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }

  /// Scans one group of region ranges concurrently into `sorter`.
  async fn scan_group<P: GcPd>(
    &self,
    req: GroupReq<'_, '_, '_, '_, B, P>,
  ) -> Result<GroupScan> {
    let GroupReq {
      ctx,
      range_li,
      ts,
      batch,
      budget,
      abort,
      lease,
      lease_cadence,
      sorter,
      mut barrier,
    } = req;
    let mut state_li: Vec<RangeState> = range_li
      .iter()
      .map(|(begin, end)| RangeState {
        cursor: begin.clone(),
        end: end.clone(),
        done: !end.is_empty() && begin >= end,
      })
      .collect();
    let mut total_rows = 0_usize;
    let mut max_key: Option<Vec<u8>> = None;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      if let Some(barrier) = barrier.as_mut() {
        barrier.renew_if_due().await?;
      }
      if lease_cadence.due() {
        lease.renew(budget).await?;
      }
      let active_idx_li: Vec<usize> = state_li
        .iter()
        .enumerate()
        .filter(|(_, state)| !state.done)
        .map(|(idx, _)| idx)
        .collect();
      if active_idx_li.is_empty() {
        break;
      }
      let scan_ctx = ScanCtx {
        backend: self.backend(),
        store: ctx.store,
        index: ctx.index,
        spec: ctx.spec,
        projection: ctx.projection,
        budget,
        abort,
      };
      let mut fut_li = Vec::with_capacity(active_idx_li.len());
      for &idx in &active_idx_li {
        let Some(state) = state_li.get(idx) else {
          return Err(Error::InvalidTable("backfill scan state is missing"));
        };
        fut_li.push(Box::pin(scan_page(
          scan_ctx,
          PageReq {
            ts,
            begin: state.cursor.clone(),
            end: state.end.clone(),
            limit: batch,
          },
        )));
      }
      let page_result_li = poll_all(fut_li).await;
      for (idx, page_result) in active_idx_li.into_iter().zip(page_result_li) {
        let page = page_result?;
        total_rows = total_rows.saturating_add(page.scanned);
        if let Some(last_key) = page.last_key {
          if max_key
            .as_ref()
            .is_none_or(|current| last_key.as_slice() > current.as_slice())
          {
            max_key = Some(last_key.clone());
          }
          let Some(state) = state_li.get_mut(idx) else {
            return Err(Error::InvalidTable("backfill scan state is missing"));
          };
          if page.filled {
            let next_cursor = next_key(&last_key);
            if !state.end.is_empty() && next_cursor >= state.end {
              state.done = true;
            } else {
              state.cursor = next_cursor;
            }
          } else {
            state.done = true;
          }
        } else {
          let Some(state) = state_li.get_mut(idx) else {
            return Err(Error::InvalidTable("backfill scan state is missing"));
          };
          state.done = true;
        }
        for (key, value) in page.entry_li {
          sorter
            .push(key, value)
            .map_err(|err| map_sort_error(err, ctx.index))?;
        }
      }
      maybe_yield().await;
    }
    Ok(GroupScan {
      scanned: total_rows,
      max_key,
    })
  }

  /// Streams sorted entries into bounded bulk transactions.
  async fn import_entries<P: GcPd>(
    &self,
    ctx: &BackfillCtx<'_>,
    mut stream: SortedEntryStream,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
    mut state: ImportState<'_, '_, P>,
  ) -> Result<()> {
    let DdlCall { budget, abort } = call;
    let mut chunk = Vec::new();
    let mut chunk_byte = 0_usize;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      if let Some(barrier) = state.barrier.as_deref_mut() {
        barrier.renew_if_due().await?;
      }
      let Some((key, value)) = stream
        .next_entry()
        .map_err(|err| map_sort_error(err, ctx.index))?
      else {
        break;
      };
      let entry_byte = key.len().saturating_add(value.len());
      if !chunk.is_empty()
        && (chunk.len() >= IMPORT_ENTRY_CNT
          || chunk_byte.saturating_add(entry_byte) >= IMPORT_BYTE_CNT)
      {
        self
          .write_chunk_with_retry(ctx, &chunk, call, lease, &mut state)
          .await?;
        chunk.clear();
        chunk_byte = 0;
        maybe_yield().await;
      }
      chunk_byte = chunk_byte.saturating_add(entry_byte);
      chunk.push(KvMutation::put(key, value));
    }
    if !chunk.is_empty() {
      self
        .write_chunk_with_retry(ctx, &chunk, call, lease, &mut state)
        .await?;
    }
    Ok(())
  }

  /// Commits one chunk, retrying only that chunk when a concurrent writer
  /// caused a retryable conflict.
  ///
  /// Every attempt opens a new transaction with its own start timestamp and
  /// re-validates the main rows at that snapshot. A failed attempt never reuses
  /// the rolled-back transaction timestamp.
  async fn write_chunk_with_retry<P: GcPd>(
    &self,
    ctx: &BackfillCtx<'_>,
    chunk: &[KvMutation],
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
    state: &mut ImportState<'_, '_, P>,
  ) -> Result<()> {
    let DdlCall { budget, abort } = call;
    let mut retry = 0_u8;
    let mut check_unique = false;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      if let Some(barrier) = state.barrier.as_deref_mut() {
        barrier.renew_if_due().await?;
      }
      lease.renew(budget).await?;
      let ts = self.backend().tso().await?;
      let kept = self.reconcile_chunk(ctx, ts, chunk, budget).await?;
      if kept.is_empty() {
        return Ok(());
      }
      let kept = if check_unique {
        self.filter_existing_unique(ctx, ts, &kept, budget).await?
      } else {
        kept
      };
      if kept.is_empty() {
        return Ok(());
      }
      match self.write_chunk(ctx, ts, &kept, budget).await {
        Ok(()) => return Ok(()),
        Err(err) if is_retryable_write(&err) => {
          lease.validate(budget).await?;
          if retry >= CHUNK_RETRY_MAX {
            return Err(err);
          }
          retry = retry.saturating_add(1);
          // A strict unique assertion loss is resolved at the next fresh
          // snapshot before another write; a plain conflict revalidates the
          // main rows and relies on the assertion again.
          check_unique = matches!(&err, Error::Kv(KvError::AlreadyExist));
          maybe_yield().await;
        }
        Err(err) if is_undetermined_commit(&err) => {
          let verify_ts = self.backend().tso().await?;
          if self.chunk_present(verify_ts, &kept, budget).await? {
            return Ok(());
          }
          if retry >= CHUNK_RETRY_MAX {
            return Err(err);
          }
          retry = retry.saturating_add(1);
          check_unique = false;
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Writes one chunk at the transaction snapshot timestamp of its attempt.
  async fn write_chunk(
    &self,
    ctx: &BackfillCtx<'_>,
    ts: u64,
    chunk: &[KvMutation],
    budget: TimeoutBudget,
  ) -> Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    write_reorg_batch(self.backend(), ts, chunk, ctx.spec, budget)
      .await
      .map(|_| ())
      .map_err(|err| map_index_error(err, ctx.index.index_id.get()))
  }

  /// Whether every prepared mutation is already visible with the same value.
  async fn chunk_present(
    &self,
    ts: u64,
    chunk: &[KvMutation],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let key_li: Vec<Vec<u8>> = chunk.iter().map(|mutation| mutation.key.clone()).collect();
    let value_li = self
      .backend()
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    Ok(
      chunk
        .iter()
        .zip(value_li)
        .all(|(mutation, value)| mutation.value.as_deref() == value.as_deref()),
    )
  }

  /// Keeps only backfill entries that still match the current main-table row.
  ///
  /// Both the main row and the index write are read and committed at `ts`, so
  /// a later concurrent change forces another conflict retry instead of being
  /// overwritten by the snapshot writer.
  async fn reconcile_chunk(
    &self,
    ctx: &BackfillCtx<'_>,
    ts: u64,
    chunk: &[KvMutation],
    budget: TimeoutBudget,
  ) -> Result<Vec<KvMutation>> {
    if chunk.is_empty() {
      return Ok(Vec::new());
    }
    let mut handle_li = Vec::with_capacity(chunk.len());
    for mutation in chunk {
      let Some(value) = mutation.value.as_deref() else {
        return Err(Error::InvalidTable(
          "backfill produced a delete mutation for a put-only path",
        ));
      };
      let entry = IndexEntry {
        key: mutation.key.clone(),
        value: value.to_vec(),
      };
      handle_li.push(ctx.spec.decode(&entry)?.handle);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| ctx.store.row_key(handle))
      .collect();
    let raw_li = self
      .backend()
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let mut keep_li = Vec::with_capacity(chunk.len());
    for ((mutation, handle), raw) in chunk.iter().zip(handle_li).zip(raw_li) {
      let Some(raw) = raw else {
        continue;
      };
      let value_li = decode_projected(ctx.store, &raw, ctx.projection)?;
      let row = Row::from_field_li(value_li);
      let Some(current) = ctx.spec.entry(&row, &handle)? else {
        continue;
      };
      if mutation.key == current.key && mutation.value.as_deref() == Some(current.value.as_slice())
      {
        keep_li.push(mutation.clone());
      }
    }
    Ok(keep_li)
  }

  /// Removes strict unique puts whose committed value is already identical.
  async fn filter_existing_unique(
    &self,
    ctx: &BackfillCtx<'_>,
    ts: u64,
    chunk: &[KvMutation],
    budget: TimeoutBudget,
  ) -> Result<Vec<KvMutation>> {
    let mut key_li = Vec::new();
    let mut strict_li = Vec::with_capacity(chunk.len());
    for mutation in chunk {
      let strict = match mutation.value.as_deref() {
        Some(value) => ctx.spec.unique && ctx.spec.value_is_strict_unique(value)?,
        None => false,
      };
      strict_li.push(strict);
      if strict {
        key_li.push(mutation.key.clone());
      }
    }
    if key_li.is_empty() {
      return Ok(chunk.to_vec());
    }
    let existing_li = self
      .backend()
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let mut existing_iter = existing_li.into_iter();
    let mut keep_li = Vec::with_capacity(chunk.len());
    for (mutation, strict) in chunk.iter().zip(strict_li) {
      if strict {
        match existing_iter.next().flatten() {
          Some(previous) if Some(previous.as_slice()) == mutation.value.as_deref() => {}
          Some(_) => return Err(Error::UniqueViolation(ctx.index.index_id.get())),
          None => keep_li.push(mutation.clone()),
        }
      } else {
        keep_li.push(mutation.clone());
      }
    }
    Ok(keep_li)
  }
}

/// Scans and decodes one main-table page into index entries.
async fn scan_page<B: KvClient>(ctx: ScanCtx<'_, B>, req: PageReq) -> Result<PageResult> {
  if ctx.abort.is_aborted() {
    return Err(Error::Timeout(TimeoutKind::Statement));
  }
  if let Some(kind) = ctx.budget.expired_kind(Instant::now()) {
    return Err(Error::Timeout(kind));
  }
  let limit = req.limit;
  let pair_li = ctx
    .backend
    .scan(ScanReq {
      begin: req.begin,
      end: req.end,
      limit,
      ts: req.ts,
      mode: ReadMode::Leader,
      busy_threshold_ms: BACKFILL_BUSY_THRESHOLD_MS,
      not_fill_cache: true,
      request_source: crate::INTERNAL_DDL_SOURCE,
      budget: ctx.budget,
      now: Instant::now(),
    })
    .await?;
  if ctx.abort.is_aborted() {
    return Err(Error::Timeout(TimeoutKind::Statement));
  }
  if pair_li.is_empty() {
    return Ok(PageResult::default());
  }
  let maintainer = Maintainer::with_state(ctx.spec, ctx.index.state);
  let mut entry_li = Vec::with_capacity(pair_li.len());
  for (pos, (key, raw)) in pair_li.iter().enumerate() {
    if pos % ABORT_CHECK_STRIDE == 0 && ctx.abort.is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    let value_li = decode_projected(ctx.store, raw, ctx.projection)?;
    let handle = ctx.store.decode_row_handle(key)?;
    let row = Row::from_field_li(value_li);
    let Some(write) = maintainer.backfill(&row, &handle)? else {
      continue;
    };
    let Some(value) = write.value else {
      return Err(Error::InvalidTable(
        "backfill produced a delete mutation for a put-only path",
      ));
    };
    entry_li.push((write.key, value));
  }
  let scanned = pair_li.len();
  let last_key = pair_li.last().map(|(key, _)| key.clone());
  Ok(PageResult {
    entry_li,
    scanned,
    filled: scanned == usize::try_from(limit).unwrap_or(usize::MAX),
    last_key,
  })
}

/// Polls every boxed future concurrently and returns outputs in input order.
async fn poll_all<F: Future>(mut fut_li: Vec<Pin<Box<F>>>) -> Vec<F::Output> {
  let mut out_li: Vec<Option<F::Output>> = fut_li.iter().map(|_| None).collect();
  poll_fn(|cx| {
    let mut pending = false;
    for (fut, out) in fut_li.iter_mut().zip(out_li.iter_mut()) {
      if out.is_some() {
        continue;
      }
      match fut.as_mut().poll(cx) {
        Poll::Ready(value) => *out = Some(value),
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
  out_li.into_iter().flatten().collect()
}

/// Clips the region task ranges to the persisted resume cursor.
fn clip_task_li(raw_task_li: Vec<BackfillRange>, start_cursor: &[u8]) -> Vec<BackfillRange> {
  let mut out = Vec::with_capacity(raw_task_li.len());
  for (begin, end) in raw_task_li {
    let begin = if start_cursor.is_empty() || start_cursor <= begin.as_slice() {
      begin
    } else {
      start_cursor.to_vec()
    };
    if !end.is_empty() && begin >= end {
      continue;
    }
    out.push((begin, end));
  }
  out
}

/// Whether a write failed with an outcome that may already have committed.
fn is_undetermined_commit(err: &Error) -> bool {
  matches!(
    err,
    Error::Kv(
      KvError::Timeout(_)
        | KvError::RegionError(_)
        | KvError::Undetermined
        | KvError::Grpc(_)
        | KvError::Flow(_)
        | KvError::Base(_)
    )
  )
}

/// Maps one bulk write failure onto the DDL error space.
fn map_index_error(err: IndexError, index_id: u64) -> Error {
  match err {
    IndexError::Kv(kv) => Error::Kv(kv),
    IndexError::UniqueViolation(_) => Error::UniqueViolation(index_id),
    other => Error::from(other),
  }
}

/// Maps one local sort failure onto the DDL error space.
fn map_sort_error(err: SortError, index: &IndexMeta) -> Error {
  match err {
    SortError::Conflict => {
      if index.unique {
        Error::UniqueViolation(index.index_id.get())
      } else {
        Error::InvalidTable("backfill produced conflicting duplicate index keys")
      }
    }
    SortError::Io(err) => Error::Base(Box::new(BaseError::Io(err))),
  }
}

#[cfg(test)]
mod test {
  use std::{error::Error as StdError, result::Result as StdResult};

  use anydb_base::{
    ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
  };
  use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_store::TableStore;

  use super::*;
  use crate::error::Error;

  #[test]
  fn corrupt_unique_value_propagates_from_filter_existing_unique()
  -> StdResult<(), Box<dyn StdError>> {
    let rt = hio::MockRuntime::new()?;
    rt.block_on(async {
      let cluster = MockCluster::new();
      let backend = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
      let executor = DdlExecutor::new(backend, 1, 0)?;
      let meta = TableMeta {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        schema_id: SchemaId::new(3),
        table_id: TableId::new(4),
        name: "t".into(),
        pg_oid: FIRST_USER_OID,
        phys_table_id: 1024,
        scope_id: None,
        temporary: false,
        unlogged: false,
        replica_identity: ReplicaIdentity::Default,
        replica_identity_index_id: None,
        relallfrozen: 0,
        table_version: 1,
        identity_col: None,
        column_li: vec![
          ColumnMeta::new(ColId::new(1), "id", anydb_base::SqlType::Int8),
          ColumnMeta::new(ColId::new(2), "name", anydb_base::SqlType::Text),
        ],
        constraint_li: Vec::new(),
        foreign_key_li: Vec::new(),
        index_li: Vec::new(),
        tier_policy: TierPolicy::HOT_ONLY,
        rls: false,
        force_rls: false,
        owner: RoleId::new(1),
      };
      let store = TableStore::new(meta, ColId::new(1))?;
      let index = IndexMeta::new(
        IndexId::new(7),
        "u",
        FIRST_USER_OID + 1,
        vec![ColId::new(2)],
      );
      let spec = IndexSpec::new(
        OrgId::new(1),
        1024,
        None,
        IndexId::new(7),
        vec![ColId::new(2)],
      )
      .with_unique(true);
      let ctx = BackfillCtx {
        store: &store,
        index: &index,
        spec: &spec,
        projection: &[],
      };
      let err = executor
        .filter_existing_unique(
          &ctx,
          1,
          &[KvMutation::put(vec![b'k'], vec![0x02])],
          TimeoutBudget::empty(),
        )
        .await
        .expect_err("a corrupt unique value must not be skipped");
      assert!(matches!(
        err,
        Error::Index(index_err) if matches!(*index_err, IndexError::CorruptEntry(_))
      ));
      Ok::<(), Box<dyn StdError>>(())
    })?;
    Ok(())
  }
}
