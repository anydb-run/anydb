//! Concurrent table scan, local external merge sort and bulk import of one
//! B-tree index backfill.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  result::Result as StdResult,
  task::Poll,
};
use std::time::Instant;

use anydb_base::{ColId, Error as BaseError, TimeoutBudget, TimeoutKind, hlc_to_tso_u64};
use anydb_catalog::IndexMeta;
use anydb_index::{
  Error as IndexError, IndexEntry, IndexSpec, KvMutation, Maintainer, Row, write_reorg_batch_txn,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_type::{DeadlineMs, KeyspaceId};
use anydb_store::TableStore;
use anydb_tuple::RowKeyAad;
use hio::maybe_yield;
use hio_exec::try_join;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use ordkey::next_key;

use super::{
  BackfillRange, CheckpointCadence, DdlCall, DdlExecutor,
  backfill_sort::{BackfillSorter, SortEntry, SortError, SortedEntryStream},
  decode_projected,
  index::cleanup_budget,
  index_build::{BackfillCtx, BackfillRun},
  is_retryable_write,
  safepoint::KvBackfillBarrier,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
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
struct ScanCtx<'a, B: KvStore> {
  backend: &'a B,
  keyspace_id: KeyspaceId,
  store: &'a TableStore,
  index: &'a IndexMeta,
  spec: &'a IndexSpec,
  projection: &'a [ColId],
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl<B: KvStore> Clone for ScanCtx<'_, B> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<B: KvStore> Copy for ScanCtx<'_, B> {}

/// One range page request.
struct PageReq {
  ts: HlcTs,
  begin: Vec<u8>,
  end: Vec<u8>,
  limit: u32,
}

/// Mutable progress of one import pass: the durable safe-point barrier.
struct ImportState<'a, 'b, B: KvStore, P: SafePointPlane> {
  barrier: Option<&'a mut KvBackfillBarrier<'b, B, P>>,
}

/// Entries and progress of one scanned main-table page.
#[derive(Default)]
struct PageResult {
  entry_li: Vec<SortEntry>,
  scanned: usize,
  filled: bool,
  last_key: Option<Vec<u8>>,
}

/// Cursor state of one scan range.
struct RangeState {
  cursor: Vec<u8>,
  end: Vec<u8>,
  done: bool,
}

/// Inputs of one concurrent scan group.
struct GroupReq<'a, 'b, 'c, 'd, B: KvStore, P: SafePointPlane> {
  ctx: &'a BackfillCtx<'b>,
  range_li: &'a [BackfillRange],
  ts: HlcTs,
  batch: u32,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  lease: &'a TableLease<'c, B>,
  lease_cadence: &'a mut CheckpointCadence,
  sorter: &'a mut BackfillSorter,
  barrier: Option<&'a mut KvBackfillBarrier<'d, B, P>>,
}

/// Rows scanned by one completed group.
struct GroupScan {
  scanned: usize,
  max_key: Option<Vec<u8>>,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Backfills every row of one table into one index.
  ///
  /// The main table is scanned concurrently along span chunks, the produced
  /// index entries are sorted locally (spilling to temporary runs when needed)
  /// and the sorted result is imported in bulk. Duplicate keys are detected in
  /// the sort, while strict unique keys carry `WriteCond::IfAbsent` so a
  /// concurrent or resumed writer can never silently overwrite another value.
  pub(super) async fn backfill_index<P: SafePointPlane>(
    &self,
    ctx: BackfillCtx<'_>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    run: BackfillRun<'_, P>,
  ) -> Result<(usize, u64)> {
    let BackfillRun {
      batch,
      budget,
      abort,
      safe_point,
    } = run;
    // One snapshot timestamp protects every paginated read; the optional barrier
    // pins history at that timestamp until the build finishes.
    let deadline = budget.effective_deadline_checked()?;
    let probe = self.backend().begin(deadline).await?;
    let read_hlc = probe.start_ts();
    let read_ts = hlc_to_tso_u64(read_hlc);
    let _ = probe.rollback().await;
    let read_ts = read_ts?;
    let mut barrier = match safe_point {
      Some(safe_point) => {
        let nonce = self.next_task_id(read_ts, budget).await?;
        Some(
          KvBackfillBarrier::arm(
            self.backend(),
            safe_point,
            self.keyspace(),
            (read_ts, nonce),
            budget,
          )
          .await?,
        )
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
      let mut written_byte = 0_u64;
      for group in task_li.chunks(concurrency) {
        if abort.is_aborted() {
          return Err(Error::Timeout(TimeoutKind::Statement));
        }
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        if let Some(barrier) = barrier.as_mut() {
          barrier.renew_if_due(budget).await?;
        }
        let mut sorter = BackfillSorter::new(sort_byte);
        let group_scan = match self
          .scan_group(GroupReq {
            ctx: &ctx,
            range_li: group,
            ts: read_hlc,
            batch,
            budget,
            abort,
            lease,
            lease_cadence: &mut lease_cadence,
            sorter: &mut sorter,
            barrier: barrier.as_mut(),
          })
          .await
        {
          Ok(scan) => scan,
          Err(err) => {
            let _ = sorter.cleanup().await;
            return Err(err);
          }
        };
        let mut stream = sorter
          .finish()
          .await
          .map_err(|err| map_sort_error(err, ctx.index))?;
        let import_res = self
          .import_entries(
            &ctx,
            &mut stream,
            DdlCall { budget, abort },
            lease,
            ImportState {
              barrier: barrier.as_mut(),
            },
          )
          .await;
        let cleanup_res = stream.cleanup().await;
        let group_byte = import_res?;
        cleanup_res.map_err(|err| map_sort_error(err, ctx.index))?;
        written_byte = written_byte.saturating_add(group_byte);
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
      Ok((scanned, written_byte))
    }
    .await;
    let released = match barrier {
      Some(barrier) => barrier.release().await,
      None => Ok(()),
    };
    if result.is_err()
      && dirty
      && let Err(err) = self.queue.checkpoint(job, lease, cleanup_budget()).await
    {
      log::warn!("index backfill checkpoint of committed groups failed: {err}");
    }
    match (result, released) {
      (Ok(outcome), Ok(())) => Ok(outcome),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }

  /// Scans one group of ranges concurrently into `sorter`.
  async fn scan_group<P: SafePointPlane>(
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
        barrier.renew_if_due(budget).await?;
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
        keyspace_id: self.keyspace().id(),
        store: ctx.store,
        index: ctx.index,
        spec: ctx.spec,
        projection: ctx.projection,
        budget,
        abort,
      };
      let make_req = |idx: usize| -> Result<PageReq> {
        let Some(state) = state_li.get(idx) else {
          return Err(Error::InvalidTable("backfill scan state is missing"));
        };
        Ok(PageReq {
          ts,
          begin: state.cursor.clone(),
          end: state.end.clone(),
          limit: batch,
        })
      };
      let page_li = match active_idx_li.as_slice() {
        [idx] => vec![scan_page(scan_ctx, make_req(*idx)?).await?],
        [idx_a, idx_b] => {
          let (page_a, page_b) = try_join(
            scan_page(scan_ctx, make_req(*idx_a)?),
            scan_page(scan_ctx, make_req(*idx_b)?),
          )
          .await?;
          vec![page_a, page_b]
        }
        _ => {
          let mut fut_li = Vec::with_capacity(active_idx_li.len());
          for &idx in &active_idx_li {
            fut_li.push(Box::pin(scan_page(scan_ctx, make_req(idx)?)));
          }
          try_poll_all(fut_li).await?
        }
      };
      for (idx, page) in active_idx_li.into_iter().zip(page_li) {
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
            .await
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
  async fn import_entries<P: SafePointPlane>(
    &self,
    ctx: &BackfillCtx<'_>,
    stream: &mut SortedEntryStream,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
    mut state: ImportState<'_, '_, B, P>,
  ) -> Result<u64> {
    let DdlCall { budget, abort } = call;
    let mut chunk = Vec::new();
    let mut chunk_byte = 0_usize;
    let mut written_byte = 0_u64;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      if let Some(barrier) = state.barrier.as_deref_mut() {
        barrier.renew_if_due(budget).await?;
      }
      let Some((key, value)) = stream
        .next_entry()
        .await
        .map_err(|err| map_sort_error(err, ctx.index))?
      else {
        break;
      };
      let entry_byte = key.len().saturating_add(value.len());
      if !chunk.is_empty()
        && (chunk.len() >= IMPORT_ENTRY_CNT
          || chunk_byte.saturating_add(entry_byte) >= IMPORT_BYTE_CNT)
      {
        written_byte = written_byte.saturating_add(
          self
            .write_chunk_with_retry(ctx, &chunk, call, lease, &mut state)
            .await?,
        );
        chunk.clear();
        chunk_byte = 0;
        maybe_yield().await;
      }
      chunk_byte = chunk_byte.saturating_add(entry_byte);
      chunk.push(KvMutation::put(key, value));
    }
    if !chunk.is_empty() {
      written_byte = written_byte.saturating_add(
        self
          .write_chunk_with_retry(ctx, &chunk, call, lease, &mut state)
          .await?,
      );
    }
    Ok(written_byte)
  }

  /// Commits one chunk, retrying only that chunk when a concurrent writer
  /// caused a retryable conflict.
  ///
  /// Every attempt opens a new transaction with its own start timestamp and
  /// re-validates the main rows at that snapshot. A failed attempt never reuses
  /// the rolled-back transaction timestamp.
  async fn write_chunk_with_retry<P: SafePointPlane>(
    &self,
    ctx: &BackfillCtx<'_>,
    chunk: &[KvMutation],
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
    state: &mut ImportState<'_, '_, B, P>,
  ) -> Result<u64> {
    let DdlCall { budget, abort } = call;
    let mut retry = 0_u8;
    let mut check_unique = false;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      let deadline = budget.effective_deadline_checked()?;
      if let Some(barrier) = state.barrier.as_deref_mut() {
        barrier.renew_if_due(budget).await?;
      }
      lease.renew(budget).await?;
      let txn = self.backend().begin(deadline).await?;
      let prep: Result<Vec<KvMutation>> = async {
        let kept = self
          .reconcile_chunk_in_txn(ctx, &txn, chunk, deadline)
          .await?;
        if kept.is_empty() || !check_unique {
          return Ok(kept);
        }
        self
          .filter_existing_unique_in_txn(ctx, &txn, &kept, deadline)
          .await
      }
      .await;
      let kept = match prep {
        Ok(kept) if kept.is_empty() => {
          let _ = txn.rollback().await;
          return Ok(0);
        }
        Ok(kept) => kept,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match write_reorg_batch_txn(self.backend(), txn, &kept, ctx.spec, budget)
        .await
        .map(|_| ())
        .map_err(|err| map_index_error(err, ctx.index.index_id.get()))
      {
        Ok(()) => return Ok(chunk_entry_byte(&kept)),
        Err(err) if is_undetermined_commit(&err) => {
          if self.chunk_present(&kept, budget).await? {
            return Ok(chunk_entry_byte(&kept));
          }
          if retry >= CHUNK_RETRY_MAX {
            return Err(err);
          }
          retry = retry.saturating_add(1);
          check_unique = false;
          maybe_yield().await;
        }
        Err(err) if is_retryable_write(&err) => {
          lease.validate(budget).await?;
          if retry >= CHUNK_RETRY_MAX {
            return Err(err);
          }
          retry = retry.saturating_add(1);
          check_unique = matches!(&err, Error::Kv(KvErr::AlreadyExists));
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Whether every prepared mutation is already visible with the same value.
  async fn chunk_present(&self, chunk: &[KvMutation], budget: TimeoutBudget) -> Result<bool> {
    let deadline = budget.effective_deadline_checked()?;
    let key_li: Vec<&[u8]> = chunk
      .iter()
      .map(|mutation| mutation.key.as_slice())
      .collect();
    let value_li = self.backend().batch_get(&key_li, None, deadline).await?;
    Ok(
      chunk
        .iter()
        .zip(value_li)
        .all(|(mutation, value)| mutation.value.as_deref() == value.as_deref()),
    )
  }

  /// Keeps only backfill entries that still match the current main-table row.
  ///
  /// Both the main row read and the index write share the same `txn`, so a
  /// later concurrent change forces a conflict retry instead of being
  /// overwritten by the snapshot writer.
  async fn reconcile_chunk_in_txn(
    &self,
    ctx: &BackfillCtx<'_>,
    txn: &B::Txn,
    chunk: &[KvMutation],
    deadline: Option<DeadlineMs>,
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
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let keyspace_id = self.keyspace().id();
    let raw_li = txn.batch_get(&key_ref_li, deadline).await?;
    let mut keep_li = Vec::with_capacity(chunk.len());
    for (((mutation, handle), key), raw) in chunk.iter().zip(handle_li).zip(&key_li).zip(raw_li) {
      let Some(raw) = raw else {
        continue;
      };
      let aad = RowKeyAad::new(keyspace_id, key);
      let value_li = decode_projected(ctx.store, &raw, ctx.projection, aad)?;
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
  async fn filter_existing_unique_in_txn(
    &self,
    ctx: &BackfillCtx<'_>,
    txn: &B::Txn,
    chunk: &[KvMutation],
    deadline: Option<DeadlineMs>,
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
        key_li.push(mutation.key.as_slice());
      }
    }
    if key_li.is_empty() {
      return Ok(chunk.to_vec());
    }
    let existing_li = txn.batch_get(&key_li, deadline).await?;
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

/// Key and value bytes of the index entries in one import chunk.
fn chunk_entry_byte(chunk: &[KvMutation]) -> u64 {
  chunk.iter().fold(0_u64, |total, mutation| {
    let key_byte = u64::try_from(mutation.key.len()).unwrap_or(u64::MAX);
    let value_byte = mutation
      .value
      .as_ref()
      .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX));
    total.saturating_add(key_byte).saturating_add(value_byte)
  })
}

/// Scans and decodes one main-table page into index entries.
async fn scan_page<B: KvStore>(ctx: ScanCtx<'_, B>, req: PageReq) -> Result<PageResult> {
  if ctx.abort.is_aborted() {
    return Err(Error::Timeout(TimeoutKind::Statement));
  }
  let deadline = ctx.budget.effective_deadline_checked()?;
  let limit = req.limit;
  let pair_li = ctx
    .backend
    .scan(
      &KeyRange::forward(req.begin, req.end, limit as usize),
      Some(req.ts),
      deadline,
    )
    .await?;
  if ctx.abort.is_aborted() {
    return Err(Error::Timeout(TimeoutKind::Statement));
  }
  if pair_li.is_empty() {
    return Ok(PageResult::default());
  }
  let maintainer = Maintainer::with_state(ctx.spec, ctx.index.state);
  let mut entry_li = Vec::with_capacity(pair_li.len());
  for (pos, pair) in pair_li.iter().enumerate() {
    if pos % ABORT_CHECK_STRIDE == 0 && ctx.abort.is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    let aad = RowKeyAad::new(ctx.keyspace_id, &pair.key);
    let value_li = decode_projected(ctx.store, &pair.val, ctx.projection, aad)?;
    let handle = ctx.store.decode_row_handle(&pair.key)?;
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
  let last_key = pair_li.last().map(|pair| pair.key.clone());
  Ok(PageResult {
    entry_li,
    scanned,
    filled: scanned == usize::try_from(limit).unwrap_or(usize::MAX),
    last_key,
  })
}

/// Polls fallible boxed futures concurrently in input order, returning on the
/// first error and dropping slower siblings immediately.
async fn try_poll_all<T, E, F>(mut fut_li: Vec<Pin<Box<F>>>) -> StdResult<Vec<T>, E>
where
  F: Future<Output = StdResult<T, E>>,
{
  let mut out_li: Vec<Option<T>> = fut_li.iter().map(|_| None).collect();
  poll_fn(|cx| {
    let mut pending = false;
    for (fut, out) in fut_li.iter_mut().zip(out_li.iter_mut()) {
      if out.is_some() {
        continue;
      }
      match fut.as_mut().poll(cx) {
        Poll::Ready(Ok(value)) => *out = Some(value),
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => pending = true,
      }
    }
    if pending {
      Poll::Pending
    } else {
      Poll::Ready(Ok(()))
    }
  })
  .await?;
  Ok(out_li.into_iter().flatten().collect())
}

/// Clips the task ranges to the persisted resume cursor.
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
    Error::Kv(KvErr::LockTimeout | KvErr::Unavailable(_) | KvErr::Internal(_))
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
