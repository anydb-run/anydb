//! Shared paged backfill driver, safe-point barrier guard, and span splitting.

use anydb_base::{TimeoutBudget, TimeoutKind, hlc_to_tso_u64};
use anydb_spi_kv::{KvStore, KvTxn};
use hio_sync::AbortToken;
use hlc_clock::HlcTs;

use super::{BackfillRange, DdlExecutor, safepoint::KvBackfillBarrier};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
};

/// Ordered cursor and adaptive batch state across partitioned backfill ranges.
pub(super) struct RangePager {
  task_li: Vec<BackfillRange>,
  task_idx: usize,
  cursor: Vec<u8>,
  task_end: Vec<u8>,
  effective: u32,
  max_batch: u32,
  last_used: u32,
  exhausted: bool,
}

impl RangePager {
  /// Builds a pager over pre-clipped sorted `task_li` with initial `batch`.
  pub(super) fn new(task_li: Vec<BackfillRange>, batch: u32) -> Self {
    let mut pager = Self {
      task_li,
      task_idx: 0,
      cursor: Vec::new(),
      task_end: Vec::new(),
      effective: batch.max(1),
      max_batch: batch.max(1),
      last_used: batch.max(1),
      exhausted: true,
    };
    pager.advance_task();
    pager
  }

  /// Moves into the next non-empty task sub-range if one exists.
  fn advance_task(&mut self) {
    while let Some((begin, end)) = self.task_li.get(self.task_idx) {
      self.task_idx = self.task_idx.saturating_add(1);
      if !end.is_empty() && begin >= end {
        continue;
      }
      self.cursor = begin.clone();
      self.task_end = end.clone();
      self.effective = self.max_batch;
      self.exhausted = false;
      return;
    }
    self.exhausted = true;
  }

  /// Returns `(cursor, task_end, batch)` for the next page scan, or `None` when done.
  pub(super) fn next_window(&mut self) -> Option<(&[u8], &[u8], u32)> {
    if self.exhausted {
      self.advance_task();
      if self.exhausted {
        return None;
      }
    }
    self.last_used = self.effective;
    Some((&self.cursor, &self.task_end, self.effective))
  }

  /// Ends the active sub-range immediately (for example on an empty scan page).
  pub(super) fn finish_range(&mut self) {
    self.exhausted = true;
  }

  /// Halves the batch size on a retryable write error; returns `false` once retries exhaust.
  pub(super) fn retry_halved(&mut self, unit_retry: &mut u8) -> bool {
    if self.effective > 1 {
      self.effective = (self.effective / 2).max(1);
      true
    } else if *unit_retry < 4 {
      *unit_retry = unit_retry.saturating_add(1);
      true
    } else {
      false
    }
  }

  /// Marks the active page committed/applied and grows the batch up to `max_batch`.
  pub(super) fn complete_page(&mut self, row_cnt: usize, next_cursor: Vec<u8>) {
    self.effective = self.last_used.saturating_mul(2).min(self.max_batch);
    if row_cnt < self.last_used as usize {
      self.exhausted = true;
      return;
    }
    self.cursor = next_cursor;
    if !self.task_end.is_empty() && self.cursor >= self.task_end {
      self.exhausted = true;
    }
  }

  /// Fixed-batch completion variant for hosts that do not double batch size.
  pub(super) fn complete_fixed_page(&mut self, row_cnt: usize, next_cursor: Vec<u8>) {
    if row_cnt < self.last_used as usize {
      self.exhausted = true;
      return;
    }
    self.cursor = next_cursor;
    if !self.task_end.is_empty() && self.cursor >= self.task_end {
      self.exhausted = true;
    }
  }
}

/// Shared execution harness for snapshot-pinned sequential range backfills.
pub(super) struct BackfillDriver<'a, B: KvStore, W, P: SafePointPlane> {
  exec: &'a DdlExecutor<B, W>,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  barrier: Option<KvBackfillBarrier<'a, B, P>>,
}

impl<'a, B: KvStore + Clone, W: super::LocalWatermarkSource, P: SafePointPlane>
  BackfillDriver<'a, B, W, P>
{
  /// Probes a single consistent snapshot timestamp before arming a barrier.
  pub(super) async fn probe_snapshot(
    exec: &DdlExecutor<B, W>,
    budget: TimeoutBudget,
  ) -> Result<(HlcTs, u64)> {
    let deadline = budget.effective_deadline_checked()?;
    let probe = exec.backend().begin(deadline).await?;
    let read_hlc = probe.start_ts();
    let read_ts = hlc_to_tso_u64(read_hlc);
    let rollback = probe.rollback().await;
    let read_ts = read_ts?;
    rollback?;
    Ok((read_hlc, read_ts))
  }

  /// Arms an optional safe-point barrier at `start_ts`.
  pub(super) async fn arm(
    exec: &'a DdlExecutor<B, W>,
    safe_point: Option<&'a P>,
    start_ts: u64,
    budget: TimeoutBudget,
    abort: &'a AbortToken,
  ) -> Result<Self> {
    let barrier = match safe_point {
      Some(safe_point) => {
        let nonce = exec.next_task_id(start_ts, budget).await?;
        Some(
          KvBackfillBarrier::arm(
            exec.backend(),
            safe_point,
            exec.keyspace(),
            (start_ts, nonce),
            budget,
          )
          .await?,
        )
      }
      None => None,
    };
    Ok(Self {
      exec,
      budget,
      abort,
      barrier,
    })
  }

  /// Partitions `span` via `exec.backfill_task_li` and clips sub-ranges to `start_cursor`.
  pub(super) fn plan_tasks(&self, span: &BackfillRange, start_cursor: &[u8]) -> Vec<BackfillRange> {
    let raw_li = self.exec.backfill_task_li(span);
    if start_cursor.is_empty() {
      return raw_li;
    }
    raw_li
      .into_iter()
      .filter_map(|(begin, end)| {
        if !end.is_empty() && end.as_slice() <= start_cursor {
          return None;
        }
        let clipped = if start_cursor > begin.as_slice() {
          start_cursor.to_vec()
        } else {
          begin
        };
        if !end.is_empty() && clipped >= end {
          None
        } else {
          Some((clipped, end))
        }
      })
      .collect()
  }

  /// Ensures neither caller cancellation nor execution budget has expired.
  pub(super) fn check_liveness(&self) -> Result<()> {
    if self.abort.is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    if let Some(kind) = self.budget.expired_kind_now() {
      return Err(Error::Timeout(kind));
    }
    Ok(())
  }

  /// Renews the safe-point barrier when its lease window approaches expiry.
  pub(super) async fn renew_barrier(&mut self) -> Result<()> {
    if let Some(barrier) = self.barrier.as_mut() {
      barrier.renew_if_due(self.budget).await?;
    }
    Ok(())
  }

  /// Verifies liveness and refreshes the safe-point barrier before a page read/write.
  pub(super) async fn before_page(&mut self) -> Result<()> {
    self.check_liveness()?;
    self.renew_barrier().await
  }

  /// Releases the safe-point barrier on both success and failure paths.
  pub(super) async fn finish<T>(self, result: Result<T>) -> Result<T> {
    let released = match self.barrier {
      Some(barrier) => barrier.release().await,
      None => Ok(()),
    };
    match (result, released) {
      (Ok(value), Ok(())) => Ok(value),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }
}

/// Splits `[span.0, span.1)` into up to `parts` strictly ordered sub-ranges.
pub(super) fn split_backfill_span(span: &BackfillRange, parts: usize) -> Vec<BackfillRange> {
  if parts <= 1 || span.1.is_empty() || span.0 >= span.1 {
    return vec![(span.0.clone(), span.1.clone())];
  }
  let split_li = compute_split_keys(&span.0, &span.1, parts);
  if split_li.is_empty() {
    return vec![(span.0.clone(), span.1.clone())];
  }
  let mut out = Vec::with_capacity(split_li.len() + 1);
  let mut prev = span.0.clone();
  for split in split_li {
    if prev < split && split < span.1 {
      out.push((prev, split.clone()));
      prev = split;
    }
  }
  out.push((prev, span.1.clone()));
  out
}

/// Computes up to `parts - 1` strictly increasing keys in `(begin, end)`.
fn compute_split_keys(begin: &[u8], end: &[u8], parts: usize) -> Vec<Vec<u8>> {
  let target = parts.saturating_sub(1);
  if target == 0 {
    return Vec::new();
  }
  let lcp = begin
    .iter()
    .zip(end.iter())
    .take_while(|(a, b)| a == b)
    .count();
  if begin.len() == lcp {
    let Some(&end_byte) = end.get(lcp) else {
      return Vec::new();
    };
    if end_byte >= 2 {
      return interpolate_bytes(1, end_byte as usize, target)
        .into_iter()
        .map(|b| {
          let mut k = begin.to_vec();
          k.push(b);
          k
        })
        .collect();
    }
    return Vec::new();
  }
  let (Some(&a), Some(&b)) = (begin.get(lcp), end.get(lcp)) else {
    return Vec::new();
  };
  if b > a.saturating_add(1) {
    return interpolate_bytes(a as usize + 1, b as usize, target)
      .into_iter()
      .map(|byte| {
        let mut k = begin[..lcp].to_vec();
        k.push(byte);
        k
      })
      .collect();
  }
  if begin.len() > lcp + 1 {
    let next = begin[lcp + 1];
    if next < 254 {
      return interpolate_bytes(next as usize + 1, 256, target)
        .into_iter()
        .map(|byte| {
          let mut k = begin[..=lcp].to_vec();
          k.push(byte);
          k
        })
        .collect();
    }
  }
  // `KeyRange::prefix_range(prefix)` produces `begin = prefix`, `end = prefix_end`
  // with `b == a + 1`. Appending one byte partitions suffixes `[begin ++ [0..=255])`.
  interpolate_bytes(1, 256, target)
    .into_iter()
    .map(|byte| {
      let mut k = begin.to_vec();
      k.push(byte);
      k
    })
    .collect()
}

/// Picks up to `count` strictly increasing bytes inside the half-open interval `[lo, hi)`.
fn interpolate_bytes(lo: usize, hi: usize, count: usize) -> Vec<u8> {
  let width = hi.saturating_sub(lo);
  let pick = count.min(width);
  if pick == 0 {
    return Vec::new();
  }
  let mut out = Vec::with_capacity(pick);
  let mut prev = None;
  for idx in 1..=pick {
    let raw = lo + (idx * width) / (pick + 1);
    let clamped = match prev {
      Some(p) if raw <= p => p + 1,
      _ => raw,
    };
    if clamped >= hi || clamped > u8::MAX as usize {
      break;
    }
    let byte = clamped as u8;
    prev = Some(clamped);
    out.push(byte);
  }
  out
}
