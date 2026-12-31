//! Worker-local metering shared by protocol engines. No storage I/O on the request path.

#![forbid(unsafe_code)]

use core::{
  cell::{Cell, RefCell},
  mem::take,
  time::Duration,
};

use anydb_base::RawUsageDelta;
use anydb_usage::{LocalUsageBatch, LocalUsageKey, LocalUsageMap, UsageSink};
use hio_chan::{AsyncTx, TrySendErr, spsc};
use thiserror::Error;

/// Bounded SPSC path for workers with a dedicated collector.
pub type LocalUsageTx = AsyncTx<spsc::Ring<LocalUsageBatch>>;

/// Maximum normal residence time of a worker batch.
pub const FLUSH_INTERVAL_MS: u64 = 15_000;

#[derive(Debug, Error)]
pub enum FlushError {
  #[error("shutdown local usage batch flush timed out or closed")]
  Unavailable,
  #[error("shutdown local usage batch has no usage sink")]
  Missing,
}

/// One instance per worker and engine. Never hold a map borrow over a yield.
#[derive(Default)]
pub struct UsageBuffer {
  map: RefCell<LocalUsageMap>,
  tx: RefCell<Option<LocalUsageTx>>,
  // A rejected batch retries on the periodic tick, not on every subsequent command.
  backpressured: Cell<bool>,
  // Completed handoffs since construction, including shutdown drains.
  flush_cnt: Cell<u64>,
  // Flush attempts that found the queue closed or full and kept the batch.
  deferred_cnt: Cell<u64>,
}

impl UsageBuffer {
  /// Builds an empty buffer with explicit flush and hard-cap limits.
  #[must_use]
  pub fn with_limits(flush_threshold: usize, hard_cap: usize) -> Self {
    Self {
      map: RefCell::new(LocalUsageMap::with_limits(flush_threshold, hard_cap)),
      tx: RefCell::new(None),
      backpressured: Cell::new(false),
      flush_cnt: Cell::new(0),
      deferred_cnt: Cell::new(0),
    }
  }

  pub fn set_tx(&self, tx: LocalUsageTx) {
    self.tx.replace(Some(tx));
    self.backpressured.set(false);
  }

  #[must_use]
  pub fn has_tx(&self) -> bool {
    self.tx.borrow().is_some()
  }

  /// Number of distinct buckets currently retained before handoff.
  #[inline]
  #[must_use]
  pub fn pending_cnt(&self) -> usize {
    self.map.borrow().len()
  }

  /// Number of new buckets dropped after the hard cap was reached.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.map.borrow().dropped_cnt()
  }

  /// Number of batches handed off successfully since construction.
  #[inline]
  #[must_use]
  pub fn flush_cnt(&self) -> u64 {
    self.flush_cnt.get()
  }

  /// Number of flush attempts deferred because the queue or sink was unavailable.
  #[inline]
  #[must_use]
  pub fn deferred_cnt(&self) -> u64 {
    self.deferred_cnt.get()
  }

  /// Returns whether the delta was accepted and a threshold flush is due.
  #[inline]
  #[must_use]
  pub fn record(&self, (org, db, user, hour): LocalUsageKey, delta: RawUsageDelta) -> (bool, bool) {
    let mut map = self.map.borrow_mut();
    let accepted = map.record(org, db, user, hour, delta);
    if !accepted {
      report_drop(map.dropped_cnt());
    }
    (
      accepted,
      map.len() >= map.flush_threshold() && !self.backpressured.get(),
    )
  }

  fn restore(&self, batch: LocalUsageBatch) {
    self.backpressured.set(true);
    let mut map = self.map.borrow_mut();
    if map.restore_batch(batch) != 0 {
      report_drop(map.dropped_cnt());
    }
  }

  /// Tries one transfer. An unavailable consumer never blocks the core.
  pub fn flush(&self, sink: Option<&UsageSink>) {
    if self.map.borrow().is_empty() {
      return;
    }
    // Avoid materializing a large batch on every tick while the ring is full.
    if self.tx.borrow().as_ref().map_or_else(
      || sink.is_none_or(UsageSink::is_closed),
      |tx| tx.is_closed() || tx.is_full(),
    ) {
      self.backpressured.set(true);
      self
        .deferred_cnt
        .set(self.deferred_cnt.get().saturating_add(1));
      return;
    }
    if let Err(batch) = self.try_flush(sink) {
      self
        .deferred_cnt
        .set(self.deferred_cnt.get().saturating_add(1));
      self.restore(batch);
    }
  }

  fn try_flush(&self, sink: Option<&UsageSink>) -> Result<(), LocalUsageBatch> {
    let batch = self.map.borrow_mut().take_batch();
    self.backpressured.set(false);
    let result = match (self.tx.borrow().as_ref(), sink) {
      (Some(tx), _) => tx.try_send(batch).map_err(|err| match err {
        TrySendErr::Full(batch) | TrySendErr::Closed(batch) => batch,
      }),
      (_, Some(sink)) => sink.try_send_batch(batch),
      _ => Err(batch),
    };
    if result.is_ok() {
      self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    }
    result
  }

  /// Drains a quiescent worker before its storage and collector are stopped.
  pub async fn shutdown(&self, sink: Option<UsageSink>) -> Result<(), FlushError> {
    if self.map.borrow().is_empty() {
      return Ok(());
    }
    let Err(batch) = self.try_flush(sink.as_ref()) else {
      return Ok(());
    };
    let wait = Duration::from_millis(FLUSH_INTERVAL_MS * 2);
    let mut pending = Pending {
      owner: self,
      tx: self.tx.take(),
      batch,
    };
    // A timed send owns its payload even while suspended. Keep one recovery
    // copy only on the congested shutdown path, in case the future is dropped.
    let delivered = match (&mut pending.tx, sink) {
      (Some(tx), _) if !tx.is_closed() => {
        tx.send_timeout(pending.batch.clone(), wait).await.is_ok()
      }
      (None, Some(sink)) if !sink.is_closed() => sink
        .send_batch_timeout(pending.batch.clone(), wait)
        .await
        .is_ok(),
      (None, None) => return Err(FlushError::Missing),
      _ => false,
    };
    if !delivered {
      return Err(FlushError::Unavailable);
    }
    pending.batch.clear();
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    Ok(())
  }
}

/// Returns the exclusive sender and any undelivered counters on cancellation.
struct Pending<'a> {
  owner: &'a UsageBuffer,
  tx: Option<LocalUsageTx>,
  batch: LocalUsageBatch,
}

impl Drop for Pending<'_> {
  fn drop(&mut self) {
    if let Some(tx) = self.tx.take() {
      self.owner.tx.borrow_mut().get_or_insert(tx);
    }
    if !self.batch.is_empty() {
      self.owner.restore(take(&mut self.batch));
    }
  }
}

fn report_drop(count: u64) {
  if count == 1 || count.is_multiple_of(1_024) {
    log::warn!("anydb: local usage map reached hard cap; dropped_cnt={count}");
  }
}
