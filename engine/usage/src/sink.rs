//! Worker-side usage sink and Infra-core collector over one `hio::chan` ring.

use core::{cell::Cell, result::Result as CoreResult};

use anydb_base::{Error as BaseError, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use hio::chan::{MAsyncRx, MAsyncTx, mpmc};

use crate::{error::Result, rollup::UsageRollup, store::UsageStore};

/// Worker-core sink that hands fixed-size slices to the Infra core.
///
/// The hot path performs one lock-free `try_send` and never allocates; a full
/// ring increments [`Self::dropped_cnt`] instead of blocking a SQL worker.
pub struct UsageSink {
  tx: MAsyncTx<mpmc::Ring<UsageSlice>>,
  dropped_cnt: Cell<u64>,
}

impl UsageSink {
  /// Wraps one producer endpoint.
  #[inline]
  #[must_use]
  pub fn new(tx: MAsyncTx<mpmc::Ring<UsageSlice>>) -> Self {
    Self {
      tx,
      dropped_cnt: Cell::new(0),
    }
  }

  /// Number of slices dropped because the ring was full or closed.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt.get()
  }
}

impl UsageSinkSpi for UsageSink {
  fn record_slice(&self, slice: UsageSlice) -> bool {
    if slice.is_zero() {
      return true;
    }
    if self.tx.try_send(slice).is_err() {
      self
        .dropped_cnt
        .set(self.dropped_cnt.get().saturating_add(1));
      return false;
    }
    true
  }

  async fn flush(&self) -> CoreResult<(), BaseError> {
    Ok(())
  }
}

/// Infra-core receiver that folds slices into a [`UsageRollup`].
pub struct UsageCollector {
  rx: MAsyncRx<mpmc::Ring<UsageSlice>>,
  rollup: UsageRollup,
}

impl UsageCollector {
  /// Wraps one consumer endpoint.
  #[inline]
  #[must_use]
  pub fn new(rx: MAsyncRx<mpmc::Ring<UsageSlice>>) -> Self {
    Self {
      rx,
      rollup: UsageRollup::new(),
    }
  }

  /// Drains every ready slice, returning how many were folded.
  pub fn drain(&mut self) -> usize {
    let mut cnt = 0_usize;
    while let Ok(slice) = self.rx.try_recv() {
      self.rollup.ingest(slice);
      cnt = cnt.saturating_add(1);
    }
    cnt
  }

  /// Drains the ring and persists every pending bucket.
  ///
  /// # Errors
  ///
  /// Forwards the store write failure.
  pub async fn flush<S: UsageStore>(&mut self, store: &S) -> Result<usize> {
    self.drain();
    let row_li = self.rollup.drain_row_li();
    if row_li.is_empty() {
      return Ok(0);
    }
    store.put_li(&row_li).await?;
    Ok(row_li.len())
  }

  /// Accumulated buckets of this collector.
  #[inline]
  #[must_use]
  pub const fn rollup(&self) -> &UsageRollup {
    &self.rollup
  }

  /// Mutable accumulated buckets of this collector.
  #[inline]
  pub fn rollup_mut(&mut self) -> &mut UsageRollup {
    &mut self.rollup
  }
}

/// Creates a bounded worker-to-Infra usage channel.
#[must_use]
pub fn channel(cap: usize) -> (UsageSink, UsageCollector) {
  let (tx, rx) = mpmc::bounded_async::<UsageSlice>(cap.max(1));
  (UsageSink::new(tx), UsageCollector::new(rx))
}
