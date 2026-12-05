//! Worker-side usage sink and Infra-core collector over one `hio::chan` ring.

use core::{cell::Cell, result::Result as CoreResult};

use anydb_base::{Error as BaseError, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use hio::chan::{AsyncRx, MAsyncTx, TryRecvErr, TrySendErr, mpsc};

use crate::{
  error::{Error, Result},
  rollup::UsageRollup,
  store::UsageStore,
};

/// Bounded single-consumer ring shared by every worker sender.
type UsageRing = mpsc::Ring<UsageSlice>;

/// Worker-core sink that hands fixed-size slices to the Infra core.
///
/// The hot path performs one lock-free `try_send` and never allocates; a full
/// ring increments [`Self::dropped_cnt`] instead of blocking a SQL worker.
pub struct UsageSink {
  tx: MAsyncTx<UsageRing>,
  dropped_cnt: Cell<u64>,
  closed: Cell<bool>,
}

impl UsageSink {
  /// Wraps one producer endpoint.
  #[inline]
  #[must_use]
  pub fn new(tx: MAsyncTx<UsageRing>) -> Self {
    Self {
      tx,
      dropped_cnt: Cell::new(0),
      closed: Cell::new(false),
    }
  }

  /// Creates another producer endpoint with its own drop counter.
  #[inline]
  #[must_use]
  pub fn clone_sink(&self) -> Self {
    Self::new(self.tx.clone())
  }

  /// Number of slices dropped because the ring was full or closed.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.dropped_cnt.get()
  }
}

impl Clone for UsageSink {
  fn clone(&self) -> Self {
    self.clone_sink()
  }
}

impl UsageSinkSpi for UsageSink {
  fn record_slice(&self, slice: UsageSlice) -> bool {
    if slice.is_zero() || slice.tenant_id == 0 || slice.engine().is_none() {
      return true;
    }
    match self.tx.try_send(slice) {
      Ok(()) => true,
      Err(TrySendErr::Full(_)) => {
        self
          .dropped_cnt
          .set(self.dropped_cnt.get().saturating_add(1));
        false
      }
      Err(TrySendErr::Closed(_)) => {
        self.closed.set(true);
        self
          .dropped_cnt
          .set(self.dropped_cnt.get().saturating_add(1));
        false
      }
    }
  }

  async fn flush(&self) -> CoreResult<(), BaseError> {
    if self.closed.get() {
      return Err(Error::ChannelClosed.into());
    }
    Ok(())
  }
}

/// Infra-core receiver that folds slices into a [`UsageRollup`].
pub struct UsageCollector {
  rx: AsyncRx<UsageRing>,
  rollup: UsageRollup,
  closed: bool,
}

impl UsageCollector {
  /// Wraps one consumer endpoint.
  #[inline]
  #[must_use]
  pub fn new(rx: AsyncRx<UsageRing>) -> Self {
    Self {
      rx,
      rollup: UsageRollup::new(),
      closed: false,
    }
  }

  /// Drains every ready slice, returning how many were folded.
  pub fn drain(&mut self) -> usize {
    self.drain_limit(usize::MAX)
  }

  /// Drains at most `max_cnt` accepted slices.
  ///
  /// Ignored slices (zero, system tenant, unknown engine) do not consume the
  /// quota, so a continuous producer cannot pin the Infra core forever.
  pub fn drain_limit(&mut self, max_cnt: usize) -> usize {
    let mut cnt = 0_usize;
    while cnt < max_cnt {
      match self.rx.try_recv() {
        Ok(slice) => {
          if self.rollup.ingest(slice) {
            cnt = cnt.saturating_add(1);
          }
        }
        Err(TryRecvErr::Empty) => break,
        Err(TryRecvErr::Closed) => {
          self.closed = true;
          break;
        }
      }
    }
    cnt
  }

  /// Awaits one delivered slice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ChannelClosed`] once every worker sender dropped.
  pub async fn recv(&mut self) -> Result<UsageSlice> {
    match self.rx.recv().await {
      Ok(slice) => Ok(slice),
      Err(_) => {
        self.closed = true;
        Err(Error::ChannelClosed)
      }
    }
  }

  /// Drains the ring and persists every pending bucket per keyspace.
  ///
  /// A target is committed only after its own store call returns `Ok`, so a
  /// failed or cancelled write leaves the deltas pending for an idempotent
  /// retry and never produces a cross-keyspace partial commit.
  ///
  /// # Errors
  ///
  /// Forwards the store write failure and reports a closed ring.
  pub async fn flush<S: UsageStore>(&mut self, store: &S) -> Result<usize> {
    self.drain();
    let mut cnt = 0_usize;
    for target in self.rollup.pending_target_li() {
      let row_li = self.rollup.row_li_for(target);
      if row_li.is_empty() {
        continue;
      }
      store.merge_target(target, &row_li).await?;
      self.rollup.commit_target(target);
      cnt = cnt.saturating_add(row_li.len());
    }
    if self.closed {
      return Err(Error::ChannelClosed);
    }
    Ok(cnt)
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
  let (tx, rx) = mpsc::bounded_async::<UsageSlice>(cap.max(1));
  (UsageSink::new(tx), UsageCollector::new(rx))
}
