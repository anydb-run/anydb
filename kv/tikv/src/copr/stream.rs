//! Lazy page stream over one logical coprocessor range.

use std::{cell::RefCell, future::Future, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;

use super::{
  CoprBatch, CoprRun,
  prefetch::{self, Prefetch},
};
use crate::{
  backend::{KvClient, ScanRange},
  error::KvResult,
};

/// Lazy page stream over one logical coprocessor range.
///
/// Pages are routed one bounded window of independent regions at a time and
/// each region continues from its own cursor. Returned pages stay ordered by
/// scan direction, while page bytes buffered ahead of the caller are bounded
/// by [`crate::CoprOpt::prefetch_buffer_byte`]. Dropping the stream or a
/// pending [`Self::next_page`] future aborts every in-flight prefetch task and
/// clears buffered pages.
pub struct CoprStream<B> {
  inner: Rc<RefCell<Prefetch<B>>>,
}

impl<B: KvClient + 'static> CoprStream<B> {
  /// Opens a lazy stream over `run`'s range.
  ///
  /// Nothing is dispatched until the first [`Self::next_page`] call.
  pub(super) fn open(backend: Rc<B>, run: CoprRun<'_>) -> Self {
    Self {
      inner: Rc::new(RefCell::new(Prefetch::open(backend, run))),
    }
  }

  /// Opens a lazy stream over multiple ordered logical sub-ranges.
  pub(super) fn open_ranges(
    backend: Rc<B>,
    run: CoprRun<'_>,
    range_li: &[ScanRange],
  ) -> Self {
    Self {
      inner: Rc::new(RefCell::new(Prefetch::open_ranges(backend, run, range_li))),
    }
  }

  /// Pulls the next page in scan order, or `None` once the range is consumed.
  pub fn next_page(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
  ) -> impl Future<Output = KvResult<Option<CoprBatch>>> + 'static {
    prefetch::next_page(Rc::clone(&self.inner), budget, now)
  }

  /// Bytes retained by returned pages that the caller has not consumed.
  pub fn buffered_byte(&self) -> usize {
    self.inner.borrow().buffered_byte()
  }

  /// Number of prefetch tasks currently in flight.
  pub fn in_flight_cnt(&self) -> usize {
    self.inner.borrow().in_flight_cnt()
  }

  /// Effective concurrent prefetch width after memory-pressure backpressure.
  pub fn effective_max_inflight(&self) -> usize {
    self.inner.borrow().effective_max_inflight()
  }

  /// Current adaptive paging row target.
  pub fn paging_ramp_size(&self) -> u64 {
    self.inner.borrow().paging_ramp_size()
  }
}
