//! Lazy page stream over one logical coprocessor range.

use std::{cell::RefCell, future::Future, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;

use super::{
  CoprBatch, CoprRun,
  prefetch::{self, Prefetch},
};
use crate::{backend::KvClient, error::KvResult};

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
}
