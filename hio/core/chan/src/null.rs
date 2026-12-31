//! Zero-buffer close-broadcast flavor `NullQueue` and RAII `CloseHandle`.

use std::sync::Arc;

use hio_queue::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue};

use crate::{flavor::Flavor, shared::ChanShared};

/// Zero-sized queue payload for close-signal channels (`Null`).
#[derive(Default)]
pub struct NullQueue;

impl RawQueue for NullQueue {
  type Item = ();
  const IS_BOUNDED: bool = false;

  #[inline]
  unsafe fn try_push_ptr(&self, _src: *const Self::Item) -> bool {
    false
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<Self::Item> {
    None
  }

  #[inline]
  fn len(&self) -> usize {
    0
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    None
  }
}

impl RawSelectQueue for NullQueue {
  type Token = ();

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    None
  }

  #[inline]
  unsafe fn read_token(&self, _token: Self::Token) -> Self::Item {}
}

// A null queue discards every payload, so any number of producers or
// consumers can share it.
impl MultiProducer for NullQueue {}
impl MultiConsumer for NullQueue {}

/// Cloneable RAII shutdown-signal guard; dropping the final clone closes paired receivers.
pub struct CloseHandle<F: Flavor> {
  shared: Arc<ChanShared<F>>,
}

// SAFETY: `ChanShared<F>` synchronizes `tx_cnt` and close wakeups atomically.
unsafe impl<F: Flavor> Send for CloseHandle<F> {}
// SAFETY: `CloseHandle` shares `ChanShared<F>` cleanly across threads.
unsafe impl<F: Flavor> Sync for CloseHandle<F> {}

impl<F: Flavor> CloseHandle<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self { shared }
  }

  /// Explicitly drops this close guard cleanly, triggering closure if it was the last handle.
  #[inline]
  pub fn close(self) {
    drop(self);
  }

  /// Number of active `CloseHandle` clones remaining.
  #[inline]
  pub fn tx_cnt(&self) -> usize {
    self.shared.tx_cnt()
  }
}

impl<F: Flavor> Clone for CloseHandle<F> {
  #[inline]
  fn clone(&self) -> Self {
    self.shared.inc_tx();
    Self {
      shared: Arc::clone(&self.shared),
    }
  }
}

impl<F: Flavor> Drop for CloseHandle<F> {
  fn drop(&mut self) {
    self.shared.dec_tx();
  }
}
