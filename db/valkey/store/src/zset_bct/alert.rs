//! Out-of-band observation and deterministic interleaving of post-commit
//! sorted-set tree maintenance.
//!
//! A primary write commits before the tree maintenance runs in its own
//! transaction. A maintenance failure therefore cannot change the command
//! result, but it must still be visible to operators instead of being silently
//! dropped. Alerts are recorded in a bounded per-thread queue and drained
//! through [`ValkeyStore::zset_bct_alert_take`]. The pause seam is a one-shot
//! barrier that lets a test observe the exact window between the primary commit
//! and the maintenance pass.

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  mem,
  task::Poll,
};

use anydb_kv::KvClient;

use crate::ValkeyStore;

/// One drained maintenance alert: key, container version and kind.
type Alert = (Vec<u8>, u64, &'static str);

/// Alert raised when the anchor rows hold malformed records.
pub(super) const ALERT_CORRUPT: &str = "corrupt";
/// Alert raised when maintenance fails for a non-corruption reason.
pub(super) const ALERT_FAILED: &str = "failed";
/// Alert raised when every bounded maintenance attempt lost a conflict.
pub(super) const ALERT_RETRY_EXHAUSTED: &str = "retry_exhausted";
/// Alert raised when the quarantine pass that disables an untrusted tree fails.
pub(super) const ALERT_QUARANTINE_FAILED: &str = "quarantine_failed";

/// Largest number of undrained alerts kept per thread.
const ALERT_MAX: usize = 64;

const PAUSE_OFF: u8 = 0;
const PAUSE_ARMED: u8 = 1;
const PAUSE_WAITING: u8 = 2;
const PAUSE_RELEASED: u8 = 3;

thread_local! {
  static ALERT_LI: RefCell<Vec<Alert>> = const { RefCell::new(Vec::new()) };
  static PAUSE_STATE: Cell<u8> = const { Cell::new(PAUSE_OFF) };
}

/// Records one maintenance alert without touching the command result.
pub(super) fn push_alert(key: &[u8], version: u64, kind: &'static str) {
  ALERT_LI.with(|slot| {
    let mut alert_li = slot.borrow_mut();
    if alert_li.len() >= ALERT_MAX {
      alert_li.remove(0);
    }
    alert_li.push((key.to_vec(), version, kind));
  });
}

/// Waits at the one-shot post-commit pause seam when a test armed it.
///
/// The seam is off in production, so the await completes immediately and adds
/// no scheduling point to the normal path.
pub(super) async fn pause_gate() {
  poll_fn(|cx| match PAUSE_STATE.get() {
    PAUSE_ARMED => {
      PAUSE_STATE.set(PAUSE_WAITING);
      cx.waker().wake_by_ref();
      Poll::Pending
    }
    PAUSE_WAITING => {
      cx.waker().wake_by_ref();
      Poll::Pending
    }
    PAUSE_RELEASED => {
      PAUSE_STATE.set(PAUSE_OFF);
      Poll::Ready(())
    }
    _ => Poll::Ready(()),
  })
  .await;
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Drains the sorted-set maintenance alerts recorded on this thread.
  ///
  /// Each entry is `(key, container version, kind)`. The queue is bounded, so
  /// an unrepaired tree cannot accumulate unbounded diagnostics.
  #[doc(hidden)]
  pub fn zset_bct_alert_take(&self) -> Vec<Alert> {
    ALERT_LI.with(|slot| mem::take(&mut *slot.borrow_mut()))
  }

  /// Arms the one-shot pause before the next post-commit maintenance pass.
  #[doc(hidden)]
  pub fn zset_bct_pause_arm(&self) {
    PAUSE_STATE.set(PAUSE_ARMED);
  }

  /// Whether the armed maintenance pass is currently paused.
  #[doc(hidden)]
  pub fn zset_bct_pause_observed(&self) -> bool {
    PAUSE_STATE.get() == PAUSE_WAITING
  }

  /// Releases an armed or paused maintenance pass.
  #[doc(hidden)]
  pub fn zset_bct_pause_release(&self) {
    PAUSE_STATE.set(PAUSE_RELEASED);
  }
}
