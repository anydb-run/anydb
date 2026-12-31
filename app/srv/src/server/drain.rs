//! Coordinate final writes across service instances sharing a process.
//!
//! Create one ticket per instance before starting the group. All participants
//! must enter shutdown together. A rolling restart must use an independent
//! group or the ordinary single-instance entry point instead.

use core::{
  array,
  sync::atomic::{AtomicU8, Ordering},
  time::Duration,
};

use anydb_net::Shutdown;
use hio_chan::{WaitGroup, WaitGuard};
use hio_exec::timeout;

use super::{builtin_plugin_set, pg};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

const PENDING: u8 = 0;
const SUCCEEDED: u8 = 1;
const FAILED: u8 = 2;

/// One non-cloneable participant in a single drain cycle.
#[must_use = "dropping a ticket before the drain completes fails the group"]
pub struct DrainTicket {
  group: WaitGroup<AtomicU8>,
  pending: Option<WaitGuard<AtomicU8>>,
  budget: Duration,
}

// A waiter or driver can be dropped after another participant has already
// observed success. Only the first terminal decision may release the group.
fn decide(group: &WaitGroup<AtomicU8>, outcome: u8) -> u8 {
  match group
    .data()
    .compare_exchange(PENDING, outcome, Ordering::AcqRel, Ordering::Acquire)
  {
    Ok(_) => {
      if outcome == FAILED {
        // Wake waiters even if a peer never enters shutdown.
        group.set_threshold(usize::MAX);
      }
      outcome
    }
    Err(decision) => decision,
  }
}

impl DrainTicket {
  /// Pre-registers every participant. The budget starts at local completion.
  pub fn group<const N: usize>(budget: Duration) -> [Self; N] {
    let group = WaitGroup::with_data(AtomicU8::new(PENDING));
    array::from_fn(|_| Self {
      group: group.clone(),
      pending: Some(group.guard()),
      budget,
    })
  }

  /// Waits for all local drains before allowing shared backends to stop.
  ///
  /// # Errors
  ///
  /// Returns an error on timeout or if any participant was abandoned.
  pub async fn drained(mut self) -> Result<()> {
    drop(self.pending.take());
    let elapsed = timeout(self.budget, self.group.wait_async()).await.is_err();
    let outcome = if elapsed { FAILED } else { SUCCEEDED };
    if decide(&self.group, outcome) == SUCCEEDED {
      return Ok(());
    }
    let message = if elapsed {
      "service group drain timed out"
    } else {
      "service group drain failed"
    };
    Err(Error::Server(String::from(message)))
  }
}

impl Drop for DrainTicket {
  fn drop(&mut self) {
    if self.group.data().load(Ordering::Acquire) == PENDING {
      decide(&self.group, FAILED);
    }
  }
}

// The PG driver runs in its own task. Cancelling its caller must still signal
// the driver and release other instances waiting on this participant.
struct DriverGuard(Option<(WaitGroup<AtomicU8>, Shutdown)>);

impl Drop for DriverGuard {
  fn drop(&mut self) {
    if let Some((group, stop)) = self.0.take() {
      decide(&group, FAILED);
      stop.trigger();
    }
  }
}

/// Serves a member of a co-located group, retaining the backend during peer drains.
///
/// # Errors
///
/// Returns local service failures unchanged and reports failed or timed-out peers.
pub async fn serve(cfg: DaemonCfg, stop: Shutdown, ticket: DrainTicket) -> Result<()> {
  let mut guard = DriverGuard(Some((ticket.group.clone(), stop.clone())));
  let result = pg::serve_with_plugin_set(cfg, builtin_plugin_set(), stop, Some(ticket)).await;
  if result.is_ok() {
    guard.0 = None;
  }
  result
}
