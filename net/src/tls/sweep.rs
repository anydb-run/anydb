//! Lazy expiry sweep of one SNI certificate store.

use core::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use hio::{
  Either, JoinHandle,
  cert::Clock,
  select, spawn_local,
  sync::mpsc,
  time::{timeout, try_wall_clock_ms},
  try_current_driver,
};

use super::{SniStore, TlsSourceTable};

/// Wall clock backed by the runtime's cached epoch milliseconds.
///
/// The cache refreshes at most once per second and after a blocking reactor
/// park, so a handshake or a sweep decides expiry without a syscall of its own.
/// Outside a driver context no cache exists and the host clock is the only
/// source, so the adapter falls back to it instead of panicking.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct NetClock;

impl Clock for NetClock {
  fn now(&self) -> SystemTime {
    try_wall_clock_ms().map_or_else(
      |_| SystemTime::now(),
      |ms| UNIX_EPOCH + Duration::from_millis(ms),
    )
  }
}

/// Interval between sweep passes while an SNI store holds cached answers.
///
/// A store with nothing cached arms no timer at all, so this cadence only runs
/// after a load and only until the cache empties again.
const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Lazy background sweep of one certificate store.
///
/// The task sleeps without a timer until a certificate load asks for a pass,
/// and unloads itself once the store holds neither certificates nor negative
/// answers. A core whose SNI table is never hit therefore never wakes.
pub(super) enum SweepTask {
  /// No runtime was active when the store was built.
  Idle,
  /// Task waiting for the next lazy pass.
  Armed {
    /// Latch that ends the task when the state is replaced.
    stop: mpsc::Sender<()>,
    /// Detached task handle, released with the sender.
    _join: JoinHandle<()>,
  },
}

impl SweepTask {
  /// Arms the lazy sweep when a runtime is active.
  pub(super) fn arm(store: SniStore, table: &TlsSourceTable) -> Self {
    if try_current_driver().is_none() {
      return Self::Idle;
    }
    let (stop, stop_rx) = mpsc::channel(1);
    let (wake, wake_rx) = mpsc::channel(1);
    table.set_wake(wake);
    let join = spawn_local(sweep_loop(store, wake_rx, stop_rx));
    Self::Armed { stop, _join: join }
  }
}

impl Drop for SweepTask {
  fn drop(&mut self) {
    if let Self::Armed { stop, .. } = self {
      // A full one-slot ring already carries a pending stop, so a rejected
      // token still ends the task at its next wait.
      let _ = stop.try_send(());
    }
  }
}

/// Sweeps a store once per interval after its first load, and idles otherwise.
async fn sweep_loop(
  store: SniStore,
  mut wake_rx: mpsc::Receiver<()>,
  mut stop_rx: mpsc::Receiver<()>,
) {
  loop {
    match select(wake_rx.recv(), stop_rx.recv()).await {
      Either::Left(Some(())) => {}
      // The table or the stop latch disappeared, so no further load can ask
      // for a pass.
      Either::Left(None) | Either::Right(_) => return,
    }
    loop {
      if timeout(SWEEP_INTERVAL, stop_rx.recv()).await.is_ok() {
        return;
      }
      store.sweep().await;
      if store.cert_cnt() == 0 && store.neg_cnt() == 0 {
        // Nothing left to expire: unload the cadence until the next load.
        break;
      }
    }
  }
}
