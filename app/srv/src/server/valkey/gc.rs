//! Background store GC drain of one Valkey worker core.
//!
//! The task shares the listener backend, so it drains the same deferred expiry
//! queue the foreground commands fill instead of keeping a private store map.
//! Scheduling is purely event-driven: while the core is quiet the task parks on
//! a park-only wake tap with no timer armed at all. A real core wake drains the
//! queue once (rate-limited by a wall-clock floor) and then arms exactly one
//! grace deadline, because the store skips every queued version that is still
//! inside its safety window; the deadline re-drain runs when the oldest
//! skipped task must be ready. The deadline drain never re-arms the timer and
//! every round starts with a freshly registered tap, so a stale permit from a
//! park of the previous round can never masquerade as new foreground work and
//! a quiet cluster never wakes for GC alone.

use core::time::Duration;

use anydb_net::Shutdown;
use anydb_valkey_server::ValkeyServer;
use hio::{
  Either, select, spawn_local,
  time::{sleep, wall_clock_us},
};

use crate::server::{hook::WakeTap, scope::ValkeyRuntime};

/// Minimum spacing between two wake-driven store GC drains.
///
/// The floor merely collapses a burst of wakes into one drain; it never keeps
/// an idle core awake because it only applies after a real wake.
const GC_MIN_INTERVAL_US: u64 = 1_000_000;

/// Safety window a queued version may still be inside after a drain.
///
/// Mirrors the store's GC grace (`GC_GRACE_MS` in `db/valkey/store`): a writer
/// that started just before the drop may still add rows to the discarded
/// version, so a version younger than this window is skipped by the drain and
/// becomes reclaimable at most one window after its enqueue. The one deadline
/// this loop arms after a wake covers exactly that edge.
pub(crate) const GC_GRACE_WINDOW: Duration = Duration::from_millis(3_000);

/// Spawns the background store GC drain of every active tenant and database.
pub(super) fn spawn_store_gc(
  runtime: &ValkeyRuntime,
  batch: usize,
  node_id: u64,
  core_id: u32,
  stop: &Shutdown,
) {
  let server = super::build_server(runtime, node_id, core_id);
  let worker_stop = stop.clone();
  spawn_local(gc_until(server, batch, worker_stop));
}

/// Drains the store GC queue until `stop` latches.
pub(super) async fn gc_until(server: ValkeyServer, batch: usize, stop: Shutdown) {
  let mut last_drain_us = 0_u64;
  gc_pace_until(
    async || {
      drain_once(&server, batch, &mut last_drain_us).await;
    },
    &stop,
  )
  .await;
  let _ = server.release_gc_lease().await;
}

/// Paces the background drain rounds shared by the real and the injected drain.
///
/// One round is: park for a real core wake, drain, wait out one grace window,
/// drain again. The loop returns only when `stop` latches. The seam stays an
/// async closure so the pacing contract is testable without a storage cluster.
#[doc(hidden)]
pub async fn gc_pace_until(mut drain: impl AsyncFnMut(), stop: &Shutdown) {
  loop {
    // A freshly registered tap has no stale permit, so only a park of this
    // round can end the wait; an idle cluster parks here forever.
    let tap = WakeTap::register();
    if let Either::Left(()) = select(stop.wait(), tap.wait()).await {
      return;
    }
    drain().await;
    // One grace deadline after a wake-driven drain: versions inside the
    // store's safety window become reclaimable within it, so a burst that
    // goes quiet right after enqueueing work never stalls the queue.
    if let Either::Left(()) = select(stop.wait(), sleep(GC_GRACE_WINDOW)).await {
      return;
    }
    drain().await;
  }
}

/// Runs one bounded drain pass, rate-limited by the wall-clock floor.
async fn drain_once(server: &ValkeyServer, batch: usize, last_drain_us: &mut u64) {
  let now_us = wall_clock_us();
  if *last_drain_us != 0 && now_us.saturating_sub(*last_drain_us) < GC_MIN_INTERVAL_US {
    return;
  }
  *last_drain_us = now_us;
  let _ = server.sync_local_read_barrier().await;
  let failed = server.drain_all_gc(batch).await;
  if failed > 0 {
    log::warn!("valkey store GC failed for {failed} tenant/database pairs");
  }
}
