//! Cross-core Valkey wake and server-progress mesh rendezvous shared by both topology launchers.
//!
//! One bounded ring per worker core is created before the cores start. Every
//! core publishes its producer handles (queue wake + server progress/pub-sub)
//! into the rings of its siblings and then collects one handle per sibling, so
//! every Valkey listener starts with a complete fan-out regardless of which
//! launcher assembled the topology. The PostgreSQL pinned topology and the
//! standalone module topology call the same helpers here, which is what keeps
//! `RealModuleListener` from silently dropping the mesh when PostgreSQL owns
//! the launch.

use core::time::Duration;

use anydb_net::Shutdown;
use anydb_valkey_server::{ValkeyWakeMesh, ValkeyWakePeer};
use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  rt::PlatWake,
  select,
  time::timeout,
  topo::allowed_cpu_li,
};

use crate::error::{Error, Result};

/// Deadline one worker core waits for its sibling wake peers at startup.
///
/// A healthy rendezvous completes in microseconds. The bound keeps a crashed
/// sibling from parking every other core in the topology forever.
const WAKE_RENDEZVOUS_TIMEOUT: Duration = Duration::from_secs(10);

/// One wake-handle rendezvous ring: sender half and receiver half.
pub type WakePeerPair = (
  MAsyncTx<mpmc::Ring<ValkeyWakePeer>>,
  MAsyncRx<mpmc::Ring<ValkeyWakePeer>>,
);

/// Builds one bounded rendezvous ring per worker core.
///
/// The rings are moved into the per-core closures and cloned per invocation; a
/// shared borrow of a leaked vector would keep them alive past shutdown.
#[must_use]
pub fn ring_li(core_cnt: usize) -> Vec<WakePeerPair> {
  (0..core_cnt)
    .map(|_| mpmc::bounded_async::<ValkeyWakePeer>(core_cnt.max(1)))
    .collect()
}

/// Worker core count the pinned placement actually starts.
///
/// `run_each` pins the CPU set it selects, which can be smaller than the
/// configured count on a restricted container. Both launchers must resolve the
/// same set before the rendezvous, so a ring is never left waiting for a
/// worker that will not start.
///
/// # Errors
///
/// Returns [`Error::Server`] when the topology probe fails.
pub fn placed_core_cnt(requested: usize, pin_cpu_li: &[u16]) -> Result<usize> {
  let allowed_li =
    allowed_cpu_li().map_err(|err| Error::Server(format!("topology probe failed: {err}")))?;
  let placed = if pin_cpu_li.is_empty() {
    allowed_li.len().min(requested)
  } else {
    pin_cpu_li
      .iter()
      .filter(|cpu| allowed_li.iter().any(|info| info.id == **cpu))
      .count()
      .min(requested)
  };
  Ok(placed.max(1))
}

/// Completes the wake mesh of one worker core.
///
/// The core publishes its producer handle into every sibling ring, then waits
/// for one handle per sibling on its own ring. `wake` is the fresh wake handle
/// of the calling core's event loop; the pinned topology reads it from the
/// `run_each` context and the PostgreSQL launcher derives it from the active
/// driver.
///
/// # Errors
///
/// Returns [`Error::Server`] when a ring is misrouted, the rendezvous times
/// out or a shutdown interrupts the wait.
pub async fn resolve_wake_mesh(
  wake: PlatWake,
  core_idx: usize,
  core_cnt: usize,
  ring_li: &[WakePeerPair],
  stop: &Shutdown,
) -> Result<ValkeyWakeMesh> {
  let mesh = ValkeyWakeMesh::new(wake);
  for (idx, (tx, _)) in ring_li.iter().enumerate() {
    if idx != core_idx {
      tx.try_send(mesh.peer())
        .map_err(|_| Error::Server(String::from("valkey wake peer ring is full")))?;
    }
  }
  let my_rx = ring_li
    .get(core_idx)
    .map(|(_, rx)| rx.clone())
    .ok_or_else(|| Error::Server(String::from("valkey wake ring has no slot for this core")))?;
  let mut peer_li = Vec::with_capacity(core_cnt.saturating_sub(1));
  for _ in 0..core_cnt.saturating_sub(1) {
    match select(stop.wait(), timeout(WAKE_RENDEZVOUS_TIMEOUT, my_rx.recv())).await {
      Either::Left(()) => {
        return Err(Error::Server(String::from(
          "valkey wake rendezvous interrupted by shutdown",
        )));
      }
      Either::Right(Err(_)) => {
        return Err(Error::Server(String::from(
          "valkey wake peer rendezvous timed out",
        )));
      }
      Either::Right(Ok(Ok(peer))) => peer_li.push(peer),
      Either::Right(Ok(Err(_))) => {
        return Err(Error::Server(String::from("valkey wake peer ring closed")));
      }
    }
  }
  Ok(mesh.with_peer_li(peer_li))
}
