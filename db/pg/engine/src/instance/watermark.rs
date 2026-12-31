//! Node watermark board owned by one engine core.
//!
//! The registered core client, the active snapshot registrations and the
//! standalone lease/generation cache used to live in `thread_local!` tables
//! keyed by the engine pointer. A recycled heap address could then leak one
//! engine's snapshot watermark or cached lease into another engine, and entries
//! outlived the engine that created them. The board is owned by
//! [`EngineCtx`](crate::engine::EngineCtx) instead, so every entry drops with
//! its engine.

use core::cell::{Cell, RefCell};

use anydb_catalog::NodeLease;

use super::infra::{CoreClient, CoreSnapshotState};

/// Snapshot registration slot reserved for active keyspace safe-point barriers.
const SAFE_POINT_BARRIER_REG_ID: u64 = 1_u64 << 62;

/// Per-engine node watermark board.
pub(crate) struct NodeWatermarkBoard {
  /// Registered core client, when this core joined a node topology.
  client: RefCell<Option<CoreClient>>,
  /// Active snapshot registrations of this core, created on first use.
  snapshots: RefCell<Option<CoreSnapshotState>>,
  /// Cached incarnation generation of a standalone core without topology.
  standalone_gen: Cell<Option<u64>>,
  /// Cached committed lease of a standalone core without topology.
  standalone_lease: Cell<Option<NodeLease>>,
  /// Monotonic sequence of snapshot registration ids.
  snapshot_seq: Cell<u64>,
}

impl Default for NodeWatermarkBoard {
  fn default() -> Self {
    Self {
      client: RefCell::new(None),
      snapshots: RefCell::new(None),
      standalone_gen: Cell::new(None),
      standalone_lease: Cell::new(None),
      snapshot_seq: Cell::new(1),
    }
  }
}

impl NodeWatermarkBoard {
  /// Whether a core client registered this engine with a node topology.
  pub(crate) fn has_client(&self) -> bool {
    self.client.borrow().is_some()
  }

  /// Installs the core client of this engine.
  pub(crate) fn insert_client(&self, client: CoreClient) {
    *self.client.borrow_mut() = Some(client);
  }

  /// Mutably borrows the registered core client, when present.
  pub(crate) fn with_client_mut<R>(&self, f: impl FnOnce(Option<&mut CoreClient>) -> R) -> R {
    let mut slot = self.client.borrow_mut();
    f(slot.as_mut())
  }

  /// Unregisters the core client and drops every entry that belonged to it.
  pub(crate) fn drop_client(&self) {
    let removed = self.client.borrow_mut().take();
    if let Some(CoreClient::Worker(mut worker)) = removed {
      worker.pending_exit = true;
      worker.flush_pending();
    }
    *self.snapshots.borrow_mut() = None;
    self.standalone_gen.set(None);
    self.standalone_lease.set(None);
  }

  /// Records this core's latest applied control watermark.
  pub(crate) fn report_applied(&self, ts: u64) {
    if let Some(client) = self.client.borrow_mut().as_mut() {
      client.set_applied(ts);
    }
  }

  /// Cached incarnation generation of a standalone core, when stored.
  pub(crate) fn standalone_generation(&self) -> Option<u64> {
    self.standalone_gen.get()
  }

  /// Stores and returns the reconciled incarnation generation of a standalone
  /// core without a topology.
  pub(crate) fn store_standalone_generation(&self, bumped: u64) -> u64 {
    let next = self
      .standalone_gen
      .get()
      .map_or(bumped, |cur| cur.max(bumped));
    self.standalone_gen.set(Some(next));
    next
  }

  /// Allocates a snapshot registration id disjoint from 32-bit backend pids.
  pub(crate) fn next_reg_id(&self, core_id: u64) -> u64 {
    let seq = self.snapshot_seq.get();
    self.snapshot_seq.set(seq.saturating_add(1));
    (1_u64 << 63) | ((core_id & 0x7fff) << 48) | (seq & 0x0000_ffff_ffff_ffff)
  }

  /// Registers one active snapshot of this core.
  pub(crate) fn register_snapshot(&self, reg_id: u64, start_ts: u64) {
    let min_ts = {
      let mut slot = self.snapshots.borrow_mut();
      let state = slot.get_or_insert_with(|| CoreSnapshotState::new(false));
      state.insert(reg_id, start_ts)
    };
    self.notify_snapshot_min(min_ts);
  }

  /// Releases one snapshot registration of this core.
  pub(crate) fn release_snapshot(&self, reg_id: u64) {
    let min_ts = {
      let mut slot = self.snapshots.borrow_mut();
      let Some(state) = slot.as_mut() else {
        return;
      };
      let Some(min_ts) = state.remove(reg_id) else {
        return;
      };
      if state.is_empty() && !state.bound {
        *slot = None;
      }
      min_ts
    };
    self.notify_snapshot_min(min_ts);
  }

  /// Oldest active snapshot registered for this engine.
  pub(crate) fn oldest_snapshot_ts(&self) -> Option<u64> {
    let client_oldest = {
      let mut slot = self.client.borrow_mut();
      match slot.as_mut() {
        Some(CoreClient::Infra(infra)) => Some(infra.coord.borrow().oldest_snapshot_ts()),
        Some(CoreClient::Worker(worker)) => {
          worker.drain_summary();
          let summary_oldest = worker
            .last_summary
            .map_or(0, |summary| summary.oldest_snapshot_ts);
          Some(min_nonzero(summary_oldest, worker.local_snapshot_min))
        }
        Some(CoreClient::Local(local)) => {
          Some((local.local_snapshot_min != 0).then_some(local.local_snapshot_min))
        }
        None => None,
      }
    };
    if let Some(oldest) = client_oldest {
      return oldest;
    }
    self
      .snapshots
      .borrow()
      .as_ref()
      .and_then(CoreSnapshotState::min_ts_opt)
  }

  /// Oldest applied control watermark reported by the registered client.
  pub(crate) fn local_node_min(&self) -> Option<u64> {
    let mut slot = self.client.borrow_mut();
    match slot.as_mut()? {
      CoreClient::Worker(worker) => {
        worker.drain_summary();
        Some(worker.last_summary.map_or(0, |summary| summary.min1))
      }
      CoreClient::Infra(infra) => Some(
        infra
          .coord
          .borrow()
          .summary()
          .map_or(0, |summary| summary.min1),
      ),
      CoreClient::Local(local) => Some(local.last_applied),
    }
  }

  /// Local node watermark including one pending commit timestamp.
  pub(crate) fn local_node_min_with_commit(&self, commit_ts: Option<u64>) -> Option<u64> {
    let mut slot = self.client.borrow_mut();
    let Some(client) = slot.as_mut() else {
      return commit_ts;
    };
    match client {
      CoreClient::Worker(worker) => {
        worker.drain_summary();
        Some(worker.last_summary.map_or(0, |summary| {
          summary.min_with_commit(worker.core_idx, worker.last_applied, commit_ts)
        }))
      }
      CoreClient::Infra(infra) => Some(infra.coord.borrow().summary().map_or(0, |summary| {
        summary.min_with_commit(0, infra.last_applied, commit_ts)
      })),
      CoreClient::Local(local) => {
        Some(commit_ts.map_or(local.last_applied, |floor| local.last_applied.max(floor)))
      }
    }
  }

  /// Binds the snapshot slot to a live client and returns its snapshot minimum.
  pub(crate) fn bind_slot(&self) -> u64 {
    let mut slot = self.snapshots.borrow_mut();
    let state = slot.get_or_insert_with(|| CoreSnapshotState::new(true));
    state.bound = true;
    state.min_ts()
  }

  /// Cached committed node lease and incarnation generation of this core.
  pub(crate) fn cached_lease(&self) -> Option<(NodeLease, u64)> {
    if let Some(result) = self.client_lease_hit() {
      return result;
    }
    let lease = self.standalone_lease.get()?;
    let generation = self.standalone_gen.get()?;
    Some((lease, generation))
  }

  /// Cached lease resolved from the registered client.
  ///
  /// `None` delegates to the standalone cache, keeping the lookup order the
  /// pointer-keyed tables had before they moved onto the engine.
  fn client_lease_hit(&self) -> Option<Option<(NodeLease, u64)>> {
    let mut slot = self.client.borrow_mut();
    let client = slot.as_mut()?;
    Some(match client {
      CoreClient::Worker(worker) => {
        if worker.report_tx.is_closed() {
          return Some(None);
        }
        worker.drain_summary();
        let lease = worker.last_lease?;
        let generation = worker.last_summary.and_then(|summary| summary.generation)?;
        Some((lease, generation))
      }
      CoreClient::Infra(infra) => {
        let lease = infra.last_lease?;
        let generation = infra.coord.borrow().generation()?;
        Some((lease, generation))
      }
      CoreClient::Local(local) => {
        let lease = local.last_lease?;
        let generation = local.generation?;
        Some((lease, generation))
      }
    })
  }

  /// Updates the cached committed node lease of this core.
  pub(crate) fn store_lease(&self, lease: Option<NodeLease>) {
    let mut slot = self.client.borrow_mut();
    match slot.as_mut() {
      Some(CoreClient::Worker(worker)) => worker.last_lease = lease,
      Some(CoreClient::Infra(infra)) => infra.last_lease = lease,
      Some(CoreClient::Local(local)) => local.last_lease = lease,
      None => self.standalone_lease.set(lease),
    }
  }

  /// Applies one safe-point barrier floor change of this core.
  pub(crate) fn set_safe_point_floor(&self, floor: Option<u64>) {
    match floor {
      Some(ts) if ts != 0 => self.register_snapshot(SAFE_POINT_BARRIER_REG_ID, ts),
      _ => self.release_snapshot(SAFE_POINT_BARRIER_REG_ID),
    }
  }

  /// Reports the new snapshot minimum to the registered client.
  fn notify_snapshot_min(&self, min_ts: u64) {
    if let Some(client) = self.client.borrow_mut().as_mut() {
      client.set_snapshot_min(min_ts);
    }
  }
}

/// Minimum of two snapshot timestamps, ignoring the `0` "no snapshot" marker.
#[inline]
fn min_nonzero(left: u64, right: u64) -> Option<u64> {
  match (left != 0, right != 0) {
    (true, true) => Some(left.min(right)),
    (true, false) => Some(left),
    (false, true) => Some(right),
    (false, false) => None,
  }
}
