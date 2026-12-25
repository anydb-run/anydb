//! Shared wall clock and auto-pumping consensus driver for cluster integration tests.

use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_spi_cluster::{ConsensusDriver, ConsensusEvent, DriverResult, ProposalTicket, Slot};
use hlc_clock::WallClock;

/// Mutable shared wall clock backed by an `Rc<Cell<u64>>`.
#[derive(Clone)]
pub struct SharedWallClock(pub Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

/// Test consensus driver wrapper that pumps `MemConsensusCluster` on proposals and event drains.
pub struct AutoPumpDriver {
  pub cluster: MemConsensusCluster,
  pub inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}
