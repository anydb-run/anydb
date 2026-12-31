//! `anydb_spi_cluster::ConsensusDriver` adapter wrapping [`WitnessNode`].

use std::rc::Rc;

use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr as SpiDriverErr, DriverResult as SpiDriverResult,
  ProposalTicket, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio_exec::Deadline;
use hio_quic_plain::PlainConn;
use hio_rpc::RpcConn;
use hio_sync::Notify;
use hio_trait::UdpDriver;
use quepaxa_io::{ConsensusErr, Slot};

use crate::{
  error::DriverErr,
  net::{ProposeOutcome, WitnessNode},
  store::DurableLog,
};

impl From<DriverErr> for SpiDriverErr {
  fn from(err: DriverErr) -> Self {
    map_driver_err(err)
  }
}

fn map_driver_err(err: DriverErr) -> SpiDriverErr {
  match err {
    DriverErr::Io(msg) => SpiDriverErr::Io(msg),
    DriverErr::Codec(msg) | DriverErr::InvalidState(msg) | DriverErr::Rpc(msg) => {
      SpiDriverErr::Internal(msg)
    }
    DriverErr::CorruptRecord(_) | DriverErr::CorruptSnapshot => SpiDriverErr::TornLog { offset: 0 },
    DriverErr::Consensus(ConsensusErr::Fenced) | DriverErr::Closed => SpiDriverErr::Fenced,
    DriverErr::NoQuorum => SpiDriverErr::NoQuorum,
    DriverErr::Consensus(ConsensusErr::ReconfigInProgress | ConsensusErr::PipelineFull { .. }) => {
      SpiDriverErr::NoQuorum
    }
    DriverErr::Consensus(ConsensusErr::CorruptSnapshot)
    | DriverErr::Consensus(ConsensusErr::SnapshotMetaMismatch { .. }) => {
      SpiDriverErr::TornLog { offset: 0 }
    }
    DriverErr::Consensus(ConsensusErr::UncommittedCompact { .. })
    | DriverErr::Consensus(ConsensusErr::PayloadTooLarge { .. })
    | DriverErr::Consensus(ConsensusErr::StaleSnapshot { .. }) => {
      SpiDriverErr::InvalidInput(err.to_string().into())
    }
    DriverErr::Consensus(other) => SpiDriverErr::Internal(other.to_string().into()),
    DriverErr::NoSnapshot => SpiDriverErr::NotFound("no covering snapshot".into()),
    DriverErr::SnapshotBudgetExceeded => {
      SpiDriverErr::Internal("snapshot chunk exceeds byte budget".into())
    }
  }
}

/// Per-core `!Send` `anydb_spi_cluster::ConsensusDriver` adapter backed by [`WitnessNode`].
pub struct SpiConsensusDriver<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static = PlainConn<D>,
> {
  node: WitnessNode<D, L, C>,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>
  SpiConsensusDriver<D, L, C>
{
  /// Wraps a running [`WitnessNode`] behind the `anydb_spi_cluster::ConsensusDriver` contract.
  pub const fn new(node: WitnessNode<D, L, C>) -> Self {
    Self { node }
  }

  /// Returns the shared notifier signaled whenever new consensus events arrive.
  pub fn event_notify(&self) -> Rc<Notify> {
    self.node.event_notify()
  }

  /// Consumes this adapter and returns the underlying witness node.
  pub fn into_inner(self) -> WitnessNode<D, L, C> {
    self.node
  }

  /// Admits `payload` within `deadline`, returning its [`ProposalTicket`] once persisted.
  pub async fn propose_with_deadline(
    &mut self,
    payload: &[u8],
    deadline: Deadline,
  ) -> SpiDriverResult<ProposalTicket> {
    match self
      .node
      .propose_with_deadline(payload.to_vec(), deadline)
      .await
      .map_err(map_driver_err)?
    {
      ProposeOutcome::Persisted { key, slot } => Ok(ProposalTicket {
        key: SpiValueKey {
          origin: SpiNodeId(key.origin.0),
          incarnation: key.incarnation,
          seq: key.seq,
        },
        slot: SpiSlot(slot.0),
      }),
      ProposeOutcome::AdmissionTimedOut | ProposeOutcome::PersistTimedOut { .. } => {
        Err(SpiDriverErr::NoQuorum)
      }
    }
  }

  /// Compacts witness state through `through` within `deadline`.
  pub async fn compact_through_with_deadline(
    &mut self,
    through: SpiSlot,
    state_byte: &[u8],
    deadline: Deadline,
  ) -> SpiDriverResult<()> {
    let opt = self
      .node
      .compact_through_with_deadline(Slot(through.0), state_byte.to_vec(), deadline)
      .await
      .map_err(map_driver_err)?;
    if opt.is_none() {
      return Err(SpiDriverErr::NoQuorum);
    }
    Ok(())
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> ConsensusDriver
  for SpiConsensusDriver<D, L, C>
{
  async fn propose(&mut self, payload: &[u8]) -> SpiDriverResult<ProposalTicket> {
    let (key, slot) = self
      .node
      .propose(payload.to_vec())
      .await
      .map_err(map_driver_err)?;
    Ok(ProposalTicket {
      key: SpiValueKey {
        origin: SpiNodeId(key.origin.0),
        incarnation: key.incarnation,
        seq: key.seq,
      },
      slot: SpiSlot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.node.drain_events()
  }

  fn committed_slot(&self) -> Option<SpiSlot> {
    self.node.committed_slot().map(|s| SpiSlot(s.0))
  }

  async fn compact_through(&mut self, through: SpiSlot, state_byte: &[u8]) -> SpiDriverResult<()> {
    let _ = self
      .node
      .compact_through(Slot(through.0), state_byte.to_vec())
      .await
      .map_err(map_driver_err)?;
    Ok(())
  }

  fn fence(&mut self) {
    self.node.fence();
  }

  fn is_fenced(&self) -> bool {
    self.node.is_fenced()
  }
}
