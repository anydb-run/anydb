//! Per-core consensus driver contract and traffic-class message descriptors.

use core::future::Future;

use anydb_spi_type::{Epoch, NodeId};

use crate::error::DriverResult;

/// Scheduling class separating control, consensus, and bulk replication traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrafficClass {
  /// Membership, lease, and fencing control traffic.
  Control,
  /// Latency-sensitive consensus replication and vote traffic.
  Consensus,
  /// Throughput-oriented snapshot transfer and catch-up traffic.
  Bulk,
}

/// Outbound protocol message emitted after required durable persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundMsg {
  /// Destination cluster node.
  pub to: NodeId,
  /// Traffic isolation class for transport scheduling.
  pub class: TrafficClass,
  /// Fencing epoch stamped when this message was emitted.
  pub epoch: Epoch,
  /// Opaque encoded protocol payload.
  pub payload: Vec<u8>,
}

/// Outcome of a locally accepted consensus proposal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProposalRes {
  /// Assigned monotonic log index for the proposed payload.
  pub index: u64,
  /// Fencing epoch under which the proposal was persisted.
  pub epoch: Epoch,
  /// Outbound replication messages released after local durable persist.
  pub msg_li: Vec<OutboundMsg>,
}

/// Per-core `!Send` consensus state machine driver.
pub trait ConsensusDriver {
  /// Proposes a payload, persisting durably before returning outbound messages.
  fn propose(&mut self, payload: &[u8]) -> impl Future<Output = DriverResult<ProposalRes>>;

  /// Processes an inbound peer message and returns any outbound responses.
  fn step(
    &mut self,
    from: NodeId,
    epoch: Epoch,
    payload: &[u8],
  ) -> impl Future<Output = DriverResult<Vec<OutboundMsg>>>;

  /// Transitions the driver into fail-stop fenced mode.
  fn fence(&mut self);

  /// Returns `true` when the driver has been fenced.
  fn is_fenced(&self) -> bool;

  /// Steps down from leadership and advances the local fencing epoch.
  fn step_down(&mut self, next_epoch: Epoch);

  /// Returns the latest measured quorum round-trip latency in microseconds.
  fn quorum_rtt_us(&self) -> Option<u32>;

  /// Returns the highest committed log index.
  fn commit_index(&self) -> u64;

  /// Returns the current monotonic fencing epoch.
  fn epoch(&self) -> Epoch;
}
