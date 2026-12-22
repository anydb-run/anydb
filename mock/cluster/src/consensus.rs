//! Deterministic per-core consensus driver double with partition, fencing, and crash injection.

use anydb_spi_cluster::{
  ConsensusDriver, DriverErr, DriverResult, DurableLog, LogFrame, OutboundMsg, ProposalRes,
  TrafficClass,
};
use anydb_spi_type::{Epoch, NodeId};
use ihash::{HashSet, HashSetExt};

use crate::log::{CrashPoint, CrashableMemLog, frame_checksum};

/// Deterministic in-memory [`ConsensusDriver`] backed by [`CrashableMemLog`].
pub struct MemConsensusDriver {
  self_node: NodeId,
  peer_li: Vec<NodeId>,
  epoch: Epoch,
  is_leader: bool,
  leader_hint: Option<NodeId>,
  fenced: bool,
  next_index: u64,
  commit_index: u64,
  quorum_rtt_us: Option<u32>,
  partition_set: HashSet<NodeId>,
  log: CrashableMemLog,
}

impl MemConsensusDriver {
  /// Constructs a consensus driver for `self_node` with peers `peer_li`.
  pub fn new(
    self_node: NodeId,
    peer_li: Vec<NodeId>,
    epoch: Epoch,
    is_leader: bool,
    log: CrashableMemLog,
  ) -> Self {
    Self {
      self_node,
      peer_li,
      epoch,
      is_leader,
      leader_hint: if is_leader { Some(self_node) } else { None },
      fenced: false,
      next_index: 1,
      commit_index: 0,
      quorum_rtt_us: None,
      partition_set: HashSet::new(),
      log,
    }
  }

  /// Borrows the backing durable log for inspection.
  pub const fn log(&self) -> &CrashableMemLog {
    &self.log
  }

  /// Mutably borrows the backing durable log for fault injection.
  pub const fn log_mut(&mut self) -> &mut CrashableMemLog {
    &mut self.log
  }

  /// Arms a single-shot crash point on the underlying durable log.
  pub fn arm_crash(&mut self, point: CrashPoint) {
    self.log.arm_crash(point);
  }

  /// Isolates `node` from outbound and inbound traffic.
  pub fn partition_node(&mut self, node: NodeId) {
    self.partition_set.insert(node);
  }

  /// Restores connectivity with `node`.
  pub fn heal_partition(&mut self, node: NodeId) {
    self.partition_set.remove(&node);
  }

  /// Returns `true` if `node` is currently partitioned.
  pub fn is_partitioned(&self, node: NodeId) -> bool {
    self.partition_set.contains(&node)
  }

  /// Updates leadership status and optional leader hint.
  pub fn set_leader(&mut self, is_leader: bool, hint: Option<NodeId>) {
    self.is_leader = is_leader;
    self.leader_hint = if is_leader {
      Some(self.self_node)
    } else {
      hint
    };
  }

  /// Returns whether this node currently acts as leader.
  pub const fn is_leader(&self) -> bool {
    self.is_leader
  }

  /// Sets the simulated quorum round-trip latency in microseconds.
  pub fn set_quorum_rtt_us(&mut self, rtt_us: Option<u32>) {
    self.quorum_rtt_us = rtt_us;
  }

  /// Restores index counters and epoch from the underlying durable log.
  pub async fn recover(&mut self) -> DriverResult<usize> {
    let snap = self.log.load().await?;
    self.epoch = Epoch(self.epoch.0.max(snap.epoch.0));
    let mut last_idx = snap.checkpoint_index;
    for frame in &snap.frame_li {
      if frame.index > last_idx {
        last_idx = frame.index;
      }
    }
    self.commit_index = last_idx;
    self.next_index = last_idx.saturating_add(1);
    Ok(snap.frame_li.len())
  }

  fn check_quorum(&self) -> DriverResult<()> {
    let total = self.peer_li.len() + 1;
    let quorum = total / 2 + 1;
    let reachable_peer = self
      .peer_li
      .iter()
      .filter(|peer| !self.partition_set.contains(*peer))
      .count();
    if reachable_peer + 1 >= quorum {
      return Ok(());
    }
    if let Some(&blocked) = self
      .peer_li
      .iter()
      .find(|peer| self.partition_set.contains(*peer))
    {
      return Err(DriverErr::Partitioned(blocked));
    }
    Err(DriverErr::Partitioned(self.self_node))
  }
}

impl ConsensusDriver for MemConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalRes> {
    if self.fenced {
      return Err(DriverErr::Fenced);
    }
    if !self.is_leader {
      return Err(DriverErr::NotLeader {
        hint: self.leader_hint,
      });
    }
    self.check_quorum()?;

    let index = self.next_index;
    let epoch = self.epoch;
    let frame = LogFrame {
      index,
      epoch,
      payload: payload.to_vec(),
      checksum: frame_checksum(index, epoch, payload),
    };

    // QuePaxa persist-before-send invariant: durable append must succeed before
    // any outbound replication message is constructed or released.
    self.log.append_batch(&[frame]).await?;

    self.next_index = index.saturating_add(1);
    self.commit_index = index;
    let msg_li = self
      .peer_li
      .iter()
      .copied()
      .filter(|peer| !self.partition_set.contains(peer))
      .map(|to| OutboundMsg {
        to,
        class: TrafficClass::Consensus,
        epoch,
        payload: payload.to_vec(),
      })
      .collect();

    Ok(ProposalRes {
      index,
      epoch,
      msg_li,
    })
  }

  async fn step(
    &mut self,
    from: NodeId,
    epoch: Epoch,
    payload: &[u8],
  ) -> DriverResult<Vec<OutboundMsg>> {
    if self.fenced {
      return Err(DriverErr::Fenced);
    }
    if self.partition_set.contains(&from) {
      return Err(DriverErr::Partitioned(from));
    }
    if epoch < self.epoch {
      return Err(DriverErr::StaleEpoch {
        expected: self.epoch,
        actual: epoch,
      });
    }
    if epoch > self.epoch {
      self.log.sync_epoch(epoch).await?;
      self.step_down(epoch);
      self.leader_hint = Some(from);
    }
    let class = if payload.starts_with(b"ctrl:") {
      TrafficClass::Control
    } else if payload.starts_with(b"bulk:") {
      TrafficClass::Bulk
    } else {
      TrafficClass::Consensus
    };
    Ok(vec![OutboundMsg {
      to: from,
      class,
      epoch: self.epoch,
      payload: payload.to_vec(),
    }])
  }

  fn fence(&mut self) {
    self.fenced = true;
    self.is_leader = false;
  }

  fn is_fenced(&self) -> bool {
    self.fenced
  }

  fn step_down(&mut self, next_epoch: Epoch) {
    self.is_leader = false;
    self.epoch = Epoch(self.epoch.0.max(next_epoch.0));
  }

  fn quorum_rtt_us(&self) -> Option<u32> {
    self.quorum_rtt_us
  }

  fn commit_index(&self) -> u64 {
    self.commit_index
  }

  fn epoch(&self) -> Epoch {
    self.epoch
  }
}
