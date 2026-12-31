//! Deterministic in-memory multi-node simulation network for crash and cold-restart tests.

use std::{
  collections::{BTreeMap, VecDeque},
  mem,
};

use anydb_cluster_consensus::{DurableLog, StepOut, WitnessDriver};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot, ValueKey as SpiValueKey};
use anydb_spi_type::NodeId as SpiNodeId;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, Slot, ValueKey};

pub fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

pub struct SimNet<L: DurableLog> {
  pub members: Vec<NodeId>,
  pub nodes: Vec<WitnessDriver<L>>,
  pub queue: VecDeque<Envelope>,
  pub decided: BTreeMap<Slot, (ValueKey, Vec<u8>)>,
  pub max_committed: Vec<u64>,
  pub node0_commits: Vec<ConsensusEvent>,
}

impl<L: DurableLog> SimNet<L> {
  pub fn new(members: Vec<NodeId>, nodes: Vec<WitnessDriver<L>>) -> Self {
    let n = nodes.len();
    Self {
      members,
      nodes,
      queue: VecDeque::new(),
      decided: BTreeMap::new(),
      max_committed: vec![0; n],
      node0_commits: Vec::new(),
    }
  }

  pub fn take_node0_commits(&mut self) -> Vec<ConsensusEvent> {
    mem::take(&mut self.node0_commits)
  }

  pub async fn record_out(&mut self, node_idx: usize, out: StepOut) {
    self.queue.extend(out.outbound);
    for entry in out.commits {
      if node_idx == 0 {
        self
          .node0_commits
          .push(ConsensusEvent::Commit(anydb_spi_cluster::CommittedEntry {
            slot: SpiSlot(entry.slot.0),
            key: SpiValueKey {
              origin: SpiNodeId(entry.key.origin.0),
              incarnation: entry.key.incarnation,
              seq: entry.key.seq,
            },
            payload: entry.payload.clone(),
          }));
      }
      if let Some((prev_key, prev_payload)) = self.decided.get(&entry.slot) {
        assert_eq!(
          prev_key, &entry.key,
          "conflicting value key decided at {:?} on node {}",
          entry.slot, self.members[node_idx].0
        );
        assert_eq!(
          prev_payload, &entry.payload,
          "conflicting payload decided at {:?} on node {}",
          entry.slot, self.members[node_idx].0
        );
      } else {
        self.decided.insert(entry.slot, (entry.key, entry.payload));
      }
    }
    let next = self.nodes[node_idx].next_commit_slot().0;
    assert!(
      next >= self.max_committed[node_idx],
      "committed prefix shrank on node {}: {} < {}",
      self.members[node_idx].0,
      next,
      self.max_committed[node_idx]
    );
    self.max_committed[node_idx] = next;
    for (peer, through) in out.need_snapshots {
      if let Some(peer_idx) = self.members.iter().position(|&m| m == peer)
        && let Some(snap) = self.nodes[peer_idx].last_snapshot().cloned()
        && snap.through_slot >= through
        && let Ok(snap_out) = self.nodes[node_idx].install_snapshot(snap).await
      {
        self.queue.extend(snap_out.outbound);
        let after = self.nodes[node_idx].next_commit_slot().0;
        assert!(after >= self.max_committed[node_idx]);
        self.max_committed[node_idx] = after;
      }
    }
  }

  pub fn node_idx(&self, id: NodeId) -> usize {
    self.members.iter().position(|&m| m == id).unwrap()
  }

  pub async fn drive_until(&mut self, target_commits: u64, max_rounds: usize) -> bool {
    for _ in 0..max_rounds {
      let mut drained = 0usize;
      while let Some(env) = self.queue.pop_front() {
        let idx = self.node_idx(env.to);
        if let Ok(out) = self.nodes[idx].deliver(env).await {
          self.record_out(idx, out).await;
        }
        drained += 1;
        if drained >= 256 {
          break;
        }
      }
      if self
        .nodes
        .iter()
        .all(|n| n.next_commit_slot().0 >= target_commits)
      {
        return true;
      }
      for idx in 0..self.nodes.len() {
        if let Ok(out) = self.nodes[idx].tick().await {
          self.record_out(idx, out).await;
        }
      }
    }
    self
      .nodes
      .iter()
      .all(|n| n.next_commit_slot().0 >= target_commits)
  }
}
