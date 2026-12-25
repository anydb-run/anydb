//! Deterministic multi-node consensus state-machine double with partitions, contention, and snapshots.

use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason,
  ProposalTicket, Slot, ValueKey,
};
use anydb_spi_type::NodeId;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

type CatchUpEntry = (Slot, ValueKey, Vec<u8>);

#[derive(Clone)]
struct PendingProposal {
  key: ValueKey,
  payload: Vec<u8>,
}

struct NodeState {
  fenced: bool,
  persist_fail_armed: bool,
  next_seq: u64,
  next_open_slot: u64,
  committed_slot: Option<Slot>,
  snap_through: Option<Slot>,
  snap_state: Vec<u8>,
  pending: BTreeMap<Slot, PendingProposal>,
  decided: BTreeMap<Slot, (ValueKey, Vec<u8>)>,
  events: VecDeque<ConsensusEvent>,
}

impl NodeState {
  fn new() -> Self {
    Self {
      fenced: false,
      persist_fail_armed: false,
      next_seq: 1,
      next_open_slot: 0,
      committed_slot: None,
      snap_through: None,
      snap_state: Vec::new(),
      pending: BTreeMap::new(),
      decided: BTreeMap::new(),
      events: VecDeque::new(),
    }
  }

  fn next_commit_idx(&self) -> u64 {
    self.committed_slot.map_or(0, |s| s.0.saturating_add(1))
  }

  fn fence_inner(&mut self) {
    if self.fenced {
      return;
    }
    self.fenced = true;
    let pending: Vec<(Slot, PendingProposal)> =
      self.pending.iter().map(|(&s, p)| (s, p.clone())).collect();
    self.pending.clear();
    for (slot, prop) in pending {
      self.events.push_back(ConsensusEvent::ProposalDropped {
        key: prop.key,
        slot: Some(slot),
        reason: DropReason::Fenced,
      });
    }
  }

  fn advance_commits(&mut self) {
    let mut next = self.next_commit_idx();
    while let Some((key, payload)) = self.decided.get(&Slot(next)).cloned() {
      let slot = Slot(next);
      self.committed_slot = Some(slot);
      self
        .events
        .push_back(ConsensusEvent::Commit(CommittedEntry {
          slot,
          key,
          payload,
        }));
      next = next.saturating_add(1);
    }
  }

  fn apply_decision(&mut self, slot: Slot, key: ValueKey, payload: Vec<u8>) {
    if let Some(pending) = self.pending.remove(&slot)
      && pending.key != key
    {
      self.events.push_back(ConsensusEvent::ProposalDropped {
        key: pending.key,
        slot: Some(slot),
        reason: DropReason::Preempted,
      });
    }
    if slot.0 >= self.next_open_slot {
      self.next_open_slot = slot.0.saturating_add(1);
    }
    if self.snap_through.is_some_and(|s| slot <= s) {
      return;
    }
    self.decided.entry(slot).or_insert((key, payload));
    self.advance_commits();
  }

  fn install_snapshot(&mut self, through: Slot, state_byte: Vec<u8>) {
    if self.snap_through.is_some_and(|s| through <= s) {
      return;
    }
    self.snap_through = Some(through);
    self.snap_state = state_byte.clone();
    if self.committed_slot.is_none_or(|c| through > c) {
      self.committed_slot = Some(through);
    }
    if through.0 >= self.next_open_slot {
      self.next_open_slot = through.0.saturating_add(1);
    }
    if let Some(next_slot) = through.0.checked_add(1) {
      self.decided = self.decided.split_off(&Slot(next_slot));
    } else {
      self.decided.clear();
    }
    let dropped: Vec<(Slot, PendingProposal)> = self
      .pending
      .iter()
      .filter(|&(&s, _)| s <= through)
      .map(|(&s, p)| (s, p.clone()))
      .collect();
    self.pending.retain(|&s, _| s > through);
    for (slot, prop) in dropped {
      self.events.push_back(ConsensusEvent::ProposalDropped {
        key: prop.key,
        slot: Some(slot),
        reason: DropReason::SnapshotCovered,
      });
    }
    self.events.push_back(ConsensusEvent::Snapshot {
      through,
      state_byte,
    });
    self.advance_commits();
  }
}

struct ClusterHub {
  member_li: Vec<NodeId>,
  nodes: HashMap<NodeId, NodeState>,
  blocked_links: HashSet<(NodeId, NodeId)>,
}

impl ClusterHub {
  fn quorum(&self) -> usize {
    self.member_li.len() / 2 + 1
  }

  fn is_reachable(&self, a: NodeId, b: NodeId) -> bool {
    !self.blocked_links.contains(&(a, b)) && !self.blocked_links.contains(&(b, a))
  }

  fn reachable_group(&self, origin: NodeId) -> Vec<NodeId> {
    let mut group = Vec::new();
    let Some(origin_st) = self.nodes.get(&origin) else {
      return group;
    };
    if origin_st.fenced {
      return group;
    }
    for &peer in &self.member_li {
      if let Some(st) = self.nodes.get(&peer)
        && !st.fenced
        && self.is_reachable(origin, peer)
      {
        group.push(peer);
      }
    }
    group
  }

  fn pump(&mut self) {
    let quorum = self.quorum();
    let member_li = self.member_li.clone();

    // 1. Resolve undecided slots where a non-fenced proposer reaches a majority quorum.
    let mut candidate_slots: Vec<Slot> = self
      .nodes
      .values()
      .filter(|n| !n.fenced)
      .flat_map(|n| n.pending.keys().copied())
      .collect();
    candidate_slots.sort_unstable();
    candidate_slots.dedup();

    for slot in candidate_slots {
      for &origin in &member_li {
        let group = self.reachable_group(origin);
        if group.len() < quorum {
          continue;
        }
        // Check if all reachable members are mutually connected as a healthy quorum.
        let mut contenders: Vec<(ValueKey, Vec<u8>)> = Vec::new();
        for &m in &group {
          if let Some(st) = self.nodes.get(&m) {
            if let Some((k, p)) = st.decided.get(&slot) {
              contenders.push((*k, p.clone()));
            } else if let Some(prop) = st.pending.get(&slot) {
              contenders.push((prop.key, prop.payload.clone()));
            }
          }
        }
        if contenders.is_empty() {
          continue;
        }
        // Existing decided entry in quorum takes precedence; otherwise lowest ValueKey wins.
        let decided_in_quorum = group.iter().find_map(|m| {
          self
            .nodes
            .get(m)
            .and_then(|st| st.decided.get(&slot))
            .cloned()
        });
        let (win_key, win_payload) = match decided_in_quorum {
          Some(existing) => existing,
          None => {
            contenders.sort_unstable_by_key(|(k, _)| *k);
            contenders[0].clone()
          }
        };
        for &m in &group {
          if let Some(st) = self.nodes.get_mut(&m) {
            st.apply_decision(slot, win_key, win_payload.clone());
          }
        }
      }
    }

    // 2. Propagate snapshots and committed entries between mutually reachable non-fenced nodes.
    for &dst in &member_li {
      let group = self.reachable_group(dst);
      let Some(dst_next) = self.nodes.get(&dst).map(NodeState::next_commit_idx) else {
        continue;
      };
      // Find the peer with the highest snapshot or decided log.
      let best_snap = group
        .iter()
        .filter(|&&p| p != dst)
        .filter_map(|&p| {
          self.nodes.get(&p).and_then(|st| {
            st.snap_through
              .filter(|&s| s.0 >= dst_next)
              .map(|s| (s, st.snap_state.clone()))
          })
        })
        .max_by_key(|(s, _)| *s);
      if let Some((through, state_byte)) = best_snap
        && let Some(dst_st) = self.nodes.get_mut(&dst)
      {
        dst_st.install_snapshot(through, state_byte);
      }

      let after_snap_next = self
        .nodes
        .get(&dst)
        .map_or(dst_next, NodeState::next_commit_idx);
      let mut entries: Vec<CatchUpEntry> = Vec::new();
      for &src in &group {
        if src == dst {
          continue;
        }
        if let Some(src_st) = self.nodes.get(&src) {
          for (&s, (k, p)) in src_st.decided.range(Slot(after_snap_next)..) {
            if !entries.iter().any(|(es, ..)| *es == s) {
              entries.push((s, *k, p.clone()));
            }
          }
        }
      }
      entries.sort_unstable_by_key(|(s, ..)| *s);
      if let Some(dst_st) = self.nodes.get_mut(&dst) {
        for (s, k, p) in entries {
          dst_st.apply_decision(s, k, p);
        }
      }
    }
  }
}

/// Deterministic multi-node mock QuePaxa cluster coordinating [`MemConsensusDriver`] handles.
#[derive(Clone)]
pub struct MemConsensusCluster {
  hub: Rc<RefCell<ClusterHub>>,
}

impl MemConsensusCluster {
  /// Constructs a cluster for `member_li` (deduplicated and sorted).
  pub fn new(member_li: &[NodeId]) -> Self {
    let mut sorted = member_li.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut nodes = HashMap::with_capacity(sorted.len());
    for &id in &sorted {
      nodes.insert(id, NodeState::new());
    }
    Self {
      hub: Rc::new(RefCell::new(ClusterHub {
        member_li: sorted,
        nodes,
        blocked_links: HashSet::new(),
      })),
    }
  }

  /// Returns a per-node [`ConsensusDriver`] handle for `id`, if present.
  pub fn driver(&self, id: NodeId) -> Option<MemConsensusDriver> {
    let has = self.hub.borrow().nodes.contains_key(&id);
    has.then(|| MemConsensusDriver {
      id,
      hub: Rc::clone(&self.hub),
    })
  }

  /// Injects a symmetric network partition between `group_a` and `group_b`.
  pub fn isolate(&self, group_a: &[NodeId], group_b: &[NodeId]) {
    let mut hub = self.hub.borrow_mut();
    for &a in group_a {
      for &b in group_b {
        hub.blocked_links.insert((a, b));
        hub.blocked_links.insert((b, a));
      }
    }
  }

  /// Heals all injected network partitions.
  pub fn heal(&self) {
    self.hub.borrow_mut().blocked_links.clear();
  }

  /// Advances quorum decisions, catch-up, and snapshot transfers across reachable nodes.
  pub fn pump(&self) {
    self.hub.borrow_mut().pump();
  }

  /// Arms a one-shot persistence failure on `node` causing the next persist to fail and fence.
  pub fn arm_persist_fail(&self, node: NodeId) {
    if let Some(st) = self.hub.borrow_mut().nodes.get_mut(&node) {
      st.persist_fail_armed = true;
    }
  }

  /// Simulates a crash-restart of `node` from its durable state (`decided`, `snap_through`, `committed_slot`).
  pub fn restart_node(&self, node: NodeId) {
    let mut hub = self.hub.borrow_mut();
    if let Some(st) = hub.nodes.get_mut(&node) {
      st.fenced = false;
      st.persist_fail_armed = false;
      st.pending.clear();
      st.events.clear();
      let min_open = st.committed_slot.map_or(0, |s| s.0.saturating_add(1)).max(
        st.decided
          .keys()
          .last()
          .map_or(0, |s| s.0.saturating_add(1)),
      );
      st.next_open_slot = min_open;
    }
  }

  /// Validates and delivers a framed envelope payload, returning an error with zero state mutation if invalid.
  pub fn deliver_raw(&self, target: NodeId, sender: NodeId, bytes: &[u8]) -> DriverResult<()> {
    let mut hub = self.hub.borrow_mut();
    if !hub.member_li.contains(&sender) || sender == target {
      return Err(DriverErr::InvalidInput("unknown or self sender".into()));
    }
    if !hub.is_reachable(sender, target) {
      return Err(DriverErr::Partitioned(sender));
    }
    let st = hub
      .nodes
      .get_mut(&target)
      .ok_or_else(|| DriverErr::NotFound("target node not found".into()))?;
    if st.fenced {
      return Err(DriverErr::Fenced);
    }
    // Require a minimum valid envelope prefix (`QPXM` + 8-byte sender id).
    if bytes.len() < 12 || &bytes[0..4] != b"QPXM" {
      return Err(DriverErr::InvalidInput(
        "malformed consensus envelope".into(),
      ));
    }
    let claimed_sender = NodeId(u64::from_le_bytes([
      bytes[4], bytes[5], bytes[6], bytes[7], bytes[8], bytes[9], bytes[10], bytes[11],
    ]));
    if claimed_sender != sender {
      return Err(DriverErr::InvalidInput("envelope sender mismatch".into()));
    }
    Ok(())
  }
}

/// Per-node [`ConsensusDriver`] handle backed by a [`MemConsensusCluster`].
#[derive(Clone)]
pub struct MemConsensusDriver {
  id: NodeId,
  hub: Rc<RefCell<ClusterHub>>,
}

impl MemConsensusDriver {
  /// Constructs a standalone single-node [`MemConsensusDriver`] for local conformance checks.
  pub fn single(id: NodeId) -> Self {
    let cluster = MemConsensusCluster::new(&[id]);
    Self {
      id,
      hub: cluster.hub,
    }
  }

  /// Returns this node's identifier.
  pub const fn node_id(&self) -> NodeId {
    self.id
  }

  /// Arms a one-shot persistence failure on this node.
  pub fn arm_persist_fail(&self) {
    if let Some(st) = self.hub.borrow_mut().nodes.get_mut(&self.id) {
      st.persist_fail_armed = true;
    }
  }

  /// Validates and delivers a raw envelope to this node without mutating state on failure.
  pub fn deliver_raw(&self, sender: NodeId, bytes: &[u8]) -> DriverResult<()> {
    let cluster = MemConsensusCluster {
      hub: Rc::clone(&self.hub),
    };
    cluster.deliver_raw(self.id, sender, bytes)
  }
}

impl ConsensusDriver for MemConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let mut hub = self.hub.borrow_mut();
    let st = hub
      .nodes
      .get_mut(&self.id)
      .ok_or_else(|| DriverErr::NotFound("node not found".into()))?;
    if st.fenced {
      return Err(DriverErr::Fenced);
    }
    if st.persist_fail_armed {
      st.persist_fail_armed = false;
      st.fence_inner();
      return Err(DriverErr::Io("simulated durable persist failure".into()));
    }
    let seq = st.next_seq;
    st.next_seq = st.next_seq.saturating_add(1);
    let slot = Slot(st.next_open_slot);
    st.next_open_slot = st.next_open_slot.saturating_add(1);
    let key = ValueKey {
      origin: self.id,
      seq,
    };
    st.pending.insert(
      slot,
      PendingProposal {
        key,
        payload: payload.to_vec(),
      },
    );
    Ok(ProposalTicket { key, slot })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let mut hub = self.hub.borrow_mut();
    let Some(st) = hub.nodes.get_mut(&self.id) else {
      return Vec::new();
    };
    st.events.drain(..).collect()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self
      .hub
      .borrow()
      .nodes
      .get(&self.id)
      .and_then(|st| st.committed_slot)
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    let mut hub = self.hub.borrow_mut();
    let st = hub
      .nodes
      .get_mut(&self.id)
      .ok_or_else(|| DriverErr::NotFound("node not found".into()))?;
    if st.fenced {
      return Err(DriverErr::Fenced);
    }
    let committed = st
      .committed_slot
      .ok_or_else(|| DriverErr::InvalidInput("cannot compact empty log".into()))?;
    if through > committed {
      return Err(DriverErr::InvalidInput(
        format!("cannot compact uncommitted {through:?} above {committed:?}").into(),
      ));
    }
    if st.persist_fail_armed {
      st.persist_fail_armed = false;
      st.fence_inner();
      return Err(DriverErr::Io("simulated checkpoint persist failure".into()));
    }
    st.snap_through = Some(st.snap_through.map_or(through, |p| p.max(through)));
    st.snap_state = state_byte.to_vec();
    if let Some(next_slot) = through.0.checked_add(1) {
      st.decided = st.decided.split_off(&Slot(next_slot));
    } else {
      st.decided.clear();
    }
    Ok(())
  }

  fn fence(&mut self) {
    if let Some(st) = self.hub.borrow_mut().nodes.get_mut(&self.id) {
      st.fence_inner();
    }
  }

  fn is_fenced(&self) -> bool {
    self
      .hub
      .borrow()
      .nodes
      .get(&self.id)
      .is_some_and(|st| st.fenced)
  }
}
