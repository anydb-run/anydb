use std::collections::VecDeque;
use core::mem::size_of;

use anydb_cluster_consensus::{
  Action, ConsensusCfg, ConsensusErr, Envelope, Input, Replica, Slot,
};
use anydb_cluster_hash::NodeId;
use ihash::{HashMap, HashMapExt};

type LogEntry = (Slot, Vec<u8>);

struct SimCluster {
  node_li: Vec<NodeId>,
  replicas: HashMap<NodeId, Replica>,
  logs: HashMap<NodeId, Vec<LogEntry>>,
  queue: VecDeque<Envelope>,
  blocked: HashMap<(NodeId, NodeId), bool>,
  need_snap: Vec<(NodeId, NodeId, Slot)>,
}

impl SimCluster {
  fn new(count: u64) -> Self {
    let node_li: Vec<NodeId> = (1..=count).map(NodeId).collect();
    let mut replicas = HashMap::new();
    let mut logs = HashMap::new();
    for &id in &node_li {
      let cfg = ConsensusCfg {
        self_id: id,
        member_li: node_li.clone(),
        retransmit_tick: 2,
        heartbeat_tick: 4,
        max_payload_byte: 4096,
      };
      replicas.insert(id, Replica::new(cfg).unwrap());
      logs.insert(id, Vec::new());
    }
    Self {
      node_li,
      replicas,
      logs,
      queue: VecDeque::new(),
      blocked: HashMap::new(),
      need_snap: Vec::new(),
    }
  }

  fn isolate(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
    for &a in group_a {
      for &b in group_b {
        self.blocked.insert((a, b), true);
        self.blocked.insert((b, a), true);
      }
    }
  }

  fn heal(&mut self) {
    self.blocked.clear();
  }

  fn apply_actions(&mut self, node: NodeId, actions: Vec<Action>) {
    for act in actions {
      match act {
        Action::Send(env) => {
          if !self.blocked.contains_key(&(env.from, env.to)) {
            self.queue.push_back(env);
          }
        }
        Action::Commit { slot, payload, .. } => {
          self.logs.entry(node).or_default().push((slot, payload));
        }
        Action::NeedSnapshot { peer, through } => {
          self.need_snap.push((node, peer, through));
        }
      }
    }
  }

  fn propose(&mut self, node: NodeId, payload: &[u8]) {
    let actions = self
      .replicas
      .get_mut(&node)
      .unwrap()
      .step(Input::Propose {
        payload: payload.to_vec(),
      })
      .unwrap();
    self.apply_actions(node, actions);
  }

  fn tick_all(&mut self) {
    let ids = self.node_li.clone();
    for id in ids {
      let actions = self.replicas.get_mut(&id).unwrap().step(Input::Tick).unwrap();
      self.apply_actions(id, actions);
    }
  }

  fn drain(&mut self, limit: usize) {
    let mut steps = 0usize;
    while let Some(env) = self.queue.pop_front() {
      if steps >= limit {
        break;
      }
      steps += 1;
      if self.blocked.contains_key(&(env.from, env.to)) {
        continue;
      }
      let target = env.to;
      let actions = self
        .replicas
        .get_mut(&target)
        .unwrap()
        .step(Input::Msg(env))
        .unwrap();
      self.apply_actions(target, actions);
    }
  }

  fn settle(&mut self, rounds: usize) {
    for _ in 0..rounds {
      self.tick_all();
      self.drain(2_000);
    }
  }
}

#[test]
fn error_size_and_config_validation() {
  assert!(size_of::<ConsensusErr>() <= 96);

  let dup_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1), NodeId(1)],
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(dup_err, ConsensusErr::InvalidMemberSet);

  let cfg_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 0,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(cfg_err, ConsensusErr::InvalidConfig);
}

#[test]
fn five_node_fast_path_and_ordered_log() {
  let mut sim = SimCluster::new(5);
  let leader = NodeId(1);
  for i in 0..4 {
    sim.propose(leader, format!("cmd-{i}").as_bytes());
    sim.drain(200);
  }
  assert_eq!(sim.replicas[&leader].fast_path_count(), 4);

  let expected: Vec<(Slot, Vec<u8>)> = (0..4)
    .map(|i| (Slot(i), format!("cmd-{i}").into_bytes()))
    .collect();
  for &id in &sim.node_li {
    assert_eq!(sim.logs[&id], expected, "node {id} diverged");
  }
}

#[test]
fn minority_outage_and_leader_failover() {
  let mut sim = SimCluster::new(5);
  // Isolate nodes 1 (preferred leader) and 2 from majority [3, 4, 5].
  sim.isolate(&[NodeId(1), NodeId(2)], &[NodeId(3), NodeId(4), NodeId(5)]);

  // Minority cannot commit.
  sim.propose(NodeId(1), b"minority-op");
  sim.settle(6);
  assert!(sim.logs[&NodeId(1)].is_empty());
  assert!(sim.logs[&NodeId(2)].is_empty());

  // Majority elects progress through randomized QuePaxa rounds on follower node 3.
  sim.propose(NodeId(3), b"majority-op-0");
  sim.settle(12);
  let expected = vec![(Slot(0), b"majority-op-0".to_vec())];
  for id in [NodeId(3), NodeId(4), NodeId(5)] {
    assert_eq!(sim.logs[&id], expected, "majority node {id} failed to commit");
  }

  // Heal partition: nodes 1 and 2 must converge to the exact same log.
  sim.heal();
  sim.settle(12);
  for &id in &sim.node_li {
    assert_eq!(sim.logs[&id], expected, "node {id} failed to converge after heal");
  }
}

#[test]
fn concurrent_proposals_converge_to_single_value() {
  let mut sim = SimCluster::new(5);
  sim.propose(NodeId(1), b"from-1");
  sim.propose(NodeId(3), b"from-3");
  sim.propose(NodeId(5), b"from-5");
  sim.settle(16);

  let reference = sim.logs[&NodeId(1)].clone();
  assert!(!reference.is_empty());
  for &id in &sim.node_li {
    assert_eq!(sim.logs[&id], reference, "node {id} disagreed under contention");
  }
}

#[test]
fn snapshot_compaction_and_catch_up() {
  let mut sim = SimCluster::new(5);
  // Isolate node 5 before any commit.
  sim.isolate(&[NodeId(5)], &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);

  for i in 0..3 {
    sim.propose(NodeId(1), format!("snap-{i}").as_bytes());
    sim.drain(300);
  }
  let mut snap_data = None;
  for id in [NodeId(1), NodeId(2), NodeId(3), NodeId(4)] {
    let snap = sim.replicas.get_mut(&id).unwrap().compact_through(Slot(2), b"state-v3".to_vec()).unwrap();
    snap_data = Some(snap);
  }

  // Heal: node 5 sends CatchUpReq and receives NeedSnapshot.
  sim.heal();
  sim.settle(8);
  assert!(!sim.need_snap.is_empty());
  let (target, _peer, through) = sim.need_snap[0];
  assert_eq!(target, NodeId(5));
  assert_eq!(through, Slot(2));

  // Install snapshot on node 5 and commit one more entry across all 5 nodes.
  let snap = snap_data.unwrap();
  let acts = sim
    .replicas
    .get_mut(&NodeId(5))
    .unwrap()
    .step(Input::InstallSnapshot(snap))
    .unwrap();
  sim.apply_actions(NodeId(5), acts);
  assert_eq!(sim.replicas[&NodeId(5)].next_commit_slot(), Slot(3));

  sim.propose(NodeId(1), b"after-snap");
  sim.drain(300);
  assert_eq!(sim.logs[&NodeId(5)], vec![(Slot(3), b"after-snap".to_vec())]);
}
