use std::collections::VecDeque;

use aok::{OK, Void};
use ihash::{HashMap, HashMapExt};
use log::info;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, ConsensusErr, DropReason, Envelope, Input, MAX_WITNESS_MEMBER, Msg,
  PersistMode, PersistRecord, Replica, Slot, Snapshot, ValueKey,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

type LogEntry = (Slot, Vec<u8>);

struct SimCluster {
  node_li: Vec<NodeId>,
  replica_map: HashMap<NodeId, Replica>,
  disk_map: HashMap<NodeId, Vec<PersistRecord>>,
  log_map: HashMap<NodeId, Vec<LogEntry>>,
  dropped_map: HashMap<NodeId, Vec<(ValueKey, Option<Slot>, DropReason)>>,
  installed_snap_map: HashMap<NodeId, Vec<Snapshot>>,
  queue: VecDeque<Envelope>,
  blocked_map: HashMap<(NodeId, NodeId), bool>,
  need_snap_li: Vec<(NodeId, NodeId, Slot)>,
}

impl SimCluster {
  fn new(count: u64) -> Self {
    let node_li: Vec<NodeId> = (1..=count).map(NodeId).collect();
    let mut replica_map = HashMap::with_capacity(node_li.len());
    let mut disk_map = HashMap::with_capacity(node_li.len());
    let mut log_map = HashMap::with_capacity(node_li.len());
    for &id in &node_li {
      let cfg = ConsensusCfg {
        self_id: id,
        member_li: node_li.clone(),
        retransmit_tick: 2,
        heartbeat_tick: 4,
        max_payload_byte: 4096,
      };
      replica_map.insert(id, Replica::new(cfg).unwrap());
      disk_map.insert(id, Vec::new());
      log_map.insert(id, Vec::new());
    }
    Self {
      node_li,
      replica_map,
      disk_map,
      log_map,
      dropped_map: HashMap::new(),
      installed_snap_map: HashMap::new(),
      queue: VecDeque::new(),
      blocked_map: HashMap::new(),
      need_snap_li: Vec::new(),
    }
  }

  fn isolate(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
    for &a in group_a {
      for &b in group_b {
        self.blocked_map.insert((a, b), true);
        self.blocked_map.insert((b, a), true);
      }
    }
  }

  fn heal(&mut self) {
    self.blocked_map.clear();
  }

  fn apply_act(&mut self, node: NodeId, act_li: Vec<Action>) {
    let mut ack_li = Vec::new();
    for act in act_li {
      match act {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          let disk = self.disk_map.entry(node).or_default();
          match mode {
            PersistMode::Append => disk.extend(records),
            PersistMode::Replace => *disk = records,
          }
          for env in then {
            if !self.blocked_map.contains_key(&(env.from, env.to)) {
              self.queue.push_back(env);
            }
          }
          ack_li.push(id);
        }
        Action::Send(env) => {
          if !self.blocked_map.contains_key(&(env.from, env.to)) {
            self.queue.push_back(env);
          }
        }
        Action::Commit { slot, payload, .. } => {
          self.log_map.entry(node).or_default().push((slot, payload));
        }
        Action::Skip { .. } | Action::ConfigChanged { .. } | Action::SnapshotMetaInstalled(_) => {}
        Action::SnapshotInstalled(snap) => {
          self.installed_snap_map.entry(node).or_default().push(snap);
        }
        Action::Dropped { key, slot, reason } => {
          self
            .dropped_map
            .entry(node)
            .or_default()
            .push((key, slot, reason));
        }
        Action::NeedSnapshot { peer, through } => {
          self.need_snap_li.push((node, peer, through));
        }
      }
    }
    for id in ack_li {
      let follow_li = self
        .replica_map
        .get_mut(&node)
        .unwrap()
        .step(Input::Persisted(id))
        .unwrap();
      if !follow_li.is_empty() {
        self.apply_act(node, follow_li);
      }
    }
  }

  fn propose(&mut self, node: NodeId, payload: &[u8]) {
    let act_li = self
      .replica_map
      .get_mut(&node)
      .unwrap()
      .step(Input::Propose {
        payload: payload.to_vec(),
      })
      .unwrap();
    self.apply_act(node, act_li);
  }

  fn tick_all(&mut self) {
    let id_li = self.node_li.clone();
    for id in id_li {
      let act_li = self
        .replica_map
        .get_mut(&id)
        .unwrap()
        .step(Input::Tick)
        .unwrap();
      self.apply_act(id, act_li);
    }
  }

  fn drain(&mut self, limit: usize) {
    let mut step_count = 0usize;
    while let Some(env) = self.queue.pop_front() {
      if step_count >= limit {
        break;
      }
      step_count += 1;
      if self.blocked_map.contains_key(&(env.from, env.to)) {
        continue;
      }
      let target = env.to;
      let act_li = self
        .replica_map
        .get_mut(&target)
        .unwrap()
        .step(Input::Msg(env))
        .unwrap();
      self.apply_act(target, act_li);
    }
  }

  fn settle(&mut self, round_count: usize) {
    for _ in 0..round_count {
      self.tick_all();
      self.drain(4_000);
    }
  }
}

#[test]
fn invalid_witness_set_bounds() -> Void {
  let empty_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: Vec::new(),
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(empty_err, ConsensusErr::InvalidMemberSet);

  let over_li: Vec<NodeId> = (1..=(MAX_WITNESS_MEMBER as u64 + 1)).map(NodeId).collect();
  let over_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: over_li,
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(over_err, ConsensusErr::InvalidMemberSet);

  let dup_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1), NodeId(1)],
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(dup_err, ConsensusErr::InvalidMemberSet);

  let omit_err = Replica::new(ConsensusCfg {
    self_id: NodeId(9),
    member_li: vec![NodeId(1), NodeId(2), NodeId(3)],
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(omit_err, ConsensusErr::InvalidMemberSet);

  let cfg_err = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 0,
    heartbeat_tick: 2,
    max_payload_byte: 128,
  })
  .unwrap_err();
  assert_eq!(cfg_err, ConsensusErr::InvalidConfig);

  let mut single = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 1,
    heartbeat_tick: 2,
    max_payload_byte: 4,
  })?;
  assert_eq!(
    single
      .step(Input::Propose {
        payload: vec![1, 2, 3, 4, 5],
      })
      .unwrap_err(),
    ConsensusErr::PayloadTooLarge { len: 5, max: 4 }
  );
  assert_eq!(
    single.compact_through(Slot(0), Vec::new()).unwrap_err(),
    ConsensusErr::UncommittedCompact {
      slot: Slot(0),
      next_commit: Slot(0),
    }
  );
  OK
}

#[test]
fn five_node_fast_path_and_ordered_log() -> Void {
  let mut sim = SimCluster::new(5);
  let leader = NodeId(1);
  for i in 0..4 {
    sim.propose(leader, format!("cmd-{i}").as_bytes());
    sim.drain(200);
  }
  assert_eq!(sim.replica_map[&leader].fast_path_count(), 4);

  let expected: Vec<(Slot, Vec<u8>)> = (0..4)
    .map(|i| (Slot(i), format!("cmd-{i}").into_bytes()))
    .collect();
  for &id in &sim.node_li {
    assert_eq!(sim.log_map[&id], expected, "node {id} diverged");
  }
  info!("five_node_fast_path_and_ordered_log ok");
  OK
}

#[test]
fn nine_node_witness_consensus_rounds() -> Void {
  let mut sim = SimCluster::new(9);
  assert_eq!(sim.replica_map[&NodeId(1)].quorum(), 5);

  let leader = NodeId(1);
  for i in 0..6 {
    sim.propose(leader, format!("n9-{i}").as_bytes());
    sim.drain(800);
  }
  assert_eq!(sim.replica_map[&leader].fast_path_count(), 6);

  // Isolate 4 nodes (minority) and commit from follower on remaining 5-node quorum.
  let minority = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
  let majority = [NodeId(5), NodeId(6), NodeId(7), NodeId(8), NodeId(9)];
  sim.isolate(&minority, &majority);

  sim.propose(NodeId(5), b"n9-follower-slot6");
  sim.settle(14);
  for id in majority {
    assert_eq!(sim.log_map[&id].len(), 7, "majority node {id} missing slot");
    assert_eq!(
      sim.log_map[&id][6],
      (Slot(6), b"n9-follower-slot6".to_vec())
    );
  }
  for id in minority {
    assert_eq!(sim.log_map[&id].len(), 6);
  }

  sim.heal();
  sim.settle(12);
  let reference = sim.log_map[&NodeId(5)].clone();
  for &id in &sim.node_li {
    assert_eq!(sim.log_map[&id], reference, "node {id} failed to catch up");
  }
  OK
}

#[test]
fn split_brain_minority_stall_and_quorum_recovery() -> Void {
  let mut sim = SimCluster::new(5);
  sim.isolate(&[NodeId(1), NodeId(2)], &[NodeId(3), NodeId(4), NodeId(5)]);

  sim.propose(NodeId(1), b"minority-op");
  sim.settle(6);
  assert!(sim.log_map[&NodeId(1)].is_empty());
  assert!(sim.log_map[&NodeId(2)].is_empty());

  sim.propose(NodeId(3), b"majority-op-0");
  sim.settle(12);
  let expected = vec![(Slot(0), b"majority-op-0".to_vec())];
  for id in [NodeId(3), NodeId(4), NodeId(5)] {
    assert_eq!(
      sim.log_map[&id], expected,
      "majority node {id} failed to commit"
    );
  }

  sim.heal();
  sim.settle(12);
  for &id in &sim.node_li {
    assert_eq!(
      sim.log_map[&id], expected,
      "node {id} failed to converge after heal"
    );
  }
  OK
}

#[test]
fn concurrent_proposals_converge_to_single_value() -> Void {
  let mut sim = SimCluster::new(5);
  sim.propose(NodeId(1), b"from-1");
  sim.propose(NodeId(3), b"from-3");
  sim.propose(NodeId(5), b"from-5");
  sim.settle(16);

  let reference = sim.log_map[&NodeId(1)].clone();
  assert!(!reference.is_empty());
  for &id in &sim.node_li {
    assert_eq!(
      sim.log_map[&id], reference,
      "node {id} disagreed under contention"
    );
  }
  OK
}

#[test]
fn snapshot_install_and_catch_up() -> Void {
  let mut sim = SimCluster::new(5);
  sim.isolate(&[NodeId(5)], &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)]);

  for i in 0..3 {
    sim.propose(NodeId(1), format!("snap-{i}").as_bytes());
    sim.drain(300);
  }
  let mut snap_data = None;
  for id in [NodeId(1), NodeId(2), NodeId(3), NodeId(4)] {
    let (snap, action) = sim
      .replica_map
      .get_mut(&id)
      .unwrap()
      .compact_through(Slot(2), b"state-v3".to_vec())?;
    sim.apply_act(id, vec![action]);
    snap_data = Some(snap);
  }

  sim.heal();
  sim.settle(8);
  assert!(!sim.need_snap_li.is_empty());
  let (target, _peer, through) = sim.need_snap_li[0];
  assert_eq!(target, NodeId(5));
  assert_eq!(through, Slot(2));

  let snap = snap_data.unwrap();
  let act_li = sim
    .replica_map
    .get_mut(&NodeId(5))
    .unwrap()
    .step(Input::InstallSnapshot(snap.clone()))?;
  sim.apply_act(NodeId(5), act_li);
  assert_eq!(sim.replica_map[&NodeId(5)].next_commit_slot(), Slot(3));

  assert_eq!(
    sim
      .replica_map
      .get_mut(&NodeId(5))
      .unwrap()
      .step(Input::InstallSnapshot(snap))
      .unwrap_err(),
    ConsensusErr::StaleSnapshot {
      snap_slot: Slot(2),
      local_slot: Slot(3),
    }
  );

  sim.propose(NodeId(1), b"after-snap");
  sim.drain(300);
  assert_eq!(
    sim.log_map[&NodeId(5)],
    vec![(Slot(3), b"after-snap".to_vec())]
  );
  OK
}

#[test]
fn concurrent_contention_notifies_preempted_proposer() -> Void {
  // 3-node cluster where leader 1 and follower 2 both contend on slot 0.
  let mut sim = SimCluster::new(3);
  let (_key1, act_p1) = sim
    .replica_map
    .get_mut(&NodeId(1))
    .unwrap()
    .propose(b"from-1".to_vec())?;
  let (key2, act_p2) = sim
    .replica_map
    .get_mut(&NodeId(2))
    .unwrap()
    .propose(b"from-2".to_vec())?;
  sim.apply_act(NodeId(1), act_p1);
  sim.drain(200);
  sim.apply_act(NodeId(2), act_p2);
  sim.settle(8);
  assert_eq!(sim.log_map[&NodeId(1)], vec![(Slot(0), b"from-1".to_vec())]);
  assert_eq!(sim.log_map[&NodeId(2)], vec![(Slot(0), b"from-1".to_vec())]);
  let dropped = &sim.dropped_map[&NodeId(2)];
  assert!(
    dropped.contains(&(key2, Some(Slot(0)), DropReason::Preempted)),
    "expected follower proposal {key2:?} to be notified Preempted, got {dropped:?}"
  );
  OK
}

#[test]
fn heartbeat_and_commit_wait_for_persistence() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: members,
    retransmit_tick: 10,
    heartbeat_tick: 1,
    max_payload_byte: 4096,
  };
  let mut rep = Replica::new(cfg)?;
  let (_key, act_li) = rep.propose(b"slot-0".to_vec())?;
  let mut pids = Vec::new();
  for act in act_li {
    if let Action::Persist { id, .. } = act {
      pids.push(id);
    }
  }
  assert!(!pids.is_empty());
  for id in pids {
    let _ = rep.step(Input::Persisted(id))?;
  }

  // Deliver quorum RecordReply for Slot(0) so it decides, WITHOUT acking the Persist yet.
  let prop = quepaxa_io::Proposal {
    priority: quepaxa_io::LEADER_PRIORITY,
    key: ValueKey {
      origin: NodeId(1),
      incarnation: 1,
      seq: 1,
    },
    payload: b"slot-0".to_vec(),
  };
  let reply_env = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::RecordReply {
      slot: Slot(0),
      req_step: quepaxa_io::FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      summary: quepaxa_io::Summary {
        step: quepaxa_io::FIRST_STEP,
        first: Some(prop.clone()),
        prev_agg: Some(prop),
      },
    },
  };
  let dec_actions = rep.step(Input::Msg(reply_env))?;
  // Commit must NOT be emitted before Persist completes, and committed_slot stays None.
  assert!(
    !dec_actions
      .iter()
      .any(|a| matches!(a, Action::Commit { .. }))
  );
  assert_eq!(rep.committed_slot(), None);
  let decide_pid = dec_actions
    .iter()
    .find_map(|a| match a {
      Action::Persist { id, .. } => Some(*id),
      _ => None,
    })
    .unwrap();

  // Heartbeat tick while Decided Persist is in-flight must NOT advertise Slot(0).
  let tick_actions = rep.step(Input::Tick)?;
  assert!(!tick_actions.iter().any(|a| matches!(
    a,
    Action::Send(Envelope {
      msg: Msg::Heartbeat {
        committed_slot: Some(_),
        ..
      },
      ..
    })
  )));

  // Ack Persist -> Commit(Slot(0)) is emitted and Heartbeat advertises Some(Slot(0)).
  let commit_actions = rep.step(Input::Persisted(decide_pid))?;
  assert!(
    commit_actions
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
  );
  assert_eq!(rep.committed_slot(), Some(Slot(0)));
  let tick2_actions = rep.step(Input::Tick)?;
  assert!(tick2_actions.iter().any(|a| matches!(
    a,
    Action::Send(Envelope {
      msg: Msg::Heartbeat {
        committed_slot: Some(Slot(0)),
        ..
      },
      ..
    })
  )));
  OK
}

#[test]
fn rv25_03_bounded_catchup_reply_converges_over_large_log() -> Void {
  let members: Vec<NodeId> = (1..=3).map(NodeId).collect();
  let mut replica_map = HashMap::with_capacity(3);
  for &id in &members {
    replica_map.insert(
      id,
      Replica::new(ConsensusCfg {
        self_id: id,
        member_li: members.clone(),
        retransmit_tick: 2,
        heartbeat_tick: 4,
        max_payload_byte: 16 * 1024,
      })?,
    );
  }
  let mut log_map: HashMap<NodeId, Vec<(Slot, Vec<u8>)>> = HashMap::new();
  let mut queue: VecDeque<Envelope> = VecDeque::new();
  let isolated = true;

  let total_slots = 120_u64; // 120 * 12 KiB = ~1.44 MiB (> 256 KiB single CatchUpReply cap)
  for i in 0..total_slots {
    let payload = vec![(i & 0xFF) as u8; 12 * 1024];
    let (_, acts) = replica_map.get_mut(&NodeId(1)).unwrap().propose(payload)?;
    let mut acks = Vec::new();
    for act in acts {
      if let Action::Persist { id, then, .. } = act {
        queue.extend(then);
        acks.push(id);
      } else if let Action::Send(env) = act {
        queue.push_back(env);
      }
    }
    for id in acks {
      let follow = replica_map
        .get_mut(&NodeId(1))
        .unwrap()
        .step(Input::Persisted(id))?;
      for act in follow {
        if let Action::Send(env) = act {
          queue.push_back(env);
        }
      }
    }
    for _ in 0..4 {
      while let Some(env) = queue.pop_front() {
        if isolated && (env.from == NodeId(3) || env.to == NodeId(3)) {
          continue;
        }
        let target = env.to;
        let acts = replica_map
          .get_mut(&target)
          .unwrap()
          .step(Input::Msg(env))?;
        let mut acks = Vec::new();
        for act in acts {
          match act {
            Action::Persist { id, then, .. } => {
              queue.extend(then);
              acks.push(id);
            }
            Action::Send(e) => queue.push_back(e),
            Action::Commit { slot, payload, .. } => {
              log_map.entry(target).or_default().push((slot, payload));
            }
            _ => {}
          }
        }
        for id in acks {
          let follow = replica_map
            .get_mut(&target)
            .unwrap()
            .step(Input::Persisted(id))?;
          for act in follow {
            match act {
              Action::Send(e) => queue.push_back(e),
              Action::Commit { slot, payload, .. } => {
                log_map.entry(target).or_default().push((slot, payload));
              }
              _ => {}
            }
          }
        }
      }
    }
  }
  assert_eq!(
    replica_map[&NodeId(1)].committed_slot(),
    Some(Slot(total_slots - 1))
  );
  assert_eq!(replica_map[&NodeId(3)].committed_slot(), None);

  // Verify single CatchUpReq returns a bounded prefix (<= 256 KiB payload) starting at Slot(0).
  let req_acts = replica_map
    .get_mut(&NodeId(1))
    .unwrap()
    .step(Input::Msg(Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
    }))?;
  let first_reply_len = req_acts
    .iter()
    .find_map(|a| match a {
      Action::Send(Envelope {
        msg: Msg::CatchUpReply { entry_li, .. },
        ..
      }) => Some(entry_li.len()),
      _ => None,
    })
    .unwrap();
  assert!(
    first_reply_len < total_slots as usize,
    "CatchUpReply dumped all {first_reply_len} entries without bound"
  );

  // Heal node 3 and settle: node 3 must catch up across multiple bounded CatchUpReply rounds.
  for _ in 0..20 {
    for &id in &members {
      let acts = replica_map.get_mut(&id).unwrap().step(Input::Tick)?;
      for act in acts {
        if let Action::Send(e) = act {
          queue.push_back(e);
        }
      }
    }
    while let Some(env) = queue.pop_front() {
      let target = env.to;
      let acts = replica_map
        .get_mut(&target)
        .unwrap()
        .step(Input::Msg(env))?;
      let mut acks = Vec::new();
      for act in acts {
        match act {
          Action::Persist { id, then, .. } => {
            queue.extend(then);
            acks.push(id);
          }
          Action::Send(e) => queue.push_back(e),
          Action::Commit { slot, payload, .. } => {
            log_map.entry(target).or_default().push((slot, payload));
          }
          _ => {}
        }
      }
      for id in acks {
        let follow = replica_map
          .get_mut(&target)
          .unwrap()
          .step(Input::Persisted(id))?;
        for act in follow {
          match act {
            Action::Send(e) => queue.push_back(e),
            Action::Commit { slot, payload, .. } => {
              log_map.entry(target).or_default().push((slot, payload));
            }
            _ => {}
          }
        }
      }
    }
    if replica_map[&NodeId(3)].committed_slot() == Some(Slot(total_slots - 1)) {
      break;
    }
  }
  assert_eq!(
    replica_map[&NodeId(3)].committed_slot(),
    Some(Slot(total_slots - 1))
  );
  assert_eq!(log_map[&NodeId(3)].len(), total_slots as usize);
  OK
}
