#[path = "common/cfg.rs"]
mod cfg;

use std::{collections::VecDeque, time::Instant};

use aok::{OK, Void};
use cfg::cfg_for;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusErr, DropReason, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg,
  PersistRecord, Proposal, ProposerRole, QuorumSpec, Register, Replica, Slot, SlotProposer,
  ValueKey,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

struct EdgeCluster {
  node_li: Vec<NodeId>,
  replica_map: HashMap<NodeId, Replica>,
  queue: VecDeque<Envelope>,
  dropped_map: HashMap<NodeId, Vec<(ValueKey, Option<Slot>, DropReason)>>,
}

impl EdgeCluster {
  fn new(members: &[NodeId], learners: &[NodeId]) -> Self {
    let mut replica_map = HashMap::with_capacity(members.len() + learners.len());
    let mut node_li = members.to_vec();
    for &id in members {
      let mut rep = Replica::new(cfg_for(id, members)).unwrap();
      for &l in learners {
        let _ = rep.add_learner(l).unwrap();
      }
      replica_map.insert(id, rep);
    }
    for &l in learners {
      replica_map.insert(l, Replica::new_learner(cfg_for(l, members)).unwrap());
      if !node_li.contains(&l) {
        node_li.push(l);
      }
    }
    Self {
      node_li,
      replica_map,
      queue: VecDeque::new(),
      dropped_map: HashMap::new(),
    }
  }

  fn apply(&mut self, node: NodeId, acts: Vec<Action>) {
    let mut acks = Vec::new();
    for act in acts {
      match act {
        Action::Persist { id, then, .. } => {
          self.queue.extend(then);
          acks.push(id);
        }
        Action::Send(env) => self.queue.push_back(env),
        Action::Dropped { key, slot, reason } => {
          self
            .dropped_map
            .entry(node)
            .or_default()
            .push((key, slot, reason));
        }
        Action::Commit { .. }
        | Action::Skip { .. }
        | Action::SnapshotInstalled(_)
        | Action::SnapshotMetaInstalled(_)
        | Action::ConfigChanged { .. }
        | Action::NeedSnapshot { .. } => {}
      }
    }
    for id in acks {
      let follow = self
        .replica_map
        .get_mut(&node)
        .unwrap()
        .step(Input::Persisted(id))
        .unwrap();
      if !follow.is_empty() {
        self.apply(node, follow);
      }
    }
  }

  fn settle(&mut self, rounds: usize) {
    let ids = self.node_li.clone();
    for _ in 0..rounds {
      for &id in &ids {
        let acts = self
          .replica_map
          .get_mut(&id)
          .unwrap()
          .step(Input::Tick)
          .unwrap();
        self.apply(id, acts);
      }
      let mut budget = 4_000_usize;
      while let Some(env) = self.queue.pop_front() {
        if budget == 0 {
          break;
        }
        budget -= 1;
        let to = env.to;
        if let Some(rep) = self.replica_map.get_mut(&to) {
          let acts = rep.step(Input::Msg(env)).unwrap();
          self.apply(to, acts);
        }
      }
    }
  }
}

#[test]
fn cs1_02_retained_voter_clears_stale_proposers_and_epoch_tags_registers() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep_b = Replica::new(cfg_for(b, &[a, b, c]))?;

  // Receive an epoch-0 RecordReq at Slot(CFG_LAG) BEFORE learning Joint@Slot(0), leaving stale
  // epoch-0 Register state at Slot(CFG_LAG).
  let eff = Slot(quepaxa_io::CFG_LAG);
  let stale_r = rep_b.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: eff,
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 77,
        },
        payload: b"stale-epoch0-before-joint".to_vec(),
      },
    },
  }))?;
  for act in stale_r {
    if let Action::Persist { id, .. } = act {
      let _ = rep_b.step(Input::Persisted(id))?;
    }
  }

  // Bring B up to durable slot 63 with Joint([A,B,C] -> [A,B,D], cfg_epoch=1) decided at Slot(0)
  // so Joint activates at Slot(CFG_LAG) == Slot(64).
  let joint_cmd = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let mut init_pids = Vec::new();
  let dec0 = rep_b.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 1,
        },
        payload: joint_cmd.encode(),
      },
    },
  }))?;
  for act in dec0 {
    if let Action::Persist { id, .. } = act {
      init_pids.push(id);
    }
  }
  for s in 1..quepaxa_io::CFG_LAG - 1 {
    let dec_pad = rep_b.step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::Decided {
        slot: Slot(s),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: a,
            incarnation: 0,
            seq: s + 1,
          },
          payload: ConfigCmd::encode_noop(),
        },
      },
    }))?;
    for act in dec_pad {
      if let Action::Persist { id, .. } = act {
        init_pids.push(id);
      }
    }
  }
  for pid in init_pids {
    let _ = rep_b.step(Input::Persisted(pid))?;
  }
  assert_eq!(rep_b.committed_cfg().cfg_epoch, 0);
  assert_eq!(rep_b.next_commit_slot(), Slot(quepaxa_io::CFG_LAG - 1));

  // Node B can propose Slot(63) under epoch 0 before effective_slot, while Slot(64) is gated until activation.
  let (_k63, a63) = rep_b.propose(b"slot63-v0".to_vec())?;
  for act in a63 {
    if let Action::Persist { id, .. } = act {
      let _ = rep_b.step(Input::Persisted(id))?;
    }
  }
  assert_eq!(
    rep_b.propose(b"slot64-blocked".to_vec()).unwrap_err(),
    ConsensusErr::ReconfigInProgress
  );

  // Slot(63) commits -> Joint([A,B,C] -> [A,B,D], cfg_epoch=1) activates at Slot(CFG_LAG).
  let dec63 = rep_b.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::Decided {
      slot: Slot(quepaxa_io::CFG_LAG - 1),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: quepaxa_io::CFG_LAG,
        },
        payload: ConfigCmd::encode_noop(),
      },
    },
  }))?;

  for act in dec63 {
    if let Action::Persist { id, .. } = act {
      let _ = rep_b.step(Input::Persisted(id))?;
    }
  }
  assert_eq!(rep_b.committed_cfg().cfg_epoch, 1);

  // Epoch-1 RecordReq at effective_slot must hit a clean register, not the stale epoch-0 proposal.
  let fin_cmd = ConfigCmd::Finalize {
    cfg_epoch: 2,
    new_li: vec![a, b, d],
  };
  let fin_prop = Proposal {
    priority: LEADER_PRIORITY - 1,
    key: ValueKey {
      origin: a,
      incarnation: 0,
      seq: quepaxa_io::CFG_LAG + 1,
    },
    payload: fin_cmd.encode(),
  };
  let rec_eff_acts = rep_b.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: eff,
      step: FIRST_STEP,
      cfg_epoch: 1,
      req_incarnation: 1,
      proposal: fin_prop.clone(),
    },
  }))?;
  let reply_summary = rec_eff_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { then, .. } => then.iter().find_map(|env| match &env.msg {
        Msg::RecordReply { summary, .. } => Some(summary.clone()),
        _ => None,
      }),
      _ => None,
    })
    .expect("epoch-1 RecordReq must emit RecordReply");
  assert_eq!(
    reply_summary.first.as_ref().map(|p| p.key),
    Some(fin_prop.key)
  );

  // Recovering from a WAL where Register(eff) predates Decided(0..CFG_LAG) must also purge stale state.
  let mut stale_reg = Register::default();
  stale_reg.record(
    FIRST_STEP,
    Proposal {
      priority: LEADER_PRIORITY,
      key: ValueKey {
        origin: b,
        incarnation: 0,
        seq: 99,
      },
      payload: b"stale-epoch0-val".to_vec(),
    },
  );
  let mut wal = vec![
    PersistRecord::Register {
      slot: eff,
      cfg_epoch: 0,
      register: stale_reg,
    },
    PersistRecord::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 1,
        },
        payload: joint_cmd.encode(),
      },
    },
  ];
  for s in 1..quepaxa_io::CFG_LAG {
    wal.push(PersistRecord::Decided {
      slot: Slot(s),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: s + 1,
        },
        payload: ConfigCmd::encode_noop(),
      },
    });
  }
  wal.push(PersistRecord::CommitFrontier {
    next_commit_slot: quepaxa_io::CFG_LAG,
  });
  let mut rec_b = Replica::recover(cfg_for(b, &[a, b, c]), &wal, 10)?;
  let rec_reply_acts = rec_b.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: eff,
      step: FIRST_STEP,
      cfg_epoch: 1,
      req_incarnation: 1,
      proposal: fin_prop.clone(),
    },
  }))?;
  let rec_summary = rec_reply_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { then, .. } => then.iter().find_map(|env| match &env.msg {
        Msg::RecordReply { summary, .. } => Some(summary.clone()),
        _ => None,
      }),
      _ => None,
    })
    .expect("recovered epoch-1 RecordReq must emit clean RecordReply");
  assert_eq!(
    rec_summary.first.as_ref().map(|p| p.key),
    Some(fin_prop.key)
  );
  OK
}

#[test]
fn cs1_05_preempted_reconfig_does_not_resurrect_and_continuous_writes_converge() -> Void {
  let (a, b, c, d, e) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));

  // Part A: Race between A -> [A,B,D] and B -> [A,B,E]; B wins slot 0, A must never resurrect [A,B,D].
  let mut race = EdgeCluster::new(&[a, b, c], &[d, e]);
  race.settle(6);

  // Start B's Joint([A,B,C] -> [A,B,E]) and advance B+C only, leaving A unaware at epoch 0.
  let b_joint = race
    .replica_map
    .get_mut(&b)
    .unwrap()
    .propose_joint(vec![a, b, e])?;
  race.apply(b, b_joint);
  let mut deferred_to_a = Vec::new();
  for _ in 0..4 {
    while let Some(env) = race.queue.pop_front() {
      if env.to == a {
        deferred_to_a.push(env);
        continue;
      }
      let to = env.to;
      if let Some(rep) = race.replica_map.get_mut(&to) {
        let acts = rep.step(Input::Msg(env)).unwrap();
        race.apply(to, acts);
      }
    }
  }
  assert_eq!(race.replica_map[&a].committed_cfg().cfg_epoch, 0);

  // Now A initiates competing begin_reconfig([A,B,D]), then re-deliver deferred packets and settle.
  let a_reconf = race
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  race.apply(a, a_reconf);
  race.queue.extend(deferred_to_a);
  race.settle(16);

  assert_eq!(race.replica_map[&b].committed_cfg().cfg_epoch, 1);
  let b_fin = race.replica_map.get_mut(&b).unwrap().propose_finalize()?;
  race.apply(b, b_fin);
  race.settle(16);

  for id in [a, b, e] {
    assert_eq!(race.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(race.replica_map[&id].member_li(), &[a, b, e]);
  }
  // `d` was registered via add_learner; `remove_learner(d)` succeeds iff A's stale reconfig_state was cleared.
  race.replica_map.get_mut(&a).unwrap().remove_learner(d)?;
  assert!(!race.replica_map[&a].comm_peer_li().contains(&d));

  // Part B: Continuous write stream during WaitingCatchup must drain and switch to [A,B,D].
  let mut live = EdgeCluster::new(&[a, b, c], &[d]);
  live.settle(6);
  let acts = live
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  live.apply(a, acts);

  let mut saw_drain_backpressure = false;
  for i in 0..48_u64 {
    match live
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("cont-{i}").into_bytes())
    {
      Ok((_, p_acts)) => live.apply(a, p_acts),
      Err(ConsensusErr::ReconfigInProgress) => saw_drain_backpressure = true,
      Err(err) => return Err(err.into()),
    }
    live.settle(1);
    if live.replica_map[&a].committed_cfg().cfg_epoch == 2 {
      break;
    }
  }
  live.settle(8);
  assert!(saw_drain_backpressure);
  for id in [a, b, d] {
    assert_eq!(live.replica_map[&id].member_li(), &[a, b, d]);
    assert_eq!(live.replica_map[&id].committed_cfg().cfg_epoch, 2);
  }
  OK
}

#[test]
fn cs1_06_uncompacted_log_range_scan_proposer_dedup_and_rng_diversity() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let total_committed = 100_000_u64;
  let mut records = Vec::with_capacity(total_committed as usize + 1);
  records.push(PersistRecord::Meta {
    member_li: vec![a, b, c],
    tick_now: 100,
    next_seq: total_committed + 1,
    next_commit_slot: total_committed,
    snap_through: None,
    voter_cfg: None,
  });
  for s in 0..total_committed {
    records.push(PersistRecord::Decided {
      slot: Slot(s),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: s,
        },
        payload: b"x".to_vec(),
      },
    });
  }
  let mut rep = Replica::recover(cfg_for(a, &[a, b, c]), &records, 100)?;
  let t0 = Instant::now();
  for i in 0..200_u64 {
    let slot = Slot(total_committed + i);
    let payload = format!("fast-{i}").into_bytes();
    let (key, p_acts) = rep.propose(payload.clone())?;
    for act in p_acts {
      if let Action::Persist { id, .. } = act {
        let _ = rep.step(Input::Persisted(id))?;
      }
    }
    let rec_acts = rep.step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot,
        step: FIRST_STEP + 4,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY - 1,
          key: ValueKey {
            origin: b,
            incarnation: 0,
            seq: i + 1,
          },
          payload: b"req".to_vec(),
        },
      },
    }))?;
    for act in rec_acts {
      if let Action::Persist { id, .. } = act {
        let _ = rep.step(Input::Persisted(id))?;
      }
    }
    let dec_acts = rep.step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key,
          payload,
        },
      },
    }))?;
    for act in dec_acts {
      if let Action::Persist { id, .. } = act {
        let _ = rep.step(Input::Persisted(id))?;
      }
    }
  }
  assert!(
    t0.elapsed().as_millis() < 500,
    "O(N^2) regression on 100k uncompacted log: elapsed {:?}",
    t0.elapsed()
  );

  // Duplicate NodeId in QuorumSpec::Single must deduplicate before computing majority quorum (3 -> 2).
  let mut rng = quepaxa_io::PriorityRng::new(b);
  let prop = Proposal {
    priority: 0,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 1,
    },
    payload: b"dedup".to_vec(),
  };
  let mut sp = SlotProposer::new_with_epoch(
    QuorumSpec::Single(vec![c, a, c, b]),
    0,
    ProposerRole::Follower,
    prop.clone(),
    &mut rng,
  )?;
  let req_a = sp.request_for(a).unwrap();
  assert_eq!(
    sp.on_reply(
      a,
      quepaxa_io::Reply {
        req_step: FIRST_STEP,
        step: FIRST_STEP,
        first: Some(req_a),
        prev_agg: None,
      },
      &mut rng,
    ),
    quepaxa_io::Progress::Waiting
  );
  let req_b = sp.request_for(b).unwrap();
  assert_eq!(
    sp.on_reply(
      b,
      quepaxa_io::Reply {
        req_step: FIRST_STEP,
        step: FIRST_STEP,
        first: Some(req_b),
        prev_agg: None,
      },
      &mut rng,
    ),
    quepaxa_io::Progress::Advanced
  );

  // Recovered replica with higher (next_seq, tick_now) produces different follower priorities
  // than a freshly constructed replica on node B.
  let fresh_b = Replica::new(cfg_for(b, &[a, b, c]))?;
  let mut rec_b = Replica::recover(
    cfg_for(b, &[a, b, c]),
    &[PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 777,
      next_seq: 42,
      next_commit_slot: 0,
      snap_through: None,
      voter_cfg: None,
    }],
    777,
  )?;
  let mut fresh_b = fresh_b;
  let (_, fa) = fresh_b.propose(b"p1".to_vec())?;
  let (_, ra) = rec_b.propose(b"p1".to_vec())?;
  let extract_prios = |acts: &[Action]| -> HashSet<u64> {
    let mut set = HashSet::new();
    for act in acts {
      if let Action::Persist { then, .. } = act {
        for env in then {
          if let Msg::RecordReq { proposal, .. } = &env.msg {
            set.insert(proposal.priority);
          }
        }
      }
    }
    set
  };
  assert_ne!(extract_prios(&fa), extract_prios(&ra));

  // R2L1_07: SlotProposer rejects >64-member voter union explicitly without panicking,
  // and multi-peer broadcast moves final Decided envelope without unreachable!.
  let big_old: Vec<NodeId> = (1..=40).map(NodeId).collect();
  let big_new: Vec<NodeId> = (26..=65).map(NodeId).collect();
  assert_eq!(
    SlotProposer::new_with_epoch(
      QuorumSpec::Joint {
        old_li: big_old,
        new_li: big_new,
      },
      1,
      ProposerRole::Follower,
      prop.clone(),
      &mut rng,
    )
    .unwrap_err(),
    ConsensusErr::InvalidMemberSet
  );
  assert_eq!(
    SlotProposer::new(Vec::<NodeId>::new(), ProposerRole::Follower, prop, &mut rng).unwrap_err(),
    ConsensusErr::InvalidMemberSet
  );
  OK
}
