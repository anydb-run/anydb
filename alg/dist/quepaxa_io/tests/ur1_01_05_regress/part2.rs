use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusErr, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, MAX_STEP,
  Msg, PersistRecord, PriorityRng, Progress, Proposal, ProposerRole, QuorumSpec, Replica, Reply,
  Slot, SlotProposer, Snapshot, Summary, ValueKey, VoterConfig, VoterPhase,
};

use super::{
  TestRes,
  ack::ack_all,
  deliver_decided,
  reconfig_sim::{ReconfigSim, cfg_for},
};

#[test]
fn ur1_04_install_snapshot_window_propose_overflow_cfg_and_pending_cfg_event() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let genesis_cfg = VoterConfig::genesis(vec![a, b, c]).map_err(|e| e.to_string())?;

  // 1) Local propose() is rejected while InstallSnapshot persistence is in flight.
  let mut rep_win = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let snap10 = Snapshot::new_with_cfg(Slot(10), b"snap-10".to_vec(), genesis_cfg.clone());
  let inst_acts = rep_win
    .step(Input::InstallSnapshot(snap10))
    .map_err(|e| e.to_string())?;
  assert_eq!(
    rep_win.propose(b"during-snap".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );
  let _ = ack_all(&mut rep_win, inst_acts, &mut Vec::new());
  assert!(rep_win.propose(b"after-snap".to_vec()).is_ok());

  // 2) u64::MAX self incarnation & next_seq overflow and invalid Single -> Single pending_cfg are rejected.
  let snap_max_inc = Snapshot::new_with_cfg(Slot(20), b"max-inc".to_vec(), genesis_cfg.clone())
    .with_origin_watermarks(vec![(a, u64::MAX, 1)]);
  assert_eq!(
    rep_win.step(Input::InstallSnapshot(snap_max_inc)),
    Err(ConsensusErr::CorruptSnapshot)
  );

  let bad_pending_cfg = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(25),
    phase: VoterPhase::Single {
      voter_li: vec![a, b, d],
    },
  };
  let snap_bad_phase = Snapshot::new_with_cfg(Slot(20), b"bad-phase".to_vec(), genesis_cfg.clone())
    .with_pending_cfg(Some(bad_pending_cfg));
  assert_eq!(
    rep_win.step(Input::InstallSnapshot(snap_bad_phase.clone())),
    Err(ConsensusErr::CorruptSnapshot)
  );
  let bad_ckpt = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 1,
      next_seq: 1,
      next_commit_slot: 21,
      snap_through: Some(Slot(20)),
      voter_cfg: Some(genesis_cfg.clone()),
    },
    PersistRecord::Snapshot(snap_bad_phase),
  ];
  assert!(matches!(
    Replica::recover(cfg_for(a, &[a, b, c]), &bad_ckpt, 5),
    Err(ConsensusErr::CorruptSnapshot)
  ));

  let seq_max_wal = vec![PersistRecord::Seq { next_seq: u64::MAX }];
  let mut rep_seq_max =
    Replica::recover(cfg_for(a, &[a, b, c]), &seq_max_wal, 5).map_err(|e| e.to_string())?;
  assert_eq!(
    rep_seq_max.propose(b"overflow-seq".to_vec()),
    Err(ConsensusErr::InvalidConfig)
  );

  // 3) InstallSnapshot with newer pending_cfg emits Action::ConfigChanged once at install, not at eff.
  let valid_pending_cfg = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(10 + CFG_LAG),
    phase: VoterPhase::Joint {
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    },
  };
  let snap_pending = Snapshot::new_with_cfg(Slot(10), b"snap-pending".to_vec(), genesis_cfg)
    .with_pending_cfg(Some(valid_pending_cfg.clone()));
  let mut rep_pend = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk_pend = Vec::new();
  let p_inst = rep_pend
    .step(Input::InstallSnapshot(snap_pending))
    .map_err(|e| e.to_string())?;
  let p_follow = ack_all(&mut rep_pend, p_inst, &mut disk_pend);
  let install_cfg_events: Vec<_> = p_follow
    .iter()
    .filter(|act| {
      matches!(
        act,
        Action::ConfigChanged {
          decided_slot: None,
          cfg,
        } if cfg.cfg_epoch == 1 && cfg.effective_slot == valid_pending_cfg.effective_slot
      )
    })
    .collect();
  assert_eq!(
    install_cfg_events.len(),
    1,
    "InstallSnapshot must emit Action::ConfigChanged once for snap.pending_cfg: {p_follow:?}"
  );

  // Advance durable commits through effective_slot: must NOT emit duplicate ConfigChanged for epoch=1.
  let mut after_cfg_events = Vec::new();
  for raw in 11..valid_pending_cfg.effective_slot.0 {
    let follow = deliver_decided(
      &mut rep_pend,
      b,
      raw,
      ValueKey {
        origin: b,
        incarnation: 1,
        seq: raw + 100,
      },
      ConfigCmd::encode_noop(),
      &mut disk_pend,
    )?;
    for act in follow {
      if matches!(act, Action::ConfigChanged { .. }) {
        after_cfg_events.push(act);
      }
    }
  }
  assert!(
    after_cfg_events.is_empty(),
    "activating pre-scheduled snap.pending_cfg must not duplicate Action::ConfigChanged: {after_cfg_events:?}"
  );
  assert_eq!(rep_pend.committed_cfg().cfg_epoch, 1);
  Ok(())
}

#[test]
fn ur1_05_cfg_lag_idle_leader_isolation_failover_and_on_reply_max_step_guard() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.add_candidate(d);

  // Catch up candidate D so Joint submits cleanly from leader A.
  let _ = sim
    .replica_map
    .get_mut(&a)
    .ok_or("a")?
    .add_learner(d)
    .map_err(|e| e.to_string())?;
  sim.settle(5);

  let beg_acts = sim
    .replica_map
    .get_mut(&a)
    .ok_or("a")?
    .propose_joint(vec![b, c, d])
    .map_err(|e| e.to_string())?;
  sim.apply_act(a, beg_acts);

  // Let A & B fast-path commit Joint@Slot(0), forward Decided(0) to B & C, then isolate A
  // before any CFG_LAG NOOP padding reaches B & C.
  let req_to_b = sim
    .queue
    .iter()
    .find(|e| e.to == b && matches!(e.msg, Msg::RecordReq { slot: Slot(0), .. }))
    .cloned()
    .ok_or("missing RecordReq(0) to b")?;
  sim.queue.clear();
  let b_rep_acts = sim
    .replica_map
    .get_mut(&b)
    .ok_or("b")?
    .step(Input::Msg(req_to_b))
    .map_err(|e| e.to_string())?;
  sim.apply_act(b, b_rep_acts);
  let reply_to_a = sim
    .queue
    .iter()
    .find(|e| e.to == a && matches!(e.msg, Msg::RecordReply { slot: Slot(0), .. }))
    .cloned()
    .ok_or("missing RecordReply(0) to a")?;
  sim.queue.clear();
  let a_dec_acts = sim
    .replica_map
    .get_mut(&a)
    .ok_or("a")?
    .step(Input::Msg(reply_to_a))
    .map_err(|e| e.to_string())?;
  sim.apply_act(a, a_dec_acts);
  let decided_envs: Vec<_> = sim
    .queue
    .drain(..)
    .filter(|e| matches!(e.msg, Msg::Decided { slot: Slot(0), .. }) && (e.to == b || e.to == c))
    .collect();
  assert_eq!(decided_envs.len(), 2);
  for env in decided_envs {
    let target = env.to;
    let acts = sim
      .replica_map
      .get_mut(&target)
      .ok_or("peer")?
      .step(Input::Msg(env))
      .map_err(|e| e.to_string())?;
    sim.apply_act(target, acts);
  }
  // Key-only Decided leaves C without the Slot(0) payload because it never saw RecordReq.
  // Complete only C's Slot(0) catch-up exchange before discarding CFG_LAG NOOP padding.
  let catch_req_to_a = sim
    .queue
    .iter()
    .find(|e| {
      e.to == a
        && matches!(
          e.msg,
          Msg::CatchUpReq {
            from_slot: Slot(0),
            ..
          }
        )
    })
    .cloned()
    .ok_or("missing CatchUpReq(0) to a")?;
  sim.queue.clear();
  let a_catch_acts = sim
    .replica_map
    .get_mut(&a)
    .ok_or("a")?
    .step(Input::Msg(catch_req_to_a))
    .map_err(|e| e.to_string())?;
  sim.apply_act(a, a_catch_acts);
  let catch_reply_to_c = sim
    .queue
    .iter()
    .find(|e| e.to == c && matches!(e.msg, Msg::CatchUpReply { .. }))
    .cloned()
    .ok_or("missing CatchUpReply(0) to c")?;
  sim.queue.clear();
  let c_catch_acts = sim
    .replica_map
    .get_mut(&c)
    .ok_or("c")?
    .step(Input::Msg(catch_reply_to_c))
    .map_err(|e| e.to_string())?;
  sim.apply_act(c, c_catch_acts);
  sim.queue.clear();
  assert_eq!(
    sim.replica_map.get(&b).ok_or("b")?.latest_cfg().cfg_epoch,
    1
  );
  assert_eq!(
    sim.replica_map.get(&c).ok_or("c")?.latest_cfg().cfg_epoch,
    1
  );
  assert_eq!(
    sim.replica_map.get(&b).ok_or("b")?.committed_slot(),
    Some(Slot(0))
  );
  assert_eq!(
    sim.replica_map.get(&c).ok_or("c")?.committed_slot(),
    Some(Slot(0))
  );

  // Isolate preferred leader A; zero client proposals are issued.
  sim.isolate(&[a], &[b, c, d]);
  sim.settle(32);

  let b_rep = sim.replica_map.get(&b).ok_or("b")?;
  let c_rep = sim.replica_map.get(&c).ok_or("c")?;
  assert!(
    b_rep.committed_cfg().cfg_epoch >= 1 && c_rep.committed_cfg().cfg_epoch >= 1,
    "B/C must failover-drive CFG_LAG NOOP padding to activate Joint after leader isolation"
  );
  assert!(b_rep.committed_slot() >= Some(Slot(CFG_LAG - 1)));
  assert!(c_rep.committed_slot() >= Some(Slot(CFG_LAG - 1)));
  sim.heal();
  sim.settle(8);
  assert!(sim.replica_map.get(&a).ok_or("a")?.committed_slot() >= Some(Slot(CFG_LAG - 1)));

  // Part 2: SlotProposer::on_reply & Replica::step must reject reply.step > MAX_STEP before mutating working.
  let own_key = ValueKey {
    origin: a,
    incarnation: 1,
    seq: 1,
  };
  let orig_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: own_key,
    payload: b"orig-val".to_vec(),
  };
  let alt_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 1,
      seq: 2,
    },
    payload: b"evil-alt".to_vec(),
  };
  let mut rng = PriorityRng::new(a);
  let mut proposer = SlotProposer::new(
    QuorumSpec::Single(vec![a, b, c]),
    ProposerRole::Leader,
    orig_prop,
    &mut rng,
  )
  .map_err(|e| e.to_string())?;
  let prog = proposer.on_reply(
    b,
    Reply {
      req_step: FIRST_STEP,
      step: MAX_STEP + 1,
      first: Some(alt_prop.clone()),
      prev_agg: None,
    },
    &mut rng,
  );
  assert_eq!(prog, Progress::Waiting);
  assert_eq!(proposer.step(), FIRST_STEP);
  assert!(
    proposer
      .pending_req()
      .all(|(_, p)| p.key == own_key && p.payload == b"orig-val"),
    "SlotProposer::on_reply(MAX_STEP + 1) must not mutate self.working or self.step"
  );

  let mut rep_guard = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let (rep_key, init_acts) = rep_guard
    .propose(b"orig-rep".to_vec())
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_guard, init_acts, &mut Vec::new());
  let evil_acts = rep_guard
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: MAX_STEP + 1,
          first: Some(alt_prop),
          prev_agg: None,
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  assert!(evil_acts.is_empty());
  assert_eq!(rep_guard.committed_slot(), None);
  let _ = rep_key;
  Ok(())
}
