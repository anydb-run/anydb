#[path = "common/reconfig_sim.rs"]
mod common;

use aok::{OK, Void};
use common::{ReconfigSim, cfg_for};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusErr, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, PersistMode,
  PersistRecord, Proposal, Replica, Slot, Snapshot, Summary, ValueKey, VoterConfig, VoterPhase,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn ar12_01_gap_fill_emits_skip_without_empty_commit_and_rejects_noop_propose() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut sim = ReconfigSim::new(&[a, b, c]);

  // Spoofed internal noop frame from application layer must be rejected.
  assert_eq!(
    sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(ConfigCmd::encode_noop())
      .unwrap_err(),
    ConsensusErr::InvalidConfig
  );

  // A proposes Slot(0) (dropped) and Slot(1) ("app-slot-1") which reaches B and C; then isolate A.
  // Surviving majority {B, C} has Decided(1) with empty Slot(0), triggering drive_gap_slot(0).
  let (_, p0_acts) = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose(b"lost-slot-0".to_vec())?;
  sim.apply_act(a, p0_acts);
  sim
    .queue
    .retain(|env| !matches!(&env.msg, Msg::RecordReq { slot: Slot(0), .. }));

  let (_, p1_acts) = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose(b"app-slot-1".to_vec())?;
  sim.apply_act(a, p1_acts);
  while let Some(env) = sim.queue.pop_front() {
    let to = env.to;
    let acts = sim
      .replica_map
      .get_mut(&to)
      .unwrap()
      .step(Input::Msg(env))?;
    sim.apply_act(to, acts);
  }
  assert!(sim.disk_map[&b].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(1), proposal } if proposal.payload == b"app-slot-1"
  )));
  sim.isolate(&[a], &[b, c]);

  // Track raw Commit vs Skip actions (including Persisted follow-ups) directly on replica B.
  let mut empty_commits = 0usize;
  let mut skip_slots = Vec::new();
  let mut app_commits = Vec::new();
  let mut drive_node_b = |sim: &mut ReconfigSim, mut queue_acts: Vec<Action>| -> Void {
    while !queue_acts.is_empty() {
      for act in &queue_acts {
        match act {
          Action::Commit { slot, payload, .. } => {
            if payload.is_empty() {
              empty_commits += 1;
            }
            app_commits.push((*slot, payload.clone()));
          }
          Action::Skip { slot } => skip_slots.push(*slot),
          _ => {}
        }
      }
      let mut next_batch = Vec::new();
      let mut ack_li = Vec::new();
      for act in queue_acts {
        if let Action::Persist {
          id,
          mode,
          records,
          then,
        } = act
        {
          let disk = sim.disk_map.entry(b).or_default();
          match mode {
            PersistMode::Append => disk.extend(records),
            PersistMode::Replace => *disk = records,
          }
          sim.queue.extend(then);
          ack_li.push(id);
        } else if let Action::Send(env) = act {
          sim.queue.push_back(env);
        }
      }
      for pid in ack_li {
        next_batch.extend(
          sim
            .replica_map
            .get_mut(&b)
            .unwrap()
            .step(Input::Persisted(pid))?,
        );
      }
      queue_acts = next_batch;
    }
    OK
  };
  let ids = sim.node_li.clone();
  for _ in 0..10 {
    for &id in &ids {
      let acts = sim.replica_map.get_mut(&id).unwrap().step(Input::Tick)?;
      if id == b {
        drive_node_b(&mut sim, acts)?;
      } else {
        sim.apply_act(id, acts);
      }
    }
    while let Some(env) = sim.queue.pop_front() {
      if sim.blocked.contains(&(env.from, env.to)) {
        continue;
      }
      let to = env.to;
      let acts = sim
        .replica_map
        .get_mut(&to)
        .unwrap()
        .step(Input::Msg(env))?;
      if to == b {
        drive_node_b(&mut sim, acts)?;
      } else {
        sim.apply_act(to, acts);
      }
    }
  }

  assert_eq!(empty_commits, 0, "gap fill must never emit empty Commit");
  assert_eq!(skip_slots, vec![Slot(0)]);
  assert_eq!(app_commits, vec![(Slot(1), b"app-slot-1".to_vec())]);
  assert_eq!(sim.replica_map[&b].committed_slot(), Some(Slot(1)));
  assert!(!sim.disk_map[&b].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(0), proposal } if proposal.payload.is_empty()
  )));
  OK
}

#[test]
fn ar12_03_stale_record_reply_without_proposer_causes_zero_amplification() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;

  // Populate Slot(1) so has_slot_above(Slot(0)) is true while proposer_map[Slot(0)] is empty.
  let dec1 = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(1),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 1,
        },
        payload: b"decided-slot-1".to_vec(),
      },
    },
  }))?;
  for act in dec1 {
    if let Action::Persist { id, .. } = act {
      let _ = rep.step(Input::Persisted(id))?;
    }
  }

  let joint_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 2,
    },
    payload: ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    }
    .encode(),
  };
  let stale_acts = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::RecordReply {
      slot: Slot(0),
      req_step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      summary: Summary {
        step: FIRST_STEP,
        first: Some(joint_prop),
        prev_agg: None,
      },
    },
  }))?;
  assert!(
    stale_acts.is_empty(),
    "stale RecordReply without matching proposer must emit 0 Persist/CatchUpReply/RecordReq, got {stale_acts:?}"
  );
  OK
}

#[test]
fn ar12_03_five_node_unpersisted_joint_and_catchup_no_mem_disk_divergence() -> Void {
  let (a, b, c, d, e, f) = (
    NodeId(1),
    NodeId(2),
    NodeId(3),
    NodeId(4),
    NodeId(5),
    NodeId(6),
  );
  let mut sim = ReconfigSim::new(&[a, b, c, d, e]);
  sim.add_candidate(f);
  for id in [a, b, c, d, e] {
    let acts = sim.replica_map.get_mut(&id).unwrap().add_learner(f)?;
    sim.apply_act(id, acts);
  }
  for i in 0..3 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("seed-{i}").into_bytes())?;
    sim.apply_act(a, acts);
    sim.settle(4);
  }
  assert_eq!(sim.replica_map[&f].committed_slot(), Some(Slot(2)));

  // Partition {A, B} from {C, D, E}. {C, D, E} decide Slot(4) while leaving Slot(3) empty.
  sim.isolate(&[a, b, f], &[c, d, e]);
  let (_, c3) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"lost-s3".to_vec())?;
  sim.apply_act(c, c3);
  sim
    .queue
    .retain(|env| !matches!(&env.msg, Msg::RecordReq { slot: Slot(3), .. }));
  let (_, c4) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"decided-s4".to_vec())?;
  sim.apply_act(c, c4);
  sim.settle(4);
  assert!(sim.disk_map[&c].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(4), proposal } if proposal.payload == b"decided-s4"
  )));

  // B proposes Joint at Slot(3) and sends RecordReq(3, Joint) to A; hold A's Persist un-acked.
  let b_joint = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .propose_joint(vec![a, b, c, d, f])?;
  sim.apply_act(b, b_joint);
  let req_to_a = sim
    .queue
    .iter()
    .find(|env| env.to == a && matches!(env.msg, Msg::RecordReq { slot: Slot(3), .. }))
    .cloned()
    .expect("B must send RecordReq(3, Joint) to A");
  sim.queue.clear();

  let a_req_acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .step(Input::Msg(req_to_a))?;
  let a_joint_pid = a_req_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist {
        id, mode, records, ..
      } => {
        if matches!(mode, PersistMode::Append) {
          sim.disk_map.get_mut(&a).unwrap().extend(records.clone());
        }
        Some(*id)
      }
      _ => None,
    })
    .expect("A must persist Register(3, Joint)");

  // While Slot(3) is still in A.unpersisted_slots, {C, D, E} send CatchUpReply(Slot(4)) to A.
  let cu_acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
      msg: Msg::CatchUpReply {
        entry_li: vec![(
          Slot(4),
          Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: c,
              incarnation: 1,
              seq: 2,
            },
            payload: b"decided-s4".to_vec(),
          },
        )],
        snap_slot: None,
      },
    }))?;
  let mut cu_pids = Vec::new();
  for act in cu_acts {
    if let Action::Persist { id, records, .. } = act {
      sim.disk_map.get_mut(&a).unwrap().extend(records);
      cu_pids.push(id);
    }
  }

  // Ack A's pending persists and verify memory checkpoint matches disk Register(3) without erasure.
  let _ = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .step(Input::Persisted(a_joint_pid))?;
  for pid in cu_pids {
    let _ = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .step(Input::Persisted(pid))?;
  }
  let mem_ckpt = sim.replica_map[&a].export_checkpoint(None);
  assert!(
    mem_ckpt.iter().any(|rec| matches!(
      rec,
      PersistRecord::Register { slot: Slot(3), register, .. } if register.contains_config()
    )),
    "memory Register(3) must not diverge from persisted Joint register"
  );

  // Restart A, heal cluster, and settle finite ticks: Slot(3) heals cleanly and Slot(4) commits everywhere.
  sim.restart(a);
  sim.heal();
  sim.settle(16);
  for id in [a, b, c, d, e] {
    assert!(
      sim.replica_map[&id].committed_slot().unwrap() >= Slot(4),
      "node {id} stalled at {:?}",
      sim.replica_map[&id].committed_slot()
    );
    assert!(sim.disk_map[&id].iter().any(|r| matches!(
      r,
      PersistRecord::Decided { slot: Slot(4), proposal } if proposal.payload == b"decided-s4"
    )));
  }
  OK
}

#[test]
fn ar12_02_three_node_uncommitted_higher_slot_breaks_deadlock_and_completes_reconfig() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.add_candidate(d);
  for id in [a, b, c] {
    let acts = sim.replica_map.get_mut(&id).unwrap().add_learner(d)?;
    sim.apply_act(id, acts);
  }
  for i in 0..5 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("pre-{i}").into_bytes())?;
    sim.apply_act(a, acts);
    sim.settle(4);
  }
  assert_eq!(sim.replica_map[&d].committed_slot(), Some(Slot(4)));

  // C submits Slot(6) ONLY to B (leaving B with uncommitted register_map[6] and has_decided_above == false).
  // Isolate C so only {A, B} survive, and hold B's Slot(6) persist in unpersisted_slots during A's Joint req.
  sim.isolate(&[c], &[a, b, d]);
  let s6_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: c,
      incarnation: 0,
      seq: 99,
    },
    payload: b"pending-slot-6".to_vec(),
  };
  let b_s6_acts = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(6),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: s6_prop,
      },
    }))?;
  let b_s6_pid = b_s6_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { id, records, .. } => {
        sim.disk_map.get_mut(&b).unwrap().extend(records.clone());
        Some(*id)
      }
      _ => None,
    })
    .expect("B must emit Persist for Slot(6)");

  // Unaware A initiates begin_reconfig([A, B, D]) at Slot(5) and sends RecordReq(5, Joint) to B.
  let reconf_acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  sim.apply_act(a, reconf_acts);

  let joint_to_b = sim
    .queue
    .iter()
    .find(|env| env.to == b && matches!(env.msg, Msg::RecordReq { slot: Slot(5), .. }))
    .cloned()
    .expect("A must send RecordReq(5, Joint) to B");
  let b_reply_acts = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(joint_to_b))?;
  assert!(
    b_reply_acts.iter().any(|act| matches!(
      act,
      Action::Persist { then, .. }
        if then.iter().any(|env| matches!(env.msg, Msg::RecordReply { slot: Slot(5), .. }))
    )),
    "Plan A: B must accept RecordReq(5, Joint) under epoch 0 without config suppression: {b_reply_acts:?}"
  );
  sim.apply_act(b, b_reply_acts);
  let _ = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Persisted(b_s6_pid))?;

  // Finite ticks must commit Slot(5) Joint, fill gap Slot(6) with v2, and finish ABD reconfig.
  sim.settle(24);
  assert!(
    sim.replica_map[&a].committed_slot().unwrap() >= Slot(8),
    "A stalled at {:?}",
    sim.replica_map[&a].committed_slot()
  );
  assert!(sim.disk_map[&a].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(6), proposal } if proposal.payload == b"pending-slot-6"
  )));
  for id in [a, b, d] {
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b, d]);
  }

  // Also test message-reordering while B holds uncommitted higher register_map[slot+1].
  let mut sim2 = ReconfigSim::new(&[a, b, c]);
  sim2.isolate(&[c], &[a, b]);
  let b_reg1 = sim2
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(1),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 33,
          key: ValueKey {
            origin: c,
            incarnation: 0,
            seq: 11,
          },
          payload: b"reordered-v2".to_vec(),
        },
      },
    }))?;
  sim2.apply_act(b, b_reg1);

  let a_reconf = sim2
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b])?;
  sim2.apply_act(a, a_reconf);
  let req0 = sim2
    .queue
    .iter()
    .find(|env| env.to == b && matches!(env.msg, Msg::RecordReq { slot: Slot(0), .. }))
    .cloned()
    .unwrap();
  sim2.queue.clear();
  let b_acts = sim2
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(req0))?;
  sim2.apply_act(b, b_acts);
  sim2.settle(20);
  assert!(sim2.replica_map[&a].committed_slot().unwrap() >= Slot(3));
  assert_eq!(sim2.replica_map[&a].committed_cfg().cfg_epoch, 2);
  assert_eq!(sim2.replica_map[&b].committed_cfg().cfg_epoch, 2);
  OK
}

#[test]
fn ar12_02_five_node_uncommitted_higher_slot_breaks_deadlock_and_completes_reconfig() -> Void {
  let (a, b, c, d, e) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));
  let mut sim = ReconfigSim::new(&[a, b, c, d, e]);
  for i in 0..5 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("n5-pre-{i}").into_bytes())?;
    sim.apply_act(a, acts);
    sim.settle(4);
  }
  assert_eq!(sim.replica_map[&a].committed_slot(), Some(Slot(4)));

  // Isolate {D, E} after D places undecided Slot(6) into B and C's registers (not A).
  sim.isolate(&[d, e], &[a, b, c]);
  let s6_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: d,
      incarnation: 0,
      seq: 88,
    },
    payload: b"n5-pending-6".to_vec(),
  };
  for target in [b, c] {
    let acts = sim
      .replica_map
      .get_mut(&target)
      .unwrap()
      .step(Input::Msg(Envelope {
        from: d,
        to: target,
        msg: Msg::RecordReq {
          slot: Slot(6),
          step: FIRST_STEP,
          cfg_epoch: 0,
          req_incarnation: 1,
          proposal: s6_prop.clone(),
        },
      }))?;
    sim.apply_act(target, acts);
  }

  // Unaware A initiates begin_reconfig([A, B, C]) at Slot(5) while only {A, B, C} are alive.
  let reconf_acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, c])?;
  sim.apply_act(a, reconf_acts);

  sim.settle(24);
  assert!(
    sim.replica_map[&a].committed_slot().unwrap() >= Slot(8),
    "5-node surviving majority {{A,B,C}} stalled at {:?}",
    sim.replica_map[&a].committed_slot()
  );
  for id in [a, b, c] {
    assert!(sim.disk_map[&id].iter().any(|r| matches!(
      r,
      PersistRecord::Decided { slot: Slot(6), proposal } if proposal.payload == b"n5-pending-6"
    )));
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b, c]);
  }
  OK
}

#[test]
fn ar12_04_recover_rejects_contradictory_meta_voter_cfg() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

  // Snapshot(through=5, voter_cfg=epoch=0) contradicts Meta(voter_cfg=epoch=1, effective_slot=4).
  let snap_cfg = VoterConfig::genesis(vec![a, b, c])?;
  let meta_cfg = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(4),
    phase: VoterPhase::Joint {
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    },
  };
  let snap = Snapshot::new_with_cfg(Slot(5), b"snap-at-5".to_vec(), snap_cfg);
  let bad_records = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 10,
      next_seq: 1,
      next_commit_slot: 6,
      snap_through: Some(Slot(5)),
      voter_cfg: Some(meta_cfg),
    },
    PersistRecord::Snapshot(snap),
  ];
  assert_eq!(
    Replica::recover(cfg_for(a, &[a, b, c]), &bad_records, 20).unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  OK
}

#[test]
fn ar12_04_gap_scan_skips_unpersisted_config_and_fills_higher_slots() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

  // drive_stalled_gaps skips unpersisted config slot and fills higher empty slots under Plan A.
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let joint_req = Envelope {
    from: b,
    to: a,
    msg: Msg::RecordReq {
      slot: Slot(0),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 1,
        },
        payload: ConfigCmd::Joint {
          cfg_epoch: 1,
          old_li: vec![a, b, c],
          new_li: vec![a, b, d],
        }
        .encode(),
      },
    },
  };
  // Keep Slot(0) unpersisted while Decided(Slot(4)) advances max_active = 4;
  // under Plan A (CFG_LAG = 64), drive_stalled_gaps skips unpersisted Slot(0) and fills Slot(1..=3).
  let _ = rep.step(Input::Msg(joint_req))?;
  let dec4 = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(4),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 2,
        },
        payload: b"lagged-above-cfg".to_vec(),
      },
    },
  }))?;
  for act in dec4 {
    if let Action::Persist { id, .. } = act {
      let _ = rep.step(Input::Persisted(id))?;
    }
  }
  let mut gap_persisted_slots = Vec::new();
  for _ in 0..8 {
    let tick_acts = rep.step(Input::Tick)?;
    for act in tick_acts {
      if let Action::Persist { records, .. } = act {
        for r in records {
          if let PersistRecord::Register { slot, .. } = r {
            assert_ne!(slot, Slot(0), "unpersisted Slot(0) must not be driven");
            gap_persisted_slots.push(slot);
          }
        }
      }
    }
  }
  assert_eq!(gap_persisted_slots, vec![Slot(1), Slot(2), Slot(3)]);
  OK
}
