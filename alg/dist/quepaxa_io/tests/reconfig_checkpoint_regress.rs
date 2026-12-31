#[path = "common/reconfig_sim.rs"]
mod common;

use aok::{OK, Void};
use common::{ReconfigSim, cfg_for};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusErr, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg,
  PersistRecord, Proposal, ProposerRole, Replica, Slot, Snapshot, ValueKey, VoterConfig,
  VoterPhase,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn rl4_01_checkpoint_before_reconfig_recovers_higher_wal_epochs_and_rejects_tampered_meta() -> Void
{
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

  // 1. Compact checkpoint at epoch 0 (through Slot(1)), then commit Joint (epoch=1) and Finalize (epoch=2) to WAL.
  let mut sim = ReconfigSim::new(&[a, b, c]);
  for i in 0..3 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("ckpt-ep0-{i}").into_bytes())?;
    sim.apply_act(a, acts);
    sim.settle(4);
  }
  assert_eq!(sim.replica_map[&a].committed_slot(), Some(Slot(2)));
  let (snap0, comp0) = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .compact_through(Slot(1), b"state-at-1".to_vec())?;
  assert_eq!(snap0.voter_cfg.as_ref().map(|v| v.cfg_epoch), Some(0));
  sim.apply_act(a, vec![comp0]);

  sim.add_candidate(d);
  let inst_acts = sim
    .replica_map
    .get_mut(&d)
    .unwrap()
    .step(Input::InstallSnapshot(snap0))?;
  sim.apply_act(d, inst_acts);
  sim.settle(4);
  let acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  sim.apply_act(a, acts);
  sim.settle(12);
  assert_eq!(sim.replica_map[&a].committed_cfg().cfg_epoch, 2);
  assert_eq!(sim.replica_map[&a].member_li(), &[a, b, d]);

  // Restart replica A from disk (Meta has voter_cfg epoch=0 while WAL committed epoch=1, epoch=2).
  sim.restart(a);
  let rec_a = &sim.replica_map[&a];
  assert_eq!(rec_a.committed_cfg().cfg_epoch, 2);
  assert_eq!(rec_a.member_li(), &[a, b, d]);
  assert_eq!(rec_a.config_at(Slot(0)).cfg_epoch, 0);
  assert_eq!(rec_a.config_at(Slot(0)).voter_li(), vec![a, b, c]);

  // 2. Snapshot(through=2, voter_cfg=epoch=1) followed by committed Finalize(epoch=2) at Slot(4).
  let cfg_ep1 = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(2),
    phase: VoterPhase::Joint {
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    },
  };
  let fin_slot = 4u64;
  let fin_eff = fin_slot + quepaxa_io::CFG_LAG;
  let fin_prop = Proposal {
    priority: 0,
    key: ValueKey {
      origin: a,
      incarnation: 0,
      seq: 9,
    },
    payload: ConfigCmd::Finalize {
      cfg_epoch: 2,
      new_li: vec![a, b, d],
    }
    .encode(),
  };
  let snap1 = Snapshot::new_with_cfg(Slot(2), b"snap-ep1".to_vec(), cfg_ep1.clone());
  let mut records_ep1_then_fin = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 10,
      next_seq: 10,
      next_commit_slot: 3,
      snap_through: Some(Slot(2)),
      voter_cfg: Some(cfg_ep1.clone()),
    },
    PersistRecord::Snapshot(snap1),
    PersistRecord::Decided {
      slot: Slot(3),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 8,
        },
        payload: b"normal-slot-3".to_vec(),
      },
    },
    PersistRecord::Decided {
      slot: Slot(fin_slot),
      proposal: fin_prop,
    },
    PersistRecord::CommitFrontier {
      next_commit_slot: fin_eff + 1,
    },
  ];
  let recovered = Replica::recover(cfg_for(a, &[a, b, c]), &records_ep1_then_fin, 20)?;
  assert_eq!(recovered.committed_cfg().cfg_epoch, 2);
  assert_eq!(recovered.member_li(), &[a, b, d]);
  assert_eq!(recovered.config_at(Slot(fin_eff - 1)).cfg_epoch, 1);
  assert_eq!(recovered.config_at(Slot(fin_eff)).cfg_epoch, 2);

  // 3. Negative controls: tampered Meta voter_cfg still fails with MemberMismatch.
  let bad_equal_cfg = VoterConfig {
    cfg_epoch: 2,
    effective_slot: Slot(fin_eff),
    phase: VoterPhase::Single {
      voter_li: vec![a, b, c],
    },
  };
  let mut bad_equal_records = records_ep1_then_fin.clone();
  if let PersistRecord::Meta { voter_cfg, .. } = &mut bad_equal_records[0] {
    *voter_cfg = Some(bad_equal_cfg);
  }
  assert!(matches!(
    Replica::recover(cfg_for(a, &[a, b, c]), &bad_equal_records, 20),
    Err(ConsensusErr::MemberMismatch)
  ));

  let bad_hist_cfg = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(1),
    ..cfg_ep1
  };
  if let PersistRecord::Meta { voter_cfg, .. } = &mut records_ep1_then_fin[0] {
    *voter_cfg = Some(bad_hist_cfg);
  }
  assert!(matches!(
    Replica::recover(cfg_for(a, &[a, b, c]), &records_ep1_then_fin, 20),
    Err(ConsensusErr::MemberMismatch)
  ));
  OK
}

#[test]
fn rl4_03_record_req_advances_known_slot_preserving_fast_path_and_heals_after_stall() -> Void {
  let (l, n2, n3) = (NodeId(1), NodeId(2), NodeId(3));
  let mut sim = ReconfigSim::new(&[l, n2, n3]);

  // N2 sends RecordReq at Slot(0) and Slot(1) to preferred leader L=1 (uncommitted).
  for slot_idx in 0_u64..=1 {
    let env = Envelope {
      from: n2,
      to: l,
      msg: Msg::RecordReq {
        slot: Slot(slot_idx),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: n2,
            incarnation: 0,
            seq: slot_idx,
          },
          payload: format!("n2-slot-{slot_idx}").into_bytes(),
        },
      },
    };
    let acts = sim.replica_map.get_mut(&l).unwrap().step(Input::Msg(env))?;
    sim.apply_act(l, acts);
  }

  let rep_l = &sim.replica_map[&l];
  assert_eq!(rep_l.next_open_slot_hint(), Slot(2));
  assert_eq!(
    rep_l.slot_proposer_role(Slot(0), rep_l.config_at(Slot(0))),
    ProposerRole::Follower
  );
  assert_eq!(
    rep_l.proposer_role_for_slot(Slot(1)),
    ProposerRole::Follower
  );
  assert_eq!(rep_l.proposer_role_for_slot(Slot(2)), ProposerRole::Leader);

  // Leader proposes -> skips occupied Slot(0)/Slot(1), allocates Slot(2), completes on round-1 fast path.
  assert_eq!(rep_l.fast_path_count(), 0);
  let (leader_key, prop_acts) = sim
    .replica_map
    .get_mut(&l)
    .unwrap()
    .propose(b"leader-fast-slot-2".to_vec())?;
  sim.apply_act(l, prop_acts);
  sim.settle(4);

  let rep_l_after = &sim.replica_map[&l];
  assert!(rep_l_after.fast_path_count() >= 1);
  let decided_s2 = sim.disk_map[&l].iter().find_map(|rec| match rec {
    PersistRecord::Decided { slot, proposal } if *slot == Slot(2) => Some(proposal.key),
    _ => None,
  });
  assert_eq!(
    decided_s2,
    Some(leader_key),
    "leader proposal must decide in Slot(2) without colliding on Slot(0..=1)"
  );
  assert!(!sim.disk_map[&l].iter().any(|rec| matches!(
    rec,
    PersistRecord::Decided { slot, .. } if *slot == Slot(0) || *slot == Slot(1)
  )));

  // After stall window (> 2 * retransmit_tick), L drives stalled Slot(0..=1) so Slot(2) commits cleanly.
  sim.settle(6);
  assert_eq!(sim.replica_map[&l].committed_slot(), Some(Slot(2)));
  OK
}

#[test]
fn rl4_03_isolated_leader_gap_heals_and_subsequent_barrier_commits() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut sim = ReconfigSim::new(&[a, b, c]);

  // A (preferred leader) commits Slot(0), then proposes Slot(1): RecordReq(1) reaches B/C,
  // A decides Slot(1) locally, and A is isolated BEFORE Msg::Decided(1) reaches B/C.
  let (_, a0) = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose(b"slot-0".to_vec())?;
  sim.apply_act(a, a0);
  sim.settle(4);
  assert_eq!(sim.replica_map[&b].committed_slot(), Some(Slot(0)));

  let (_, a1) = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose(b"slot-1-before-iso".to_vec())?;
  sim.apply_act(a, a1);
  // Deliver only RecordReq/RecordReply so A decides Slot(1), dropping A's Msg::Decided(1) when isolating.
  for _ in 0..2 {
    while let Some(env) = sim.queue.pop_front() {
      if matches!(env.msg, Msg::Decided { slot: Slot(1), .. }) {
        continue;
      }
      let to = env.to;
      let acts = sim
        .replica_map
        .get_mut(&to)
        .unwrap()
        .step(Input::Msg(env))?;
      sim.apply_act(to, acts);
    }
  }
  assert_eq!(sim.replica_map[&a].committed_slot(), Some(Slot(1)));
  assert_eq!(sim.replica_map[&b].committed_slot(), Some(Slot(0)));
  assert_eq!(sim.replica_map[&c].committed_slot(), Some(Slot(0)));

  // Isolate A; B proposes 3 barriers while B & C have max_known_slot = 1 with undecided Slot(1).
  sim.isolate(&[a], &[b, c]);
  for idx in 0..3 {
    let (_, b_acts) = sim
      .replica_map
      .get_mut(&b)
      .unwrap()
      .propose(format!("barrier-{idx}").into_bytes())?;
    sim.apply_act(b, b_acts);
    sim.settle(10);
  }
  assert!(
    sim.replica_map[&b].committed_slot().unwrap() >= Slot(4),
    "majority B/C must heal Slot(1) and commit all barriers, got {:?}",
    sim.replica_map[&b].committed_slot()
  );
  assert!(sim.replica_map[&c].committed_slot().unwrap() >= Slot(4));

  sim.heal();
  sim.settle(8);
  assert_eq!(
    sim.replica_map[&a].committed_slot(),
    sim.replica_map[&b].committed_slot()
  );
  OK
}

#[test]
fn r2l4_01_lost_slot_rejects_joint_with_hint_and_completes_reconfig() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut sim = ReconfigSim::new(&[a, b, c]);

  for i in 0..5 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .unwrap()
      .propose(format!("pre-{i}").into_bytes())?;
    sim.apply_act(a, acts);
    sim.settle(4);
  }
  assert_eq!(sim.replica_map[&a].committed_slot(), Some(Slot(4)));

  // Prepare candidate D caught up to Slot(4) before the pipeline gap forms.
  sim.add_candidate(d);
  for id in [a, b, c] {
    let acts = sim.replica_map.get_mut(&id).unwrap().add_learner(d)?;
    sim.apply_act(id, acts);
  }
  sim.settle(4);
  assert_eq!(sim.replica_map[&d].committed_slot(), Some(Slot(4)));

  // C proposes v1 at Slot(5) (RecordReq(5) dropped before any recorder sees it) and v2 at Slot(6) (decided on B/C).
  let (_, c5_acts) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"lost-v1".to_vec())?;
  sim.apply_act(c, c5_acts);
  sim
    .queue
    .retain(|env| !matches!(&env.msg, Msg::RecordReq { slot: Slot(5), .. }));

  // Isolate A so A stays unaware of Slot(6) while B and C decide v2 at Slot(6).
  sim.isolate(&[a], &[b, c]);
  let (_, c6_acts) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"decided-v2".to_vec())?;
  sim.apply_act(c, c6_acts);
  sim.settle(4);
  assert!(sim.disk_map[&b].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(6), proposal } if proposal.payload == b"decided-v2"
  )));

  // Restart C to drop volatile proposer_map[5], then heal and immediately trigger begin_reconfig on unaware A.
  sim.restart(c);
  sim.heal();
  let reconf_acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  assert!(reconf_acts.iter().any(|act| matches!(
    act,
    Action::Persist { then, .. }
      if then.iter().any(|env| matches!(
        &env.msg,
        Msg::RecordReq { slot: Slot(5), proposal, .. } if ConfigCmd::is_config_payload(&proposal.payload)
      ))
  )));
  sim.apply_act(a, reconf_acts);

  // Finite ticks must: reject Joint at Slot(5) with hint, heal Slot(5) safely, commit Slot(6), and finish ABD reconfig.
  sim.settle(24);
  assert!(
    sim.replica_map[&a].committed_slot().unwrap() >= Slot(8),
    "Slot(5) gap must heal, commit Slot(6), and finish reconfig above Slot(6), got {:?}",
    sim.replica_map[&a].committed_slot()
  );
  assert!(sim.disk_map[&a].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(6), proposal } if proposal.payload == b"decided-v2"
  )));
  assert!(!sim.disk_map[&b].iter().any(|r| matches!(
    r,
    PersistRecord::Decided { slot: Slot(5), proposal } if ConfigCmd::is_config_payload(&proposal.payload)
  )));
  for id in [a, b, d] {
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b, d]);
  }
  OK
}

#[test]
fn r2l4_02_snapshot_voter_cfg_bounds_and_min_step_rejection() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

  // 1. on_install_snapshot rejects effective_slot > through_slot + 1 and cfg_epoch regression.
  let mut rep_future = Replica::new(cfg_for(c, &[a, b, c]))?;
  let future_vc = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(20),
    phase: VoterPhase::Single {
      voter_li: vec![a, b, d],
    },
  };
  let future_snap = Snapshot::new_with_cfg(Slot(5), b"future-eff".to_vec(), future_vc);
  assert_eq!(
    rep_future
      .step(Input::InstallSnapshot(future_snap))
      .unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  assert_eq!(rep_future.snap_through(), None);

  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.add_candidate(d);
  for id in [a, b, c] {
    let acts = sim.replica_map.get_mut(&id).unwrap().add_learner(d)?;
    sim.apply_act(id, acts);
  }
  sim.settle(4);
  let acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  sim.apply_act(a, acts);
  sim.settle(12);
  let rep_epoch2 = sim.replica_map.get_mut(&a).unwrap();
  assert_eq!(rep_epoch2.committed_cfg().cfg_epoch, 2);
  let stale_epoch_snap = Snapshot::new_with_cfg(
    Slot(10),
    b"epoch-regression".to_vec(),
    VoterConfig::genesis(vec![a, b, c])?,
  );
  assert_eq!(
    rep_epoch2
      .step(Input::InstallSnapshot(stale_epoch_snap))
      .unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  assert_eq!(rep_epoch2.committed_cfg().cfg_epoch, 2);

  // 2. Replica::recover rejects Snapshot.voter_cfg.effective_slot > through_slot + 1.
  let corrupt_vc = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(9),
    phase: VoterPhase::Single {
      voter_li: vec![a, b, d],
    },
  };
  let corrupt_snap = Snapshot::new_with_cfg(Slot(3), b"bad-snap".to_vec(), corrupt_vc.clone());
  let corrupt_records = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 5,
      next_seq: 1,
      next_commit_slot: 4,
      snap_through: Some(Slot(3)),
      voter_cfg: Some(corrupt_vc),
    },
    PersistRecord::Snapshot(corrupt_snap),
  ];
  assert_eq!(
    Replica::recover(cfg_for(a, &[a, b, c]), &corrupt_records, 10).unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );

  // 3. on_record_req rejects steps < FIRST_STEP without creating register entries or polluting prev_agg.
  let mut rep_step = Replica::new(cfg_for(a, &[a, b, c]))?;
  for bad_step in 0..FIRST_STEP {
    let bad_acts = rep_step.step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(0),
        step: bad_step,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY - 1,
          key: ValueKey {
            origin: b,
            incarnation: 0,
            seq: u64::from(bad_step) + 1,
          },
          payload: b"sub-first-step".to_vec(),
        },
      },
    }))?;
    assert!(
      bad_acts.is_empty(),
      "step {bad_step} < FIRST_STEP must emit zero actions"
    );
    assert_eq!(rep_step.next_open_slot_hint(), Slot(0));
  }
  let valid_acts = rep_step.step(Input::Msg(Envelope {
    from: c,
    to: a,
    msg: Msg::RecordReq {
      slot: Slot(0),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: 7,
        key: ValueKey {
          origin: c,
          incarnation: 0,
          seq: 1,
        },
        payload: b"valid-first-step".to_vec(),
      },
    },
  }))?;
  let reply_summary = valid_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { then, .. } => then.iter().find_map(|env| match &env.msg {
        Msg::RecordReply { summary, .. } => Some(summary.clone()),
        _ => None,
      }),
      _ => None,
    })
    .expect("valid FIRST_STEP RecordReq must produce RecordReply");
  assert_eq!(reply_summary.step, FIRST_STEP);
  assert_eq!(
    reply_summary.first.as_ref().map(|p| p.payload.as_slice()),
    Some(b"valid-first-step".as_slice())
  );
  assert_eq!(reply_summary.prev_agg, None);
  OK
}

#[test]
fn ul1_53_joint_losing_its_slot_after_adopting_a_higher_step_resumes() -> Void {
  fn deliver(sim: &mut ReconfigSim, from: NodeId, to: NodeId) -> Void {
    let idx = sim
      .queue
      .iter()
      .position(|env| env.from == from && env.to == to)
      .expect("expected peer message");
    let msg = sim.queue.remove(idx).unwrap();
    let acts = sim
      .replica_map
      .get_mut(&to)
      .unwrap()
      .step(Input::Msg(msg))?;
    sim.apply_act(to, acts);
    OK
  }

  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.restart(a);
  sim.add_candidate(d);
  let acts = sim.replica_map.get_mut(&a).unwrap().add_learner(d)?;
  sim.apply_act(a, acts);
  sim.settle(4);

  // B and C advance an ordinary proposal to step five before A hears of it.
  let (key, acts) = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .propose(b"lease".to_vec())?;
  sim.apply_act(b, acts);
  deliver(&mut sim, b, c)?;
  deliver(&mut sim, c, b)?;
  sim.queue.clear();

  let acts = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b, d])?;
  sim.apply_act(a, acts);
  assert!(sim.queue.iter().any(|env| matches!(&env.msg,
    Msg::RecordReq { slot: Slot(0), proposal, .. } if ConfigCmd::is_config_payload(&proposal.payload)
  )));
  deliver(&mut sim, a, b)?;
  deliver(&mut sim, b, a)?;
  assert!(sim.queue.iter().any(|env| env.from == a
    && matches!(&env.msg,
      Msg::RecordReq { slot: Slot(0), step, proposal, .. }
        if *step > FIRST_STEP && proposal.key == key
    )));

  // No second administrative request: the displaced Joint must use a new slot.
  sim.settle(24);
  assert!(sim.decided_keys_by_slot[&Slot(0)].contains(&(key, b"lease".to_vec())));
  for id in [a, b, d] {
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b, d]);
  }
  OK
}
