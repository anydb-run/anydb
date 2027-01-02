//! Regression tests for Wave B5b-AlgDist (`GV5_09`, `GV5_10`, `CS1_05`..`CS1_08`, `CS1_32`..`CS1_34`, `GV6_63`).

use core::mem::size_of;
use std::collections::VecDeque;

use aok::{OK, Void};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusCfg, ConsensusErr, Envelope, FIRST_STEP, Input,
  LEADER_PRIORITY, MAX_STEP, Msg, PersistId, PersistRecord, Proposal, ReadAction, ReadReply,
  ReadReq, Register, Replica, Slot, SlotProposer, Snapshot, ValueKey, VoterConfig, VoterPhase,
};

const _: () = assert!(size_of::<SlotProposer>() <= 160);

fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 4,
    max_payload_byte: 8192,
  }
}

fn ack_all(rep: &mut Replica, acts: Vec<Action>, q: &mut VecDeque<Envelope>) -> Vec<Action> {
  let mut out = Vec::new();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist { id, then, .. } => {
        q.extend(then);
        pids.push(id);
      }
      Action::Send(env) => q.push_back(env),
      other => out.push(other),
    }
  }
  for pid in pids {
    let more = rep.step(Input::Persisted(pid)).unwrap();
    if !more.is_empty() {
      out.extend(ack_all(rep, more, q));
    }
  }
  out
}

fn first_persist_id(acts: &[Action]) -> Option<PersistId> {
  acts.iter().find_map(|act| match act {
    Action::Persist { id, .. } => Some(*id),
    _ => None,
  })
}

#[test]
fn gv5_09_inbound_slot_window_and_read_barrier_epoch_high_water_bounds() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;

  let bad_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 1,
      seq: 1,
    },
    payload: b"oob".to_vec(),
  };

  // Out-of-window Msg::Decided (both u64::MAX - 10 and next_commit + MAX_CATCHUP_WINDOW) must be dropped.
  for bad_slot in [Slot(u64::MAX - 10), Slot(256)] {
    let acts = rep.step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: bad_slot,
        proposal: bad_prop.clone(),
      },
    }))?;
    assert!(acts.is_empty(), "Decided({bad_slot}) must be rejected");
    assert_eq!(rep.decided_key(bad_slot), None);
  }

  // Out-of-window Msg::RecordReq (next_commit + MAX_PIPELINE_GAP) must be dropped.
  let req_oob = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::RecordReq {
      slot: Slot(CFG_LAG),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: bad_prop.clone(),
    },
  }))?;
  assert!(req_oob.is_empty());

  // Out-of-window CatchUpReply entries and snap_slot > MAX_SLOT must be dropped.
  let cu_oob = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::CatchUpReply {
      entry_li: vec![
        (Slot(u64::MAX - 10), bad_prop),
        (
          Slot(256),
          Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: b,
              incarnation: 1,
              seq: 2,
            },
            payload: b"oob-256".to_vec(),
          },
        ),
      ],
      snap_slot: None,
    },
  }))?;
  assert!(cu_oob.is_empty());
  assert_eq!(rep.decided_key(Slot(256)), None);

  let snap_oob = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(u64::MAX - 10)),
    },
  }))?;
  assert!(snap_oob.is_empty());

  // ReadReq: retired voter at stale cfg_epoch=0 and oversized min_committed must be rejected.
  let snap_ep2 = Snapshot::new_with_cfg(
    Slot(10),
    Vec::new(),
    VoterConfig {
      cfg_epoch: 2,
      effective_slot: Slot(11),
      phase: VoterPhase::Single {
        voter_li: vec![a, b],
      },
    },
  );
  let mut q = VecDeque::new();
  let inst = rep.step(Input::InstallSnapshot(snap_ep2))?;
  let _ = ack_all(&mut rep, inst, &mut q);

  assert_eq!(
    rep.on_read_req(
      c,
      ReadReq {
        read_id: 1,
        reader_incarnation: 1,
        min_committed: Slot(0),
        cfg_epoch: 0,
      },
    ),
    None
  );
  assert_eq!(
    rep.on_read_req(
      b,
      ReadReq {
        read_id: 2,
        reader_incarnation: 1,
        min_committed: Slot(u64::MAX),
        cfg_epoch: 2,
      },
    ),
    None
  );
  assert!(
    rep
      .on_read_req(
        b,
        ReadReq {
          read_id: 3,
          reader_incarnation: 1,
          min_committed: Slot(11),
          cfg_epoch: 2,
        },
      )
      .is_some()
  );

  // ReadReply: abnormal high_water = u64::MAX must be ignored without poisoning round.k.
  let (read_id, _) = rep.begin_read_barrier()?;
  let inc = rep.incarnation();
  assert!(
    rep
      .on_read_reply(
        b,
        ReadReply {
          read_id,
          reader_incarnation: inc,
          high_water: Slot(u64::MAX),
        },
      )
      .is_empty()
  );
  let ready = rep.on_read_reply(
    b,
    ReadReply {
      read_id,
      reader_incarnation: inc,
      high_water: Slot(11),
    },
  );
  assert_eq!(
    ready,
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(11),
    }]
  );
  OK
}

#[test]
fn gv5_10_payload_cache_rejects_conflicting_payload_for_same_value_key() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut r2 = Replica::new(cfg_for(b, &[a, b, c]))?;
  let key = ValueKey {
    origin: a,
    incarnation: 1,
    seq: 1,
  };
  let orig = b"alpha-payload".to_vec();
  let mut q = VecDeque::new();
  let rec0 = r2.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: Slot(0),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key,
        payload: orig.clone(),
      },
    },
  }))?;
  let _ = ack_all(&mut r2, rec0, &mut q);
  assert_eq!(
    r2.shared_payload_by_key(key).as_deref(),
    Some(orig.as_slice())
  );

  // Conflicting payload under identical ValueKey must be rejected on RecordReq and Decided.
  let evil = b"evil-overwrite".to_vec();
  let bad_rec = r2.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: Slot(1),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key,
        payload: evil.clone(),
      },
    },
  }))?;
  assert!(bad_rec.is_empty());
  assert_eq!(
    r2.shared_payload_by_key(key).as_deref(),
    Some(orig.as_slice())
  );

  let bad_dec = r2.step(Input::Msg(Envelope {
    from: a,
    to: b,
    msg: Msg::Decided {
      slot: Slot(1),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key,
        payload: evil.clone(),
      },
    },
  }))?;
  assert!(bad_dec.is_empty());
  assert_eq!(r2.decided_key(Slot(1)), None);

  // Recovery must also fail with PayloadConflict rather than silently overwriting.
  let rec_err = Replica::recover(
    cfg_for(a, &[a, b, c]),
    &[
      PersistRecord::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key,
          payload: orig,
        },
      },
      PersistRecord::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key,
          payload: evil,
        },
      },
    ],
    1,
  )
  .unwrap_err();
  assert_eq!(rec_err, ConsensusErr::PayloadConflict(key));
  OK
}

#[test]
fn cs1_05_park_until_slot_persisted_eliminates_empty_persist_and_preserves_order() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut r2 = Replica::new(cfg_for(b, &[a, b, c]))?;
  let req_env = Envelope {
    from: a,
    to: b,
    msg: Msg::RecordReq {
      slot: Slot(0),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 1,
          seq: 1,
        },
        payload: b"slot-0-val".to_vec(),
      },
    },
  };

  let first_acts = r2.step(Input::Msg(req_env.clone()))?;
  let pid1 = first_persist_id(&first_acts).expect("first RecordReq must persist Register");

  // Duplicate RecordReq while pid1 is in flight must NOT emit an empty Action::Persist or premature Send.
  let dup_acts = r2.step(Input::Msg(req_env))?;
  assert!(
    dup_acts.is_empty(),
    "duplicate unpersisted RecordReq must park reply without empty Persist or early Send: {dup_acts:?}"
  );

  // Completing pid1 releases the parked RecordReply.
  let follow = r2.step(Input::Persisted(pid1))?;
  assert!(
    follow.iter().any(|act| matches!(
      act,
      Action::Send(Envelope {
        to,
        msg: Msg::RecordReply { slot: Slot(0), .. },
        ..
      }) if *to == a
    )),
    "Persisted(pid1) must release parked RecordReply: {follow:?}"
  );
  OK
}

#[test]
fn cs1_06_recover_rejects_conflicting_decided_bad_step_and_prunes_registers() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let k1 = ValueKey {
    origin: a,
    incarnation: 1,
    seq: 1,
  };
  let k2 = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 2,
  };
  let dup_conflict = Replica::recover(
    cfg_for(a, &[a, b, c]),
    &[
      PersistRecord::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: k1,
          payload: b"v1".to_vec(),
        },
      },
      PersistRecord::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: k2,
          payload: b"v2".to_vec(),
        },
      },
    ],
    1,
  )
  .unwrap_err();
  assert_eq!(dup_conflict, ConsensusErr::InvalidConfig);

  let bad_reg_err = Replica::recover(
    cfg_for(a, &[a, b, c]),
    &[PersistRecord::Register {
      slot: Slot(0),
      cfg_epoch: 0,
      register: Register {
        step: MAX_STEP + 1,
        first: None,
        agg: None,
        prev_agg: None,
      },
    }],
    1,
  )
  .unwrap_err();
  assert_eq!(bad_reg_err, ConsensusErr::InvalidConfig);

  // Late Register recorded after Decided for the same slot must be pruned on recovery.
  let late_reg = Register {
    step: FIRST_STEP,
    first: Some(Proposal {
      priority: LEADER_PRIORITY,
      key: k1,
      payload: b"v1".to_vec(),
    }),
    agg: None,
    prev_agg: None,
  };
  let recovered = Replica::recover(
    cfg_for(a, &[a, b, c]),
    &[
      PersistRecord::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: k1,
          payload: b"v1".to_vec(),
        },
      },
      PersistRecord::Register {
        slot: Slot(0),
        cfg_epoch: 0,
        register: late_reg,
      },
    ],
    1,
  )?;
  assert!(
    !recovered
      .export_checkpoint(None)
      .iter()
      .any(|rec| matches!(rec, PersistRecord::Register { slot: Slot(0), .. }))
  );
  OK
}

#[test]
fn cs1_07_propose_finalize_clean_on_pipeline_full_and_cancel_reconfig() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let mut q = VecDeque::new();
  let learn_acts = rep.add_learner(d)?;
  let _ = ack_all(&mut rep, learn_acts, &mut q);
  let hb = rep.step(Input::Msg(Envelope {
    from: d,
    to: a,
    msg: Msg::Heartbeat {
      sender: d,
      committed_slot: None,
    },
  }))?;
  let _ = ack_all(&mut rep, hb, &mut q);

  // Fill pipeline before Joint so begin_reconfig + try_drive_reconfig do not fence on full pipeline.
  for i in 0..64_u64 {
    let (_, acts) = rep.propose(format!("p-{i}").into_bytes())?;
    let _ = ack_all(&mut rep, acts, &mut q);
  }
  let reconf_acts = rep.begin_reconfig(vec![a, b, d])?;
  let _ = ack_all(&mut rep, reconf_acts, &mut q);
  let tick_acts = rep.step(Input::Tick)?;
  let _ = ack_all(&mut rep, tick_acts, &mut q);
  assert!(!rep.is_fenced());
  assert_eq!(rep.cancel_reconfig(), Ok(true));

  // cancel_reconfig while WaitingCatchup cleanly aborts pending reconfig.
  let mut rep_c = Replica::new(cfg_for(a, &[a, b, c]))?;
  let c_reconf_acts = rep_c.begin_reconfig(vec![a, b, d])?;
  let _ = ack_all(&mut rep_c, c_reconf_acts, &mut q);
  assert_eq!(rep_c.cancel_reconfig(), Ok(true));
  assert_eq!(rep_c.cancel_reconfig(), Ok(false));

  // propose_finalize failing on next_seq overflow must NOT leave dirty reconfig_state.
  let snap_joint = Snapshot::new_with_cfg(
    Slot(10),
    Vec::new(),
    VoterConfig {
      cfg_epoch: 1,
      effective_slot: Slot(11),
      phase: VoterPhase::Joint {
        old_li: vec![a, b, c],
        new_li: vec![a, b, d],
      },
    },
  );
  let mut rep_seq_max = Replica::recover(
    cfg_for(a, &[a, b, c]),
    &[
      PersistRecord::Meta {
        member_li: vec![a, b, c],
        tick_now: 1,
        next_seq: u64::MAX,
        next_commit_slot: 11,
        snap_through: Some(Slot(10)),
        voter_cfg: Some(VoterConfig {
          cfg_epoch: 1,
          effective_slot: Slot(11),
          phase: VoterPhase::Joint {
            old_li: vec![a, b, c],
            new_li: vec![a, b, d],
          },
        }),
      },
      PersistRecord::Snapshot(snap_joint.clone()),
    ],
    1,
  )?;
  assert_eq!(
    rep_seq_max.propose_finalize().unwrap_err(),
    ConsensusErr::InvalidConfig
  );
  assert_eq!(rep_seq_max.cancel_reconfig(), Ok(false));

  // validate_incoming_config_cmd must reject cfg_epoch == u64::MAX wrap bypass via checked_add(1).
  let mut rep_ep_max = Replica::new(cfg_for(a, &[a, b, c]))?;
  let snap_ep_max = Snapshot::new_with_cfg(
    Slot(10),
    Vec::new(),
    VoterConfig {
      cfg_epoch: u64::MAX,
      effective_slot: Slot(11),
      phase: VoterPhase::Single {
        voter_li: vec![a, b, c],
      },
    },
  );
  let ep_max_inst = rep_ep_max.step(Input::InstallSnapshot(snap_ep_max))?;
  let _ = ack_all(&mut rep_ep_max, ep_max_inst, &mut q);
  let wrap_cmd = ConfigCmd::Joint {
    cfg_epoch: u64::MAX,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  }
  .encode();
  let wrap_acts = rep_ep_max.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::RecordReq {
      slot: Slot(11),
      step: FIRST_STEP,
      cfg_epoch: u64::MAX,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 1,
          seq: 99,
        },
        payload: wrap_cmd,
      },
    },
  }))?;
  assert!(
    wrap_acts.is_empty(),
    "cfg_epoch=u64::MAX RecordReq must be rejected via checked_add(1): {wrap_acts:?}"
  );

  // Periodic drain cooldown + re-arm: candidate within gap triggers drain -> cooldown -> re-arm.
  let mut rep_drain2 = Replica::new(cfg_for(a, &[a, b, c]))?;
  let drain_learn = rep_drain2.add_learner(d)?;
  let _ = ack_all(&mut rep_drain2, drain_learn, &mut q);
  let drain_hb = rep_drain2.step(Input::Msg(Envelope {
    from: d,
    to: a,
    msg: Msg::Heartbeat {
      sender: d,
      committed_slot: None,
    },
  }))?;
  let _ = ack_all(&mut rep_drain2, drain_hb, &mut q);
  let (_, hold) = rep_drain2.propose(b"hold".to_vec())?;
  let _ = ack_all(&mut rep_drain2, hold, &mut q);
  let drain_reconf = rep_drain2.begin_reconfig(vec![a, b, d])?;
  let _ = ack_all(&mut rep_drain2, drain_reconf, &mut q);
  // During initial drain window (budget=16 ticks), propose is blocked by ReconfigInProgress.
  assert_eq!(
    rep_drain2
      .propose(b"blocked-during-drain".to_vec())
      .unwrap_err(),
    ConsensusErr::ReconfigInProgress
  );
  // Advance past drain deadline (17 ticks) -> enters cooldown where propose succeeds again.
  for _ in 0..17 {
    let t_acts = rep_drain2.step(Input::Tick)?;
    let _ = ack_all(&mut rep_drain2, t_acts, &mut q);
  }
  let (cool_k, cool_acts) = rep_drain2.propose(b"allowed-in-cooldown".to_vec())?;
  assert_eq!(cool_k.origin, a);
  let _ = ack_all(&mut rep_drain2, cool_acts, &mut q);
  // Advance past cooldown (17 more ticks) -> drain window re-arms and blocks propose again.
  for _ in 0..17 {
    let t_acts = rep_drain2.step(Input::Tick)?;
    let _ = ack_all(&mut rep_drain2, t_acts, &mut q);
  }
  assert_eq!(
    rep_drain2
      .propose(b"blocked-after-rearm".to_vec())
      .unwrap_err(),
    ConsensusErr::ReconfigInProgress
  );

  // propose_finalize succeeding after uncommitted work clears.
  let mut rep_j = Replica::new(cfg_for(a, &[a, b, c]))?;
  let inst = rep_j.step(Input::InstallSnapshot(snap_joint))?;
  let _ = ack_all(&mut rep_j, inst, &mut q);
  let fin_acts = rep_j.propose_finalize()?;
  assert!(!fin_acts.is_empty());
  assert_eq!(
    rep_j.cancel_reconfig().unwrap_err(),
    ConsensusErr::ReconfigInProgress
  );
  OK
}

#[test]
fn cs1_08_padding_capped_per_tick_and_read_barrier_skips_redundant_retransmit() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let mut q = VecDeque::new();
  let joint_env = Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 1,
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
  let j_acts = rep.step(Input::Msg(joint_env))?;
  let _ = ack_all(&mut rep, j_acts, &mut q);
  // Persisted Joint triggers drive_reconfig_padding capped at <= 16 slots per step (not 63 at once).
  let mut padded_slots: Vec<Slot> = q
    .iter()
    .filter_map(|env| match env.msg {
      Msg::RecordReq { slot, .. } => Some(slot),
      _ => None,
    })
    .collect();
  padded_slots.sort_unstable();
  padded_slots.dedup();
  assert_eq!(
    padded_slots.len(),
    16,
    "padding must be capped at 16 slots per step, got {:?}",
    padded_slots.len()
  );

  // Read barrier retransmit must skip SendReq once quorum is already satisfied.
  let mut r_rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let (rid, _) = r_rep.begin_read_barrier()?;
  let inc = r_rep.incarnation();
  // Peer b replies with higher watermark Slot(5) -> quorum reached, waiting only on local commit.
  assert!(
    r_rep
      .on_read_reply(
        b,
        ReadReply {
          read_id: rid,
          reader_incarnation: inc,
          high_water: Slot(5),
        },
      )
      .is_empty()
  );
  let retransmit = r_rep.retransmit_read_barriers();
  assert!(
    !retransmit
      .iter()
      .any(|act| matches!(act, ReadAction::SendReq { .. })),
    "retransmit_read_barriers must skip SendReq once all groups reached quorum: {retransmit:?}"
  );
  OK
}

#[test]
fn cs1_32_snapshot_with_origin_watermarks_merges_duplicates() -> Void {
  let (n1, n2) = (NodeId(1), NodeId(2));
  let snap = Snapshot::new(Slot(5), b"state".to_vec()).with_origin_watermarks(vec![
    (n2, 1, 9),
    (n1, 1, 5),
    (n1, 2, 3),
    (n1, 2, 7),
    (n2, 1, 4),
  ]);
  assert!(snap.verify(), "merged origin watermarks must pass verify()");
  assert_eq!(snap.origin_watermarks, vec![(n1, 2, 7), (n2, 1, 9)]);
  OK
}

#[test]
fn gv6_63_pipeline_tuner_adapts_window_on_saturation_and_distress() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let mut q = VecDeque::new();
  assert_eq!(rep.pipeline_window(), 1);
  assert!(!rep.is_pipeline_saturated());

  // Proposing 1 slot saturates window=1 -> ramps to 2; commit Slot(0) cleanly without retransmit.
  let (k0, a0) = rep.propose(b"slot-0".to_vec())?;
  let _ = ack_all(&mut rep, a0, &mut q);
  assert_eq!(rep.pipeline_window(), 2);

  let dec0_acts = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: k0,
        payload: b"slot-0".to_vec(),
      },
    },
  }))?;
  let _ = ack_all(&mut rep, dec0_acts, &mut q);

  // Advance past unit_tick=2 with no active proposers (no distress), then saturate window=2 -> ramps to 4.
  for _ in 0..2 {
    let t_acts = rep.step(Input::Tick)?;
    let _ = ack_all(&mut rep, t_acts, &mut q);
  }
  let (_, a1) = rep.propose(b"slot-1".to_vec())?;
  let _ = ack_all(&mut rep, a1, &mut q);
  let (_, a2) = rep.propose(b"slot-2".to_vec())?;
  let _ = ack_all(&mut rep, a2, &mut q);
  assert_eq!(rep.pipeline_window(), 4);
  assert!(!rep.is_pipeline_saturated());

  // Trigger retransmit distress -> further saturation must NOT expand window while distressed.
  for _ in 0..2 {
    let t_acts = rep.step(Input::Tick)?;
    let _ = ack_all(&mut rep, t_acts, &mut q);
  }
  let (_, a3) = rep.propose(b"slot-3".to_vec())?;
  let _ = ack_all(&mut rep, a3, &mut q);
  let (_, a4) = rep.propose(b"slot-4".to_vec())?;
  let _ = ack_all(&mut rep, a4, &mut q);
  assert_eq!(rep.pipeline_window(), 4);
  assert!(rep.is_pipeline_saturated());
  OK
}
