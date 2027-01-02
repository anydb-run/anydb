use std::collections::BTreeSet;

use aok::{OK, Void};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, PersistId, PersistMode,
  Proposal, Replica, Slot, Snapshot, Summary, ValueKey,
};

use super::{
  ack::{ack_all, all_envelopes},
  common::{ReconfigSim, cfg_for},
};

fn first_pid(acts: &[Action]) -> PersistId {
  acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { id, .. } => Some(*id),
      _ => None,
    })
    .unwrap()
}

fn step_decided(
  rep: &mut Replica,
  from: NodeId,
  to: NodeId,
  slot: Slot,
  seq: u64,
  payload: &[u8],
) -> Void {
  let acts = rep.step(Input::Msg(Envelope {
    from,
    to,
    msg: Msg::Decided {
      slot,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: from,
          incarnation: 0,
          seq,
        },
        payload: payload.to_vec(),
      },
    },
  }))?;
  let _ = ack_all(rep, acts, &mut Vec::new());
  OK
}

pub fn has_slot_req(acts: &[Action], slot: Slot, cfg_only: bool) -> bool {
  all_envelopes(acts).into_iter().any(|env| {
    matches!(
      &env.msg,
      Msg::RecordReq { slot: s, proposal, .. }
        if *s == slot
          && if cfg_only {
            ConfigCmd::is_config_payload(&proposal.payload)
          } else {
            ConfigCmd::is_noop_payload(&proposal.payload)
          }
    )
  })
}

#[test]
fn ar21_01_joint_at_slot0_with_uncommitted_slot1_converges_via_cfg_lag() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.isolate(&[c], &[a, b]);

  // B holds uncommitted Slot(1) = v2.
  let b_s1 = sim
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
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: c,
            incarnation: 0,
            seq: 11,
          },
          payload: b"v2-after-unpersisted".to_vec(),
        },
      },
    }))?;
  sim.apply_act(b, b_s1);

  // Plan A: A initiates begin_reconfig([a, b]) at Slot(0); effective_slot = CFG_LAG so Slot(1) proceeds cleanly.
  let a_reconf = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .begin_reconfig(vec![a, b])?;
  assert!(has_slot_req(&a_reconf, Slot(0), true));
  sim.apply_act(a, a_reconf);

  sim.settle(20);
  assert_eq!(
    sim.decided_by_slot[&Slot(1)],
    BTreeSet::from([b"v2-after-unpersisted".to_vec()])
  );
  for id in [a, b] {
    assert!(!sim.replica_map[&id].is_fenced());
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b]);
    sim.restart(id);
    assert_eq!(sim.replica_map[&id].committed_cfg().cfg_epoch, 2);
    assert_eq!(sim.replica_map[&id].member_li(), &[a, b]);
  }
  OK
}

#[test]
fn ar21_02_stale_record_reply_ignored_without_aborting_proposer_or_reject() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(b, &[a, b, c]))?;

  // Start non-config proposal at Slot(0) first, then populate Slot(1).
  let (_own_key, p0_acts) = rep.propose(b"app-op-0".to_vec())?;
  let _ = ack_all(&mut rep, p0_acts, &mut Vec::new());
  step_decided(&mut rep, a, b, Slot(1), 1, b"slot1-above")?;
  let foreign = Proposal {
    priority: LEADER_PRIORITY - 2,
    key: ValueKey {
      origin: c,
      incarnation: 0,
      seq: 2,
    },
    payload: b"contender-op".to_vec(),
  };
  let alt = Proposal {
    priority: LEADER_PRIORITY - 1,
    key: ValueKey {
      origin: a,
      incarnation: 0,
      seq: 3,
    },
    payload: b"alt-op".to_vec(),
  };
  let step_inputs = [
    (4_u32, foreign.clone(), None),
    (5_u32, foreign.clone(), Some(foreign.clone())),
    (6_u32, foreign.clone(), Some(alt.clone())),
    (7_u32, foreign, Some(alt.clone())),
  ];
  for (s, first, prev_agg) in step_inputs {
    let acts = rep.step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: s,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: s,
          first: Some(first),
          prev_agg,
        },
      },
    }))?;
    let _ = ack_all(&mut rep, acts, &mut Vec::new());
  }
  assert_eq!(rep.committed_slot(), None);

  // Deliver stale RecordReply(req_step=4, step=4, first=Joint) while proposer is at step 8.
  let joint_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: a,
      incarnation: 0,
      seq: 9,
    },
    payload: ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    }
    .encode(),
  };
  let stale_acts = rep.step(Input::Msg(Envelope {
    from: a,
    to: b,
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
    "stale step-4 RecordReply at step 8 must emit zero actions, got {stale_acts:?}"
  );

  // Also verify step-8 proposer is intact by completing step 8 -> 9 -> 10 to Commit.
  let mut committed = Vec::new();
  let alt_low = Proposal { priority: 0, ..alt };
  for (s, prev_agg) in [
    (8_u32, None),
    (9_u32, Some(alt_low.clone())),
    (10_u32, Some(alt_low.clone())),
  ] {
    let acts = rep.step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: s,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: s,
          first: Some(alt_low.clone()),
          prev_agg,
        },
      },
    }))?;
    committed.extend(ack_all(&mut rep, acts, &mut Vec::new()));
  }
  assert!(
    committed.iter().any(|act| matches!(
      act,
      Action::Commit { slot: Slot(0), payload, .. } if payload == b"alt-op"
    )),
    "proposer at step 8 must remain intact and commit Slot(0), got {committed:?}"
  );
  OK
}

#[test]
fn ar21_03_ctrl_frame_validation_and_const_noop() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let noop = ConfigCmd::encode_noop();
  assert_eq!(noop.len(), 13);
  assert_eq!(&noop[..8], b"\0QPXCFG2");
  assert_eq!(noop[8], 3);
  assert_eq!(&noop[9..13], &quepaxa_io::crc32(&noop[..9]).to_le_bytes());
  assert!(ConfigCmd::is_noop_payload(&noop));
  assert!(ConfigCmd::is_reserved_payload(&noop));
  assert!(!ConfigCmd::is_config_payload(&noop));

  let joint = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b],
    new_li: vec![a, b, c],
  }
  .encode();
  assert!(ConfigCmd::is_config_payload(&joint));
  assert!(ConfigCmd::is_reserved_payload(&joint));
  assert!(!ConfigCmd::is_noop_payload(&joint));

  let finalize = ConfigCmd::Finalize {
    cfg_epoch: 2,
    new_li: vec![a, b, c],
  }
  .encode();
  assert!(ConfigCmd::is_config_payload(&finalize));
  assert!(ConfigCmd::is_reserved_payload(&finalize));

  let mut dup_members = b"\0QPXCFG2\x02".to_vec();
  dup_members.extend_from_slice(&2_u64.to_le_bytes());
  dup_members.extend_from_slice(&2_u16.to_le_bytes());
  dup_members.extend_from_slice(&a.0.to_le_bytes());
  dup_members.extend_from_slice(&a.0.to_le_bytes());
  let dup_crc = quepaxa_io::crc32(&dup_members);
  dup_members.extend_from_slice(&dup_crc.to_le_bytes());
  assert!(!ConfigCmd::is_config_payload(&dup_members));
  assert!(!ConfigCmd::is_reserved_payload(&dup_members));
  assert_eq!(ConfigCmd::decode(&dup_members), None);

  let mut unsorted_members = b"\0QPXCFG2\x02".to_vec();
  unsorted_members.extend_from_slice(&2_u64.to_le_bytes());
  unsorted_members.extend_from_slice(&2_u16.to_le_bytes());
  unsorted_members.extend_from_slice(&c.0.to_le_bytes());
  unsorted_members.extend_from_slice(&a.0.to_le_bytes());
  let unsorted_crc = quepaxa_io::crc32(&unsorted_members);
  unsorted_members.extend_from_slice(&unsorted_crc.to_le_bytes());
  assert!(!ConfigCmd::is_config_payload(&unsorted_members));
  assert!(!ConfigCmd::is_reserved_payload(&unsorted_members));
  assert_eq!(ConfigCmd::decode(&unsorted_members), None);

  let mut zero_members = b"\0QPXCFG2\x02".to_vec();
  zero_members.extend_from_slice(&2_u64.to_le_bytes());
  zero_members.extend_from_slice(&0_u16.to_le_bytes());
  let zero_crc = quepaxa_io::crc32(&zero_members);
  zero_members.extend_from_slice(&zero_crc.to_le_bytes());
  assert!(!ConfigCmd::is_config_payload(&zero_members));
  assert_eq!(ConfigCmd::decode(&zero_members), None);

  let mut trailing = finalize;
  trailing.truncate(trailing.len() - 4);
  trailing.push(0);
  let trailing_crc = quepaxa_io::crc32(&trailing);
  trailing.extend_from_slice(&trailing_crc.to_le_bytes());
  assert!(!ConfigCmd::is_config_payload(&trailing));
  assert!(!ConfigCmd::is_reserved_payload(&trailing));
  assert_eq!(ConfigCmd::decode(&trailing), None);
  assert_eq!(ConfigCmd::decode(&noop), None);

  let mut tampered = noop;
  tampered[0] ^= 0x01;
  assert!(!ConfigCmd::is_noop_payload(&tampered));
  assert!(!ConfigCmd::is_reserved_payload(&tampered));

  let mut bad_kind = b"\0QPXCFG2\x7f00000000".to_vec();
  let crc = quepaxa_io::crc32(&bad_kind);
  bad_kind.extend_from_slice(&crc.to_le_bytes());
  assert!(!ConfigCmd::is_reserved_payload(&bad_kind));
  assert!(!ConfigCmd::is_reserved_payload(b"normal-app-payload"));

  // Legacy v1 control frames (`\0QPXCFG1`) must never be accepted even with a valid CRC32C tail.
  let mut legacy_noop = b"\0QPXCFG1\x03".to_vec();
  legacy_noop.extend_from_slice(&quepaxa_io::crc32(&legacy_noop).to_le_bytes());
  assert!(!ConfigCmd::is_noop_payload(&legacy_noop));
  assert!(!ConfigCmd::is_reserved_payload(&legacy_noop));
  assert_eq!(ConfigCmd::decode(&legacy_noop), None);

  let mut legacy_finalize = b"\0QPXCFG1\x02".to_vec();
  legacy_finalize.extend_from_slice(&2_u64.to_le_bytes());
  legacy_finalize.extend_from_slice(&1_u16.to_le_bytes());
  legacy_finalize.extend_from_slice(&a.0.to_le_bytes());
  legacy_finalize.extend_from_slice(&quepaxa_io::crc32(&legacy_finalize).to_le_bytes());
  assert!(!ConfigCmd::is_config_payload(&legacy_finalize));
  assert!(!ConfigCmd::is_reserved_payload(&legacy_finalize));
  assert_eq!(ConfigCmd::decode(&legacy_finalize), None);
  OK
}

#[test]
fn ar31_03_step_persisted_with_accounts_drain_before_reconfig() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));

  // `step_persisted_with` passes exact prior `emitted_persists` to `can_drive_reconfig`.
  for allow_reconfig in [false, true] {
    let mut r2 = Replica::new(cfg_for(a, &[a, b, c]))?;
    step_decided(&mut r2, b, a, Slot(2), 2, b"slot-2")?;
    assert!(!r2.add_learner(d)?.is_empty());
    let hb_acts = r2.step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::Heartbeat {
        sender: d,
        committed_slot: Some(Slot(2)),
      },
    }))?;
    let _ = ack_all(&mut r2, hb_acts, &mut Vec::new());
    let reconf_acts = r2.begin_reconfig(vec![a, b, d])?;
    let _ = ack_all(&mut r2, reconf_acts, &mut Vec::new());
    let snap = Snapshot::new(Slot(1), b"snap-0-1".to_vec());
    let snap_pid = first_pid(&r2.step(Input::InstallSnapshot(snap))?);

    let mut snap_emitted = None;
    let snap_out = r2.step_persisted_with(snap_pid, |emitted| {
      snap_emitted = Some(emitted);
      false
    })?;
    assert_eq!(snap_emitted, Some(1));
    let drain_pid = first_pid(&snap_out);
    let mut commit_emitted = None;
    let commit_out = r2.step_persisted_with(drain_pid, |emitted| {
      commit_emitted = Some(emitted);
      allow_reconfig
    })?;
    assert_eq!(commit_emitted, Some(0));
    assert_eq!(has_slot_req(&commit_out, Slot(3), true), allow_reconfig);
  }
  OK
}

#[test]
fn cs2_02_step_env_and_needs_persist_gating() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let hb = Msg::Heartbeat {
    sender: d,
    committed_slot: None,
  };
  let catch_req = Msg::CatchUpReq { from_slot: Slot(0) };
  let sample_proposal = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 1,
    },
    payload: b"app-payload".to_vec(),
  };

  assert!(!rep.needs_persist_for_env(&hb));
  assert!(!rep.needs_persist_for_env(&catch_req));
  assert!(Replica::can_defer_reconfig_for_env(&hb));
  assert!(Replica::can_defer_reconfig_for_env(&catch_req));
  for msg in [
    Msg::RecordReq {
      slot: Slot(0),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: sample_proposal.clone(),
    },
    Msg::RecordReply {
      slot: Slot(0),
      req_step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      summary: Summary {
        step: FIRST_STEP,
        first: None,
        prev_agg: None,
      },
    },
    Msg::Decided {
      slot: Slot(0),
      proposal: sample_proposal.clone(),
    },
    Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: None,
    },
  ] {
    assert!(rep.needs_persist_for_env(&msg));
    assert!(!Replica::can_defer_reconfig_for_env(&msg));
  }

  let _ = rep.begin_reconfig(vec![a, b, d])?;
  assert!(rep.needs_persist_for_env(&hb));
  assert!(rep.needs_persist_for_env(&catch_req));
  assert!(Replica::can_defer_reconfig_for_env(&hb));
  assert!(Replica::can_defer_reconfig_for_env(&catch_req));

  let hb_env = Envelope {
    from: d,
    to: a,
    msg: hb.clone(),
  };
  let deferred = rep.step_env(hb_env.clone(), false)?;
  assert!(
    !deferred
      .iter()
      .any(|act| matches!(act, Action::Persist { .. })),
    "deferred heartbeat must not emit persist, got {deferred:?}"
  );
  let driven = rep.step_env(hb_env, true)?;
  assert!(
    driven
      .iter()
      .any(|act| matches!(act, Action::Persist { .. })),
    "driven heartbeat must persist Joint config, got {driven:?}"
  );
  assert!(has_slot_req(&driven, Slot(0), true));
  let _ = ack_all(&mut rep, driven, &mut Vec::new());

  let decided = rep.step_env(
    Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: 0,
          key: ValueKey {
            origin: a,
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
    },
    true,
  )?;
  let _ = ack_all(&mut rep, decided, &mut Vec::new());
  assert!(rep.has_pending_effective_config());
  assert!(rep.needs_persist_for_env(&hb));

  let pending_out = rep.step_env(
    Envelope {
      from: d,
      to: a,
      msg: hb,
    },
    false,
  )?;
  assert!(
    !pending_out
      .iter()
      .any(|act| matches!(act, Action::Persist { .. })),
    "pending effective config heartbeat with deferral must not emit persist, got {pending_out:?}"
  );
  OK
}

#[test]
fn cs2_02_duplicate_decided_while_unpersisted_emits_no_empty_persist_barrier() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;
  let env = Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 1,
        },
        payload: b"barrier-value".to_vec(),
      },
    },
  };
  let first = rep.step_env(env.clone(), true)?;
  let first_pid = first_pid(&first);
  let second = rep.step_env(env.clone(), true)?;
  assert!(
    second.is_empty(),
    "duplicate Decided while slot unpersisted must not emit empty persist barrier or premature commit, got {second:?}"
  );
  let committed = rep.step(Input::Persisted(first_pid))?;
  assert!(
    committed
      .iter()
      .any(|act| matches!(act, Action::Commit { slot: Slot(0), .. })),
    "original Persist ack must commit Slot(0), got {committed:?}"
  );
  let third = rep.step_env(env, true)?;
  assert!(
    !third
      .iter()
      .any(|act| matches!(act, Action::Persist { .. })),
    "duplicate Decided after persistence ack must not emit persist, got {third:?}"
  );
  OK
}
