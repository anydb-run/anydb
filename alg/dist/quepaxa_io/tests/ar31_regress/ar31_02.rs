use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, Proposal, Replica, Slot,
  Summary, ValueKey,
};

use super::{ack_all, all_envelopes, cfg_for};

#[test]
fn ar31_02_step8_non_cfg_proposer_accepts_same_step_joint_reply_without_hint() {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(b, &[a, b, c])).unwrap();
  let mut disk = Vec::new();

  // Start a normal non-config proposal at Slot(0) and commit Slot(1) so has_slot_above(Slot(0)) is true.
  let (_, p_acts) = rep.propose(b"app-op-0".to_vec()).unwrap();
  let _ = ack_all(&mut rep, p_acts, &mut disk);
  let dec1 = rep
    .step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: a,
            incarnation: 0,
            seq: 1,
          },
          payload: b"slot1-above".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, dec1, &mut disk);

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
  for (s, first, prev_agg) in [
    (4_u32, foreign.clone(), None),
    (5_u32, foreign.clone(), Some(foreign.clone())),
    (6_u32, foreign.clone(), Some(alt.clone())),
    (7_u32, foreign, Some(alt.clone())),
  ] {
    let acts = rep
      .step(Input::Msg(Envelope {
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
      }))
      .unwrap();
    let _ = ack_all(&mut rep, acts, &mut disk);
  }

  // Proposer is now at step = 8 with higher slots decided.
  // Deliver same-step RecordReply(req_step=8, step=8, first=Joint): must advance normally without
  // amplifying CatchUpReply.
  let joint = Proposal {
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
  let step8_acts = rep
    .step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: 8,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: 8,
          first: Some(joint.clone()),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let envs = all_envelopes(&step8_acts);
  assert!(
    !envs
      .iter()
      .any(|e| matches!(e.msg, Msg::CatchUpReply { .. })),
    "step = 8 non-cfg proposer must not amplify CatchUpReply: {envs:?}"
  );
  let _ = ack_all(&mut rep, step8_acts, &mut disk);

  // Finish steps 9 -> 10 to prove proposer converged normally through step = 8.
  let mut committed = Vec::new();
  let joint_low = Proposal {
    priority: 0,
    ..joint
  };
  for (s, prev_agg) in [(9_u32, None), (10_u32, Some(joint_low.clone()))] {
    let acts = rep
      .step(Input::Msg(Envelope {
        from: a,
        to: b,
        msg: Msg::RecordReply {
          slot: Slot(0),
          req_step: s,
          cfg_epoch: 0,
          req_incarnation: 1,
          summary: Summary {
            step: s,
            first: Some(joint_low.clone()),
            prev_agg,
          },
        },
      }))
      .unwrap();
    committed.extend(ack_all(&mut rep, acts, &mut disk));
  }
  assert!(
    committed
      .iter()
      .any(|act| matches!(act, Action::ConfigChanged { .. })),
    "step = 8 proposer must advance and commit Joint at Slot(0), got {committed:?}"
  );
  assert!(rep.committed_slot() >= Some(Slot(1)));
}

#[test]
fn ar31_02_step8_strictly_selects_highest_priority_regardless_of_noop() {
  let (a, b, c, d, e) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));
  let mut rep = Replica::new(cfg_for(b, &[a, b, c, d, e])).unwrap();
  let mut disk = Vec::new();

  // Seed uncommitted Slot(0) and higher decided Slot(1) so gap_cfg_filter enables SuppressFollower.
  let req0 = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(0),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 100,
          key: ValueKey {
            origin: c,
            incarnation: 0,
            seq: 1,
          },
          payload: b"v1".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, req0, &mut disk);
  let dec1 = rep
    .step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: a,
            incarnation: 0,
            seq: 1,
          },
          payload: b"above".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, dec1, &mut disk);

  // Wait > 2 * retransmit_tick to start gap proposer on Slot(0).
  for _ in 0..5 {
    let t_acts = rep.step(Input::Tick).unwrap();
    let _ = ack_all(&mut rep, t_acts, &mut disk);
  }

  // Advance gap proposer from step 4 -> 5 -> 6 -> 7 -> 8 with contender v1.
  let v1_mid = Proposal {
    priority: 100,
    key: ValueKey {
      origin: c,
      incarnation: 0,
      seq: 1,
    },
    payload: b"v1".to_vec(),
  };
  let alt = Proposal {
    priority: 200,
    key: ValueKey {
      origin: d,
      incarnation: 0,
      seq: 2,
    },
    payload: b"alt".to_vec(),
  };
  for (s, first_p, prev) in [
    (4_u32, v1_mid.clone(), None),
    (5_u32, v1_mid.clone(), Some(v1_mid.clone())),
    (6_u32, v1_mid.clone(), Some(alt.clone())),
    (7_u32, v1_mid.clone(), Some(alt)),
  ] {
    for from in [c, d] {
      let acts = rep
        .step(Input::Msg(Envelope {
          from,
          to: b,
          msg: Msg::RecordReply {
            slot: Slot(0),
            req_step: s,
            cfg_epoch: 0,
            req_incarnation: 1,
            summary: Summary {
              step: s,
              first: Some(first_p.clone()),
              prev_agg: prev.clone(),
            },
          },
        }))
        .unwrap();
      let _ = ack_all(&mut rep, acts, &mut disk);
    }
  }

  // At step = 8, deliver NOOP(LEADER_PRIORITY) from C and Joint(LEADER_PRIORITY - 1) from D.
  // Standard Algorithm 4 max(first) must choose NOOP over both Joint and alt, never demoting NOOP.
  let noop_hi = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 9,
    },
    payload: ConfigCmd::encode_noop(),
  };
  let joint_lo = Proposal {
    priority: LEADER_PRIORITY - 1,
    key: ValueKey {
      origin: a,
      incarnation: 0,
      seq: 10,
    },
    payload: ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![a, b, c, d, e],
      new_li: vec![a, b, c, d],
    }
    .encode(),
  };
  let r8_c = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: 8,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: 8,
          first: Some(noop_hi),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, r8_c, &mut disk);

  let r8_d = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: 8,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: 8,
          first: Some(joint_lo),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let step9_envs = all_envelopes(&r8_d);
  assert!(
    step9_envs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(0),
        step: 9,
        proposal,
        ..
      } if ConfigCmd::is_noop_payload(&proposal.payload)
    )),
    "at step = 8, highest-priority NOOP must beat Joint via standard max(first), got {step9_envs:?}"
  );
}

#[test]
fn ar61_01_gap_proposer_adopts_highest_priority_joint_without_suppression() {
  let (a, b, c, d, e, f, g) = (
    NodeId(1),
    NodeId(2),
    NodeId(3),
    NodeId(4),
    NodeId(5),
    NodeId(6),
    NodeId(7),
  );
  let mut rep = Replica::new(cfg_for(b, &[a, b, c, d, e, f, g])).unwrap();
  let mut disk = Vec::new();

  // Seed register_map[0] with NOOP so drive_gap_slot initializes working = NOOP.
  let r0 = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(0),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: c,
            incarnation: 0,
            seq: 10,
          },
          payload: ConfigCmd::encode_noop(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, r0, &mut disk);

  for _ in 0..5 {
    let t_acts = rep.step(Input::Tick).unwrap();
    let _ = ack_all(&mut rep, t_acts, &mut disk);
  }

  // Receive (500, valid-v1) first, then higher-priority (900, Joint), then Slot(1) Decided.
  let v1_key = ValueKey {
    origin: c,
    incarnation: 0,
    seq: 11,
  };
  let rc_v1 = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: Some(Proposal {
            priority: 500,
            key: v1_key,
            payload: b"valid-v1".to_vec(),
          }),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, rc_v1, &mut disk);

  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c, d, e, f, g],
    new_li: vec![a, b, c, d, e, f],
  }
  .encode();
  let joint_key = ValueKey {
    origin: a,
    incarnation: 0,
    seq: 12,
  };
  let joint_900 = Proposal {
    priority: 900,
    key: joint_key,
    payload: joint_payload.clone(),
  };
  let rd = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: Some(joint_900),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, rd, &mut disk);

  // Higher active Slot(1) must NOT suppress (900, Joint) in FIRST_STEP max(first).
  let dec1 = rep
    .step(Input::Msg(Envelope {
      from: e,
      to: b,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: e,
            incarnation: 0,
            seq: 20,
          },
          payload: b"slot1-op".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, dec1, &mut disk);

  // 4th vote (NOOP) completes FIRST_STEP quorum: Algorithm 4 max(first) must adopt (900, Joint).
  let re = rep
    .step(Input::Msg(Envelope {
      from: e,
      to: b,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: Some(Proposal {
            priority: 10,
            key: ValueKey {
              origin: e,
              incarnation: 0,
              seq: 21,
            },
            payload: ConfigCmd::encode_noop(),
          }),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let step5_envs = all_envelopes(&re);
  assert!(
    step5_envs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(0),
        step: 5,
        proposal,
        ..
      } if proposal.key == joint_key && proposal.payload == joint_payload
    )),
    "Algorithm 4 max(first) must adopt (900, Joint), got {step5_envs:?}"
  );
  let _ = ack_all(&mut rep, re, &mut disk);

  // Complete steps 5 -> 6 and assert Slot(0) decides Joint cleanly.
  let joint_working = Proposal {
    priority: 0,
    key: joint_key,
    payload: joint_payload.clone(),
  };
  let mut final_acts = Vec::new();
  for (s, prev_agg) in [(5_u32, None), (6_u32, Some(joint_working.clone()))] {
    for from in [c, d, e] {
      let acts = rep
        .step(Input::Msg(Envelope {
          from,
          to: b,
          msg: Msg::RecordReply {
            slot: Slot(0),
            req_step: s,
            cfg_epoch: 0,
            req_incarnation: 1,
            summary: Summary {
              step: s,
              first: Some(joint_working.clone()),
              prev_agg: prev_agg.clone(),
            },
          },
        }))
        .unwrap();
      final_acts.extend(ack_all(&mut rep, acts, &mut disk));
    }
  }
  assert!(
    final_acts
      .iter()
      .any(|act| matches!(act, Action::ConfigChanged { .. })),
    "Slot(0) must commit Joint rather than discarding it, got {final_acts:?}"
  );
}
