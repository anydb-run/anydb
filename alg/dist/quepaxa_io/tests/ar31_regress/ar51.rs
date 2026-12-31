use std::collections::{BTreeSet, VecDeque};

use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, PersistMode,
  PersistRecord, Proposal, Replica, Slot, Summary, ValueKey,
};

use super::{ack_all, all_envelopes, cfg_for};

#[test]
fn plan_a_ar51_01_5plus3_cfg_lag_prevents_split_brain_and_converges() {
  let (n1, n2, n3, n4, n5, n6, n7, n8) = (
    NodeId(1),
    NodeId(2),
    NodeId(3),
    NodeId(4),
    NodeId(5),
    NodeId(6),
    NodeId(7),
    NodeId(8),
  );
  let old_li = [n1, n2, n3, n4, n5];
  let new_li = vec![n1, n2, n6, n7, n8];
  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: old_li.to_vec(),
    new_li,
  }
  .encode();
  let joint = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: n3,
      incarnation: 0,
      seq: 1,
    },
    payload: joint_payload.clone(),
  };
  let dec0_msg = Msg::Decided {
    slot: Slot(0),
    proposal: Proposal {
      priority: LEADER_PRIORITY,
      key: ValueKey {
        origin: n1,
        incarnation: 0,
        seq: 1,
      },
      payload: b"v0".to_vec(),
    },
  };

  // N2 receives Decided(0), RecordReq(1, Joint), and RecordReq(3, v3).
  // Under Plan A (effective_slot = 1 + CFG_LAG), N2 never drops Joint in gap recovery:
  // standard Algorithm 4 max(first) adopts Joint at step = 5 cleanly under cfg_epoch = 0.
  let mut rep2 = Replica::new(cfg_for(n2, &old_li)).unwrap();
  let mut disk2 = Vec::new();
  let d0 = rep2
    .step(Input::Msg(Envelope {
      from: n1,
      to: n2,
      msg: dec0_msg.clone(),
    }))
    .unwrap();
  let _ = ack_all(&mut rep2, d0, &mut disk2);

  let j1 = rep2
    .step(Input::Msg(Envelope {
      from: n3,
      to: n2,
      msg: Msg::RecordReq {
        slot: Slot(1),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: joint.clone(),
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep2, j1, &mut disk2);

  let r3 = rep2
    .step(Input::Msg(Envelope {
      from: n4,
      to: n2,
      msg: Msg::RecordReq {
        slot: Slot(3),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: n4,
            incarnation: 0,
            seq: 1,
          },
          payload: b"v3".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep2, r3, &mut disk2);

  for _ in 0..6 {
    let ticks = rep2.step(Input::Tick).unwrap();
    let _ = ack_all(&mut rep2, ticks, &mut disk2);
  }
  let noop_prop = Proposal {
    priority: 0,
    key: ValueKey {
      origin: n4,
      incarnation: 0,
      seq: 2,
    },
    payload: ConfigCmd::encode_noop(),
  };
  let mut step5_envs = Vec::new();
  for from in [n4, n5] {
    let acts = rep2
      .step(Input::Msg(Envelope {
        from,
        to: n2,
        msg: Msg::RecordReply {
          slot: Slot(1),
          req_step: FIRST_STEP,
          cfg_epoch: 0,
          req_incarnation: 1,
          summary: Summary {
            step: FIRST_STEP,
            first: Some(noop_prop.clone()),
            prev_agg: None,
          },
        },
      }))
      .unwrap();
    let follow = ack_all(&mut rep2, acts, &mut disk2);
    step5_envs.extend(all_envelopes(&follow));
  }
  assert!(
    step5_envs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(1),
        step: 5,
        proposal,
        ..
      } if proposal.payload == joint_payload
    )),
    "N2 must adopt Joint from register[1].first via Algorithm 4 max(first): {step5_envs:?}"
  );

  // N4 holding Decided(Slot(3)) also accepts step = 5 Joint at Slot(1) under epoch 0
  // because effective_slot = 1 + CFG_LAG does not alter epochs of Slots 1..=64.
  let mut rep4 = Replica::new(cfg_for(n4, &old_li)).unwrap();
  let mut disk4 = Vec::new();
  let d3 = rep4
    .step(Input::Msg(Envelope {
      from: n5,
      to: n4,
      msg: Msg::Decided {
        slot: Slot(3),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: n5,
            incarnation: 0,
            seq: 3,
          },
          payload: b"v3-decided".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep4, d3, &mut disk4);
  let acc5 = rep4
    .step(Input::Msg(Envelope {
      from: n2,
      to: n4,
      msg: Msg::RecordReq {
        slot: Slot(1),
        step: 5,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: joint,
      },
    }))
    .unwrap();
  let acc5_follow = all_envelopes(&ack_all(&mut rep4, acc5, &mut disk4));
  assert!(acc5_follow.iter().any(|env| matches!(
    &env.msg,
    Msg::RecordReply {
      slot: Slot(1),
      req_step: 5,
      cfg_epoch: 0,
      ..
    }
  )));
}

#[test]
fn plan_a_ar61_01_fast_path_decided_config_not_discarded_by_gap_recovery() {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep_a = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let mut rep_b = Replica::new(cfg_for(b, &[a, b, c])).unwrap();
  let mut rep_c = Replica::new(cfg_for(c, &[a, b, c])).unwrap();
  let mut disk_a = Vec::new();
  let mut disk_b = Vec::new();
  let mut disk_c = Vec::new();

  // Add learner D and catch up empty frontier on A.
  let _ = rep_a.add_learner(d).unwrap();
  let hb_d = rep_a
    .step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
    }))
    .unwrap();
  let _ = ack_all(&mut rep_a, hb_d, &mut disk_a);

  // Leader A starts Joint at Slot(0) -> send RecordReq(0, FIRST_STEP, Joint) ONLY to B,
  // deliver B's RecordReply back to A (fast path 2/3 commits on A!), and isolate A before Decided.
  let begin_acts = rep_a.begin_reconfig(vec![a, b, d]).unwrap();
  let req_to_b = all_envelopes(&begin_acts)
    .into_iter()
    .find(|e| e.to == b && matches!(e.msg, Msg::RecordReq { slot: Slot(0), .. }))
    .expect("A must send RecordReq(0, Joint) to B");
  let _ = ack_all(&mut rep_a, begin_acts, &mut disk_a);

  let b_acts = rep_b.step(Input::Msg(req_to_b)).unwrap();
  let b_reply = all_envelopes(&b_acts)
    .into_iter()
    .chain(all_envelopes(&ack_all(&mut rep_b, b_acts, &mut disk_b)))
    .find(|e| e.to == a && matches!(e.msg, Msg::RecordReply { slot: Slot(0), .. }))
    .expect("B must reply RecordReply(0) to A");

  let a_commit_acts = rep_a.step(Input::Msg(b_reply)).unwrap();
  let _ = ack_all(&mut rep_a, a_commit_acts, &mut disk_a);
  assert_eq!(rep_a.latest_cfg().cfg_epoch, 1);
  assert_eq!(rep_a.latest_cfg().effective_slot, Slot(CFG_LAG));
  let a_decided = rep_a
    .export_checkpoint(None)
    .into_iter()
    .find_map(|r| match r {
      PersistRecord::Decided {
        slot: Slot(0),
        proposal,
      } => Some(proposal),
      _ => None,
    })
    .unwrap();

  // Meanwhile C only sees Decided(Slot(1)) above Slot(0). B and C heal together without A.
  let dec1 = Msg::Decided {
    slot: Slot(1),
    proposal: Proposal {
      priority: LEADER_PRIORITY,
      key: ValueKey {
        origin: c,
        incarnation: 0,
        seq: 1,
      },
      payload: b"above-s1".to_vec(),
    },
  };
  for (rep, disk) in [(&mut rep_b, &mut disk_b), (&mut rep_c, &mut disk_c)] {
    let acts = rep
      .step(Input::Msg(Envelope {
        from: c,
        to: rep.self_id(),
        msg: dec1.clone(),
      }))
      .unwrap();
    let _ = ack_all(rep, acts, disk);
  }

  let mut queue = VecDeque::new();
  for _ in 0..8 {
    for (rep, disk) in [(&mut rep_b, &mut disk_b), (&mut rep_c, &mut disk_c)] {
      let t = rep.step(Input::Tick).unwrap();
      let f = ack_all(rep, t, disk);
      queue.extend(all_envelopes(&f));
    }
    while let Some(env) = queue.pop_front() {
      let target = match env.to {
        x if x == b => (&mut rep_b, &mut disk_b),
        x if x == c => (&mut rep_c, &mut disk_c),
        _ => continue,
      };
      let acts = target.0.step(Input::Msg(env)).unwrap();
      queue.extend(all_envelopes(&acts));
      let f = ack_all(target.0, acts, target.1);
      queue.extend(all_envelopes(&f));
    }
  }

  assert!(rep_b.committed_slot().unwrap() >= Slot(1));
  assert!(rep_c.committed_slot().unwrap() >= Slot(1));
  assert_eq!(rep_b.latest_cfg().cfg_epoch, 1);
  assert_eq!(rep_c.latest_cfg().cfg_epoch, 1);
  let mut decided_s0 = BTreeSet::new();
  decided_s0.insert(a_decided.payload);
  for disk in [&disk_b, &disk_c] {
    let p = disk
      .iter()
      .find_map(|r| match r {
        PersistRecord::Decided {
          slot: Slot(0),
          proposal,
        } => Some(proposal.payload.clone()),
        _ => None,
      })
      .unwrap();
    decided_s0.insert(p);
  }
  assert_eq!(decided_s0.len(), 1, "AR61_01: Slot(0) must agree on Joint");
}

#[test]
fn plan_a_ar61_02_leader_unconditionally_adopts_higher_step_after_fast_reply() {
  let (a, b, c, n4, n5) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));

  // Leader A receives 1 fast reply from B, then step=5 reply from C.
  let mut rep5 = Replica::new(cfg_for(a, &[a, b, c, n4, n5])).unwrap();
  let mut disk5 = Vec::new();
  let (k5, p5) = rep5.propose(b"leader-v1".to_vec()).unwrap();
  let _ = ack_all(&mut rep5, p5, &mut disk5);

  let fast_b = rep5
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: Some(Proposal {
            priority: LEADER_PRIORITY,
            key: k5,
            payload: b"leader-v1".to_vec(),
          }),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep5, fast_b, &mut disk5);

  // C already saw step=5 prev_agg = recovered-v2 -> sends step=5 RecordReply to A.
  // Algorithm 4 requires A to jump unconditionally to step=5 adopting recovered-v2.
  let alt = Proposal {
    priority: 0,
    key: ValueKey {
      origin: c,
      incarnation: 0,
      seq: 9,
    },
    payload: b"recovered-v2".to_vec(),
  };
  let jump_c = rep5
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: 5,
          first: Some(alt.clone()),
          prev_agg: Some(alt.clone()),
        },
      },
    }))
    .unwrap();
  let jump_envs = all_envelopes(&ack_all(&mut rep5, jump_c, &mut disk5));
  assert!(
    jump_envs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(0),
        step: 5,
        proposal,
        ..
      } if proposal.key == alt.key && proposal.payload == b"recovered-v2"
    )),
    "AR61_02: Leader must unconditionally adopt reply.step > self.step, got {jump_envs:?}"
  );
}

#[test]
fn plan_a_rl4_02_clean_disk_rejoin_raises_incarnation_and_rejects_stale() {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep_a = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let mut disk_a = Vec::new();
  assert_eq!(rep_a.incarnation(), 1);

  // Commit Slot(0) from A (inc=1, seq=1) and Slot(1) from B (inc=1, seq=1).
  let (k0, p0) = rep_a.propose(b"a-inc1-s1".to_vec()).unwrap();
  assert_eq!(k0.incarnation, 1);
  assert_eq!(k0.seq, 1);
  let _ = ack_all(&mut rep_a, p0, &mut disk_a);

  let d0 = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: k0,
          payload: b"a-inc1-s1".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep_a, d0, &mut disk_a);
  let d1 = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: b,
            incarnation: 1,
            seq: 1,
          },
          payload: b"b-inc1-s1".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep_a, d1, &mut disk_a);
  let d2 = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(2),
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: b,
            incarnation: 2,
            seq: 1,
          },
          payload: b"b-inc2-s1".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep_a, d2, &mut disk_a);

  // Compact through Slot(2) -> Snapshot preserves origin_watermarks [(A, 1, 1), (B, 2, 1)].
  let (snap, comp_act) = rep_a.compact_through(Slot(2), b"snap-2".to_vec()).unwrap();
  assert!(snap.origin_watermarks.contains(&(a, 1, 1)));
  assert!(snap.origin_watermarks.contains(&(b, 2, 1)));
  if let Action::Persist {
    id, mode, records, ..
  } = comp_act
  {
    assert_eq!(mode, PersistMode::Replace);
    assert!(!records.is_empty());
    let _ = rep_a.step(Input::Persisted(id)).unwrap();
  }

  // Clean-disk rejoin replica A receives snapshot -> incarnation automatically jumps to 2 (next_seq=1).
  let mut rejoined_a = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let inst = rejoined_a
    .step(Input::InstallSnapshot(snap.clone()))
    .unwrap();
  let mut disk_rejoin = Vec::new();
  let _ = ack_all(&mut rejoined_a, inst, &mut disk_rejoin);
  assert_eq!(rejoined_a.incarnation(), 2);

  let (k_new, p_new) = rejoined_a.propose(b"a-inc2-s1".to_vec()).unwrap();
  assert_eq!(k_new.incarnation, 2);
  assert_eq!(k_new.seq, 1);
  assert_ne!(k0, k_new);
  let _ = ack_all(&mut rejoined_a, p_new, &mut disk_rejoin);

  // On rep_a (with snap_watermarks (B, 2, 1)), stale (B, inc=1, seq=1) RecordReq is rejected,
  // while fresh (B, inc=2, seq=2) RecordReq at Slot(3) is accepted cleanly (`UR1_03`).
  let stale_b = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(3),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: b,
            incarnation: 1,
            seq: 1,
          },
          payload: b"stale-b".to_vec(),
        },
      },
    }))
    .unwrap();
  assert!(
    stale_b.is_empty(),
    "stale incarnation RecordReq must be rejected: {stale_b:?}"
  );

  let fresh_b = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(3),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 2,
        proposal: Proposal {
          priority: 10,
          key: ValueKey {
            origin: b,
            incarnation: 2,
            seq: 2,
          },
          payload: b"fresh-b".to_vec(),
        },
      },
    }))
    .unwrap();
  let fresh_envs = all_envelopes(&fresh_b);
  assert!(fresh_envs.iter().any(|e| matches!(
    e.msg,
    Msg::RecordReply {
      slot: Slot(3),
      req_step: FIRST_STEP,
      ..
    }
  )));

  // Crash recovery on rejoined_a raises incarnation above persisted PersistRecord::Incarnation(2) -> 3.
  let rec = Replica::recover(cfg_for(a, &[a, b, c]), &disk_rejoin, 50).unwrap();
  assert_eq!(rec.incarnation(), 3);
}

#[test]
fn ar51_02_on_catch_up_req_never_sends_unpersisted_decided_entries() {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let mut disk = Vec::new();

  let dec_acts = rep
    .step(Input::Msg(Envelope {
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
          payload: b"decided-0".to_vec(),
        },
      },
    }))
    .unwrap();
  let persist_count = dec_acts
    .iter()
    .filter(|act| matches!(act, Action::Persist { .. }))
    .count();
  assert_eq!(persist_count, 1);

  // While Slot(0) is in unpersisted_slots, CatchUpReq must emit zero CatchUpReply entries.
  let before_acts = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
    }))
    .unwrap();
  let before_envs = all_envelopes(&before_acts);
  assert!(
    !before_envs
      .iter()
      .any(|env| matches!(env.msg, Msg::CatchUpReply { .. }))
  );

  let _ = ack_all(&mut rep, dec_acts, &mut disk);
  let after_acts = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
    }))
    .unwrap();
  let after_envs = all_envelopes(&after_acts);
  assert!(after_envs.iter().any(|env| matches!(
    &env.msg,
    Msg::CatchUpReply {
      entry_li,
      snap_slot: None,
    } if entry_li.len() == 1
      && entry_li[0].0 == Slot(0)
      && entry_li[0].1.payload == b"decided-0"
  )));
}

#[test]
fn ar51_03_drive_stalled_gaps_respects_exclusive_max_pipeline_gap() {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(b, &[a, b, c])).unwrap();
  let mut disk = Vec::new();

  let dec65 = rep
    .step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::Decided {
        slot: Slot(65),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: a,
            incarnation: 0,
            seq: 65,
          },
          payload: b"op-65".to_vec(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, dec65, &mut disk);

  let mut gap_envs = Vec::new();
  for _ in 0..6 {
    let ticks = rep.step(Input::Tick).unwrap();
    let follow = ack_all(&mut rep, ticks, &mut disk);
    gap_envs.extend(all_envelopes(&follow));
  }
  assert!(gap_envs.iter().any(|env| matches!(
    &env.msg,
    Msg::RecordReq {
      slot: Slot(63),
      step: FIRST_STEP,
      proposal,
      ..
    } if ConfigCmd::is_noop_payload(&proposal.payload)
  )));
  assert!(
    !gap_envs
      .iter()
      .any(|env| matches!(env.msg, Msg::RecordReq { slot: Slot(64), .. }))
  );
}
