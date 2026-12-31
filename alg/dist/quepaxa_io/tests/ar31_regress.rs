//! Regression tests for AR31_01 (higher-slot reject / snapshot lower bound)
//! and AR31_02 (step >= 8 reply handling, standard max(first), and gap candidate retention).

#[path = "common/ack.rs"]
mod ack;
#[path = "ar31_regress/ar31_02.rs"]
mod ar31_02;
#[path = "ar31_regress/ar41_r4l4.rs"]
mod ar41_r4l4;
#[path = "ar31_regress/ar51.rs"]
mod ar51;
#[path = "common/cfg.rs"]
mod cfg;

use ack::{ack_all, all_envelopes};
use cfg::cfg_for;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, PersistRecord, Proposal,
  Replica, Slot, Summary, ValueKey, VoterPhase,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn all_records(acts: &[Action]) -> Vec<PersistRecord> {
  let mut out = Vec::new();
  for act in acts {
    if let Action::Persist { records, .. } = act {
      out.extend(records.iter().cloned());
    }
  }
  out
}

#[test]
fn ar31_01_repeated_commit_preserves_cfg_noop_proposer_and_seq() {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let mut disk = Vec::new();

  // Commit slots 0..5 so next_commit_slot == 5.
  for s in 0..5_u64 {
    let (_, acts) = rep.propose(format!("seed-{s}").into_bytes()).unwrap();
    let _ = ack_all(&mut rep, acts, &mut disk);
    let reply_step = FIRST_STEP;
    let r_acts = rep
      .step(Input::Msg(Envelope {
        from: b,
        to: a,
        msg: Msg::RecordReply {
          slot: Slot(s),
          req_step: reply_step,
          cfg_epoch: 0,
          req_incarnation: 1,
          summary: Summary {
            step: reply_step,
            first: Some(Proposal {
              priority: LEADER_PRIORITY,
              key: ValueKey {
                origin: a,
                incarnation: 1,
                seq: s + 1,
              },
              payload: format!("seed-{s}").into_bytes(),
            }),
            prev_agg: None,
          },
        },
      }))
      .unwrap();
    let _ = ack_all(&mut rep, r_acts, &mut disk);
  }
  assert_eq!(rep.next_commit_slot(), Slot(5));

  // Register learner D and catch it up to Slot(5) so begin_reconfig submits Joint at Slot(5).
  let _ = rep.add_learner(d).unwrap();
  let catchup_d = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::CatchUpReq { from_slot: Slot(5) },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, catchup_d, &mut disk);

  // Plan A: Reconfiguration at Slot(5) proceeds directly under cfg_epoch 0 (effective_slot = 5 + CFG_LAG).
  // Repeated higher-slot Decided(6) notices must not start a duplicate gap proposer or allocate extra Seq.
  let reconf_acts = rep.begin_reconfig(vec![a, b, d]).unwrap();
  let joint_req = all_envelopes(&reconf_acts)
    .into_iter()
    .find(|e| matches!(e.msg, Msg::RecordReq { slot: Slot(5), .. }))
    .expect("begin_reconfig must emit Joint RecordReq at Slot(5)");
  let initial_joint_key = match &joint_req.msg {
    Msg::RecordReq { proposal, .. } => proposal.key,
    _ => panic!("expected RecordReq"),
  };
  let _ = ack_all(&mut rep, reconf_acts, &mut disk);
  let seq_records_before = disk
    .iter()
    .filter(|r| matches!(r, PersistRecord::Seq { .. }))
    .count();

  // Repeated Decided(6) notifications from B and C must not replace active Slot(5) Joint proposer or allocate Seq.
  for from in [b, c, b, c] {
    let dup_dec = rep
      .step(Input::Msg(Envelope {
        from,
        to: a,
        msg: Msg::Decided {
          slot: Slot(6),
          proposal: Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: b,
              incarnation: 0,
              seq: 80,
            },
            payload: b"decided-s6".to_vec(),
          },
        },
      }))
      .unwrap();
    let recs = all_records(&dup_dec);
    assert!(
      !recs.iter().any(|r| matches!(r, PersistRecord::Seq { .. })),
      "Decided(6) must not allocate new seq for active Slot(5) proposer: {recs:?}"
    );
    let _ = ack_all(&mut rep, dup_dec, &mut disk);
  }
  let seq_records_after = disk
    .iter()
    .filter(|r| matches!(r, PersistRecord::Seq { .. }))
    .count();
  assert_eq!(seq_records_after, seq_records_before);

  // Advance ticks past retransmit_tick and confirm the same own_key is retained on retransmit.
  for _ in 0..2 {
    let tick_acts = rep.step(Input::Tick).unwrap();
    for env in all_envelopes(&tick_acts) {
      if let Msg::RecordReq {
        slot: Slot(5),
        step: FIRST_STEP,
        proposal,
        ..
      } = env.msg
      {
        assert!(ConfigCmd::is_config_payload(&proposal.payload));
        assert_eq!(proposal.key, initial_joint_key);
      }
    }
  }
}

#[test]
fn ar31_01_concurrent_joint_record_preserves_active_user_proposal_and_fast_path() {
  let (a, b, c, d, e) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c, d, e])).unwrap();
  let mut disk = Vec::new();

  // Node A (preferred Leader) starts normal user proposal v1 at Slot(0).
  let (v1_key, p_acts) = rep.propose(b"user-v1".to_vec()).unwrap();
  let _ = ack_all(&mut rep, p_acts, &mut disk);

  // Collect one fast-path reply from B (now 2/3 votes: A + B, still waiting for 3rd vote).
  let r_b = rep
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
            key: v1_key,
            payload: b"user-v1".to_vec(),
          }),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, r_b, &mut disk);
  assert_eq!(rep.fast_path_count(), 0);

  // Concurrent Joint RecordReq from C overwrites A's register_map[0].agg with Joint.
  let joint_req = rep
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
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
            seq: 99,
          },
          payload: ConfigCmd::Joint {
            cfg_epoch: 1,
            old_li: vec![a, b, c, d, e],
            new_li: vec![a, b, c, d],
          }
          .encode(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, joint_req, &mut disk);

  // 3rd matching reply from D must still complete Leader fast path using prior B + A + D votes.
  let r_d = rep
    .step(Input::Msg(Envelope {
      from: d,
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
            key: v1_key,
            payload: b"user-v1".to_vec(),
          }),
          prev_agg: None,
        },
      },
    }))
    .unwrap();
  let follow = ack_all(&mut rep, r_d, &mut disk);
  assert!(follow.iter().any(|act| matches!(
    act,
    Action::Commit {
      slot: Slot(0),
      key,
      payload,
    } if *key == v1_key && payload == b"user-v1"
  )));
  assert_eq!(rep.fast_path_count(), 1);
}

#[test]
fn ar31_01_compacted_effective_slot_not_aborted_and_auto_finalize_completes() {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  let mut disk = Vec::new();
  let _ = rep.add_learner(d).unwrap();

  // Catch up D to empty frontier via Heartbeat exchange so begin_reconfig launches Joint at Slot(0).
  let hb_d = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, hb_d, &mut disk);
  let begin_acts = rep.begin_reconfig(vec![a, b, d]).unwrap();
  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  }
  .encode();
  let joint_key = all_envelopes(&begin_acts)
    .iter()
    .find_map(|e| match &e.msg {
      Msg::RecordReq {
        slot: Slot(0),
        proposal,
        ..
      } if proposal.payload == joint_payload => Some(proposal.key),
      _ => None,
    })
    .expect("begin_reconfig must emit Joint RecordReq at Slot(0)");
  let _ = ack_all(&mut rep, begin_acts, &mut disk);

  // Commit Joint at Slot(0) -> latest_cfg().effective_slot = Slot(CFG_LAG).
  let eff = quepaxa_io::CFG_LAG;
  let j_dec = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: joint_key,
          payload: joint_payload,
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, j_dec, &mut disk);
  assert!(rep.latest_cfg().is_joint());
  assert_eq!(rep.latest_cfg().effective_slot, Slot(eff));

  // Decide Slot(2) ahead of Slot(1), then duplicate Decided(2) must not reset Slot(1) or emit duplicate Reqs.
  let s2_prop = Proposal {
    priority: 50,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 88,
    },
    payload: b"block-s2".to_vec(),
  };
  let s2_dec = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(2),
        proposal: s2_prop.clone(),
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, s2_dec, &mut disk);

  let seq_before_redeliver = disk
    .iter()
    .filter(|r| matches!(r, PersistRecord::Seq { .. }))
    .count();
  let s2_dup = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(2),
        proposal: s2_prop,
      },
    }))
    .unwrap();
  let dup_after = ack_all(&mut rep, s2_dup, &mut disk);
  assert_eq!(
    disk
      .iter()
      .filter(|r| matches!(r, PersistRecord::Seq { .. }))
      .count(),
    seq_before_redeliver
  );
  assert!(
    !all_envelopes(&dup_after)
      .into_iter()
      .any(|e| matches!(e.msg, Msg::RecordReq { slot: Slot(1), .. }))
  );

  // Fill padding slots 1 and 3..=eff-1 with NOOPs, compacting through Slot(1) along the way,
  // and verify auto_finalize submits Finalize at Slot(eff) == Slot(CFG_LAG).
  let s1_skip = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: 0,
          key: ValueKey {
            origin: a,
            incarnation: 0,
            seq: 90,
          },
          payload: ConfigCmd::encode_noop(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, s1_skip, &mut disk);
  assert_eq!(rep.committed_slot(), Some(Slot(2)));

  let (_snap, compact_act) = rep.compact_through(Slot(1), vec![1, 2, 3]).unwrap();
  let _ = ack_all(&mut rep, vec![compact_act], &mut disk);
  assert_eq!(rep.snap_through(), Some(Slot(1)));

  let mut after_pad = Vec::new();
  for s in 3..eff {
    let pad_dec = rep
      .step(Input::Msg(Envelope {
        from: b,
        to: a,
        msg: Msg::Decided {
          slot: Slot(s),
          proposal: Proposal {
            priority: 0,
            key: ValueKey {
              origin: a,
              incarnation: 0,
              seq: 90 + s,
            },
            payload: ConfigCmd::encode_noop(),
          },
        },
      }))
      .unwrap();
    after_pad.extend(ack_all(&mut rep, pad_dec, &mut disk));
  }
  assert!(matches!(
    rep.committed_cfg().phase,
    VoterPhase::Joint { .. }
  ));
  let finalize_sent = all_envelopes(&after_pad).into_iter().any(|env| {
    matches!(
      env.msg,
      Msg::RecordReq {
        slot,
        proposal,
        ..
      } if slot == Slot(eff) && ConfigCmd::is_config_payload(&proposal.payload)
    )
  });
  assert!(
    finalize_sent,
    "auto_finalize must submit Finalize at Slot({eff}) after compacted Joint effective_slot"
  );
}
