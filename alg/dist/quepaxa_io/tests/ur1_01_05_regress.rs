//! Regression tests covering UR1_01 through UR1_05 witness consensus invariants.

#[path = "common/ack.rs"]
mod ack;
#[path = "ur1_01_05_regress/part2.rs"]
mod part2;
#[path = "common/reconfig_sim.rs"]
mod reconfig_sim;

use ack::{ack_all, all_envelopes};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, PersistRecord,
  Proposal, Register, Replica, Slot, Snapshot, ValueKey, VoterConfig,
};
use reconfig_sim::{ReconfigSim, cfg_for};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

pub(crate) type TestRes = Result<(), String>;

fn make_decided(slot: u64, origin: NodeId, inc: u64, seq: u64, payload: Vec<u8>) -> Envelope {
  Envelope {
    from: origin,
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(slot),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin,
          incarnation: inc,
          seq,
        },
        payload,
      },
    },
  }
}

pub(crate) fn deliver_decided(
  rep: &mut Replica,
  from: NodeId,
  slot: u64,
  key: ValueKey,
  payload: Vec<u8>,
  disk: &mut Vec<PersistRecord>,
) -> Result<Vec<Action>, String> {
  let mut env = make_decided(slot, from, key.incarnation, key.seq, payload);
  env.to = rep.self_id();
  if let Msg::Decided { proposal, .. } = &mut env.msg {
    proposal.key = key;
  }
  let acts = rep.step(Input::Msg(env)).map_err(|e| e.to_string())?;
  Ok(ack_all(rep, acts, disk))
}

#[test]
fn ur1_01_delayed_record_reply_across_proposer_restart_no_split_brain() -> TestRes {
  let (n1, n2, n3, n4, n5) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5));
  let members = [n1, n2, n3, n4, n5];
  let mut sim = ReconfigSim::new(&members);

  // N1 (incarnation=1) proposes "v1" at Slot(0).
  let (_k1, p_acts) = sim
    .replica_map
    .get_mut(&n1)
    .ok_or("missing n1")?
    .propose(b"v1".to_vec())
    .map_err(|e| e.to_string())?;
  sim.apply_act(n1, p_acts);

  // Collect delayed RecordReply(req_incarnation=1) from N2 and N3 before crashing N1.
  let mut delayed_replies = Vec::new();
  let mut reqs_for_23 = Vec::new();
  while let Some(env) = sim.queue.pop_front() {
    if (env.to == n2 || env.to == n3) && matches!(env.msg, Msg::RecordReq { slot: Slot(0), .. }) {
      assert!(matches!(
        env.msg,
        Msg::RecordReq {
          req_incarnation: 1,
          ..
        }
      ));
      reqs_for_23.push(env);
    }
  }
  assert_eq!(reqs_for_23.len(), 2);
  for env in reqs_for_23 {
    let target = env.to;
    let acts = sim
      .replica_map
      .get_mut(&target)
      .ok_or("missing peer")?
      .step(Input::Msg(env))
      .map_err(|e| e.to_string())?;
    for a in &acts {
      if let Action::Persist { then, .. } = a {
        for reply in then {
          if reply.to == n1 && matches!(reply.msg, Msg::RecordReply { .. }) {
            assert!(matches!(
              reply.msg,
              Msg::RecordReply {
                req_incarnation: 1,
                ..
              }
            ));
            delayed_replies.push(reply.clone());
          }
        }
      }
    }
    sim.apply_act(target, acts);
  }
  assert_eq!(delayed_replies.len(), 2);
  sim.queue.clear();

  // Simulate N1 crash/restart where Register(0) did not survive, raising incarnation 1 -> 2.
  let disk_n1 = sim.disk_map.get_mut(&n1).ok_or("missing disk n1")?;
  disk_n1.retain(|r| !matches!(r, PersistRecord::Register { .. }));
  sim.restart(n1);
  assert_eq!(sim.replica_map.get(&n1).ok_or("n1")?.incarnation(), 2);

  // Restarted N1 (incarnation=2) proposes "v2" at Slot(0).
  let (_, p2_acts) = sim
    .replica_map
    .get_mut(&n1)
    .ok_or("missing n1")?
    .propose(b"v2".to_vec())
    .map_err(|e| e.to_string())?;
  sim.apply_act(n1, p2_acts);
  sim.queue.clear();

  // Delayed RecordReply(req_incarnation=1) from N2 and N3 must be rejected with zero actions.
  for stale_reply in delayed_replies {
    let acts = sim
      .replica_map
      .get_mut(&n1)
      .ok_or("missing n1")?
      .step(Input::Msg(stale_reply))
      .map_err(|e| e.to_string())?;
    assert!(
      acts.is_empty(),
      "delayed incarnation-1 RecordReply must be rejected on incarnation-2 proposer: {acts:?}"
    );
  }

  // Remaining cluster settles and decides a single consistent value for Slot(0) across all 5 nodes.
  sim.settle(16);
  assert_eq!(sim.decided_by_slot.get(&Slot(0)).map(|s| s.len()), Some(1));
  for id in members {
    assert!(
      sim
        .replica_map
        .get(&id)
        .ok_or("missing member")?
        .committed_slot()
        >= Some(Slot(0))
    );
  }
  Ok(())
}

#[test]
fn ur1_02_checkpoint_recovery_retains_future_epoch_register_and_drops_stale() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();

  // Commit user values at Slots 0..=9 and Joint([A,B,C] -> [A,B,D], epoch=1) at Slot(10), eff=74.
  for s in 0..10_u64 {
    let payload = format!("op-{s}").into_bytes();
    let (key, p_acts) = rep.propose(payload.clone()).map_err(|e| e.to_string())?;
    let _ = ack_all(&mut rep, p_acts, &mut disk);
    let _ = deliver_decided(&mut rep, b, s, key, payload, &mut disk)?;
  }
  let _ = rep.add_learner(d).map_err(|e| e.to_string())?;
  let hb_d = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::Heartbeat {
        sender: d,
        committed_slot: Some(Slot(9)),
      },
    }))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, hb_d, &mut disk);
  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  }
  .encode();
  let j_acts = rep
    .propose_joint(vec![a, b, d])
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, j_acts, &mut disk);
  let _ = deliver_decided(
    &mut rep,
    b,
    10,
    ValueKey {
      origin: b,
      incarnation: 1,
      seq: 99,
    },
    joint_payload,
    &mut disk,
  )?;
  assert_eq!(rep.committed_slot(), Some(Slot(10)));
  let eff = Slot(10 + CFG_LAG);
  assert_eq!(rep.latest_cfg().cfg_epoch, 1);
  assert_eq!(rep.latest_cfg().effective_slot, eff);

  // Record an epoch-1 proposal in Register(74) prior to compaction.
  let epoch1_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 1,
      seq: 500,
    },
    payload: b"epoch1-valid".to_vec(),
  };
  let reg_acts = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: eff,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: epoch1_prop.clone(),
      },
    }))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, reg_acts, &mut disk);

  // Compact through Slot(5): exported checkpoint emits Register(74, cfg_epoch=1) BEFORE Decided(10, Joint).
  let (_snap, comp_act) = rep
    .compact_through(Slot(5), b"ckpt-5".to_vec())
    .map_err(|e| e.to_string())?;
  let ckpt_records = match &comp_act {
    Action::Persist { records, .. } => records.clone(),
    other => return Err(format!("expected Replace persist, got {other:?}")),
  };
  let _ = ack_all(&mut rep, vec![comp_act], &mut disk);

  // Verify checkpoint recovery preserves epoch-1 Register(74) despite Register preceding Decided(10).
  let mut recovered =
    Replica::recover(cfg_for(a, &[a, b, c]), &ckpt_records, 50).map_err(|e| e.to_string())?;
  let rival_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: c,
      incarnation: 1,
      seq: 501,
    },
    payload: b"epoch1-rival".to_vec(),
  };
  let probe_acts = recovered
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: eff,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: rival_prop,
      },
    }))
    .map_err(|e| e.to_string())?;
  let first_seen = all_envelopes(&probe_acts)
    .into_iter()
    .chain(all_envelopes(&ack_all(
      &mut recovered,
      probe_acts,
      &mut Vec::new(),
    )))
    .find_map(|env| match env.msg {
      Msg::RecordReply { summary, .. } => summary.first,
      _ => None,
    });
  assert_eq!(
    first_seen.as_ref().map(|p| p.key),
    Some(epoch1_prop.key),
    "recovered epoch-1 Register(74) must preserve original FIRST_STEP value"
  );

  // Now verify stale epoch-0 Register(74, cfg_epoch=0) is still purged after Joint(10) advances epoch to 1.
  let mut stale_reg = Register::default();
  stale_reg.record(FIRST_STEP, epoch1_prop);
  let mut wal_stale = ckpt_records;
  wal_stale.retain(|r| !matches!(r, PersistRecord::Register { .. }));
  wal_stale.push(PersistRecord::Register {
    slot: eff,
    cfg_epoch: 0,
    register: stale_reg,
  });
  let mut rec_stale =
    Replica::recover(cfg_for(a, &[a, b, c]), &wal_stale, 50).map_err(|e| e.to_string())?;
  let clean_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 1,
      seq: 777,
    },
    payload: b"clean-epoch1".to_vec(),
  };
  let stale_probe = rec_stale
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: eff,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: clean_prop.clone(),
      },
    }))
    .map_err(|e| e.to_string())?;
  let clean_seen = all_envelopes(&stale_probe)
    .into_iter()
    .chain(all_envelopes(&ack_all(
      &mut rec_stale,
      stale_probe,
      &mut Vec::new(),
    )))
    .find_map(|env| match env.msg {
      Msg::RecordReply { summary, .. } => summary.first,
      _ => None,
    });
  assert_eq!(
    clean_seen.as_ref().map(|p| p.key),
    Some(clean_prop.key),
    "stale epoch-0 Register(74) must be discarded cleanly upon recovery"
  );
  Ok(())
}

#[test]
fn ur1_03_gap_fill_seq_above_decided_not_rejected_and_stale_inc_skipped() -> TestRes {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));

  // Part A: Slot(100) has (B, inc=1, seq=10) while gap fill at Slot(50) decides (B, inc=1, seq=11).
  // After compact_through(60), snap_watermarks[B] == (1, 11); Slot(100) must still accept (B, 1, 10).
  let mut rep_a = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk_a = Vec::new();
  for s in 0..=60_u64 {
    let (origin, seq) = if s == 50 { (b, 11) } else { (b, s + 20) };
    let payload = if s == 50 {
      ConfigCmd::encode_noop()
    } else {
      format!("v-{s}").into_bytes()
    };
    let key = ValueKey {
      origin,
      incarnation: 1,
      seq,
    };
    let _ = deliver_decided(&mut rep_a, b, s, key, payload, &mut disk_a)?;
  }
  let k_100 = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 10,
  };
  let r100_init = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(100),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: k_100,
          payload: b"slot100-seq10".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_a, r100_init, &mut disk_a);

  let (_snap60, comp60) = rep_a
    .compact_through(Slot(60), b"snap-60".to_vec())
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_a, vec![comp60], &mut disk_a);

  let r100_step5 = rep_a
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(100),
        step: 5,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 0,
          key: k_100,
          payload: b"slot100-seq10".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let step5_reply = all_envelopes(&r100_step5)
    .into_iter()
    .chain(all_envelopes(&ack_all(&mut rep_a, r100_step5, &mut disk_a)))
    .any(|e| {
      matches!(
        e.msg,
        Msg::RecordReply {
          slot: Slot(100),
          req_step: 5,
          ..
        }
      )
    });
  assert!(
    step5_reply,
    "same-incarnation lower seq=10 at Slot(100) must not be rejected after Slot(50, seq=11) compacted"
  );

  // Part B: Stale incarnation < snap_inc inside Register(100) is skipped by drive_gap_slot.
  let mut rep_gap = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk_gap = Vec::new();
  let snap50 = Snapshot::new_with_cfg(
    Slot(50),
    b"s50".to_vec(),
    VoterConfig::genesis(vec![a, b, c]).map_err(|e| e.to_string())?,
  )
  .with_origin_watermarks(vec![(b, 1, 1)]);
  let inst50 = rep_gap
    .step(Input::InstallSnapshot(snap50))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_gap, inst50, &mut disk_gap);

  let stale_k = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 5,
  };
  let rec100 = rep_gap
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(100),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 10,
          key: stale_k,
          payload: b"evicted-inc1".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_gap, rec100, &mut disk_gap);

  // Snapshot through Slot(99) raises snap_watermarks[B].incarnation = 2 while leaving Register(100) intact.
  let snap99 = Snapshot::new_with_cfg(
    Slot(99),
    b"s99".to_vec(),
    VoterConfig::genesis(vec![a, b, c]).map_err(|e| e.to_string())?,
  )
  .with_origin_watermarks(vec![(b, 2, 1)]);
  let inst99 = rep_gap
    .step(Input::InstallSnapshot(snap99))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep_gap, inst99, &mut disk_gap);

  let _ = deliver_decided(
    &mut rep_gap,
    b,
    101,
    ValueKey {
      origin: b,
      incarnation: 2,
      seq: 2,
    },
    b"slot101".to_vec(),
    &mut disk_gap,
  )?;

  let mut gap_reqs = Vec::new();
  for _ in 0..6 {
    let ticks = rep_gap.step(Input::Tick).map_err(|e| e.to_string())?;
    let follow = ack_all(&mut rep_gap, ticks, &mut disk_gap);
    gap_reqs.extend(all_envelopes(&follow));
  }
  assert!(
    gap_reqs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(100),
        proposal,
        ..
      } if proposal.key.origin == a && ConfigCmd::is_noop_payload(&proposal.payload)
    )),
    "drive_gap_slot must skip stale inc=1 candidate and propose fresh local NOOP: {gap_reqs:?}"
  );
  assert!(
    !gap_reqs.iter().any(|env| matches!(
      &env.msg,
      Msg::RecordReq {
        slot: Slot(100),
        proposal,
        ..
      } if proposal.key == stale_k
    )),
    "drive_gap_slot must never re-propose stale inc=1 key: {gap_reqs:?}"
  );
  Ok(())
}
