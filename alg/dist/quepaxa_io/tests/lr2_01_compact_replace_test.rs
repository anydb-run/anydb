//! Regression tests for LR2_01: prevent `compact_through` from exporting stale `Replace` checkpoints.

use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusCfg, ConsensusErr, Envelope, FIRST_STEP, Input,
  LEADER_PRIORITY, Msg, PersistMode, PersistRecord, Proposal, Replica, Slot, ValueKey,
};

fn ack_all(rep: &mut Replica, acts: Vec<Action>, disk: &mut Vec<PersistRecord>) -> Vec<Action> {
  let mut follow = Vec::new();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist {
        id,
        mode,
        records,
        then,
      } => {
        match mode {
          PersistMode::Append => disk.extend(records),
          PersistMode::Replace => *disk = records,
        }
        for env in then {
          follow.push(Action::Send(env));
        }
        pids.push(id);
      }
      other => follow.push(other),
    }
  }
  for pid in pids {
    let more = rep.step(Input::Persisted(pid)).unwrap();
    if !more.is_empty() {
      follow.extend(ack_all(rep, more, disk));
    }
  }
  follow
}

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

type TestRes = Result<(), String>;

fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

fn decide_slot(
  rep: &mut Replica,
  from: NodeId,
  slot: u64,
  key: ValueKey,
  payload: Vec<u8>,
) -> Result<Vec<Action>, String> {
  let env = Envelope {
    from,
    to: rep.self_id(),
    msg: Msg::Decided {
      slot: Slot(slot),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key,
        payload,
      },
    },
  };
  rep.step(Input::Msg(env)).map_err(|e| e.to_string())
}

fn commit_prefix(
  rep: &mut Replica,
  from: NodeId,
  count: u64,
  disk: &mut Vec<PersistRecord>,
) -> TestRes {
  for s in 0..count {
    let key = ValueKey {
      origin: from,
      incarnation: 1,
      seq: s + 1,
    };
    let acts = decide_slot(rep, from, s, key, format!("cmd-{s}").into_bytes())?;
    let _ = ack_all(rep, acts, disk);
  }
  assert_eq!(rep.next_commit_slot(), Slot(count));
  Ok(())
}

#[test]
fn lr2_01_compact_rejected_while_commit_append_in_flight_and_recovers_frontier() -> TestRes {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let cfg = cfg_for(a, &[a, b, c]);
  let mut rep = Replica::new(cfg.clone()).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();
  commit_prefix(&mut rep, b, 64, &mut disk)?;

  // Enqueue Append #1 (`Decided(64)` + `CommitFrontier(65)`) without acking `Persisted`.
  let k64 = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 65,
  };
  let append_acts = decide_slot(&mut rep, b, 64, k64, b"slot-64".to_vec())?;
  let (append_id, append_recs) = append_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist {
        id,
        mode: PersistMode::Append,
        records,
        ..
      } => Some((*id, records.clone())),
      _ => None,
    })
    .ok_or("expected Append persist for slot 64")?;
  assert!(append_recs.contains(&PersistRecord::CommitFrontier {
    next_commit_slot: 65,
  }));
  assert!(rep.has_pending_persist());
  assert_eq!(rep.next_commit_slot(), Slot(64));

  // `compact_through(63)` must refuse to export a stale checkpoint while Append #1 is in-flight.
  assert_eq!(
    rep.compact_through(Slot(63), b"ckpt-63".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );

  // Ack Append #1, then compact through slot 63 and verify Meta.next_commit_slot == 65.
  disk.extend(append_recs);
  let append_acts = rep
    .step(Input::Persisted(append_id))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, append_acts, &mut disk);
  assert!(!rep.has_pending_persist());
  assert_eq!(rep.next_commit_slot(), Slot(65));

  let (_snap, comp_act) = rep
    .compact_through(Slot(63), b"ckpt-63".to_vec())
    .map_err(|e| e.to_string())?;
  let comp_meta_next = match &comp_act {
    Action::Persist {
      mode: PersistMode::Replace,
      records,
      ..
    } => records.iter().find_map(|rec| match rec {
      PersistRecord::Meta {
        next_commit_slot, ..
      } => Some(*next_commit_slot),
      _ => None,
    }),
    other => return Err(format!("expected Replace action, got {other:?}")),
  };
  assert_eq!(comp_meta_next, Some(65));
  let _ = ack_all(&mut rep, vec![comp_act], &mut disk);

  let recovered = Replica::recover(cfg, &disk, 10).map_err(|e| e.to_string())?;
  assert_eq!(recovered.next_commit_slot(), Slot(65));
  assert_eq!(recovered.committed_slot(), Some(Slot(64)));
  assert_eq!(recovered.snap_through(), Some(Slot(63)));
  Ok(())
}

#[test]
fn lr2_01_compact_with_joint_config_preserves_cfg_history_and_vote_memory() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let cfg = cfg_for(a, &[a, b, c]);
  let mut rep = Replica::new(cfg.clone()).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();
  commit_prefix(&mut rep, b, 64, &mut disk)?;

  // Decide `ConfigCmd::Joint(epoch=1, eff=128)` at slot 64 with Append #1 held in-flight.
  let joint_cmd = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let k64 = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 65,
  };
  let joint_acts = decide_slot(&mut rep, b, 64, k64, joint_cmd.encode())?;
  let (joint_pid, joint_recs) = joint_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist {
        id,
        mode: PersistMode::Append,
        records,
        ..
      } => Some((*id, records.clone())),
      _ => None,
    })
    .ok_or("expected Append persist for joint config at slot 64")?;
  assert_eq!(
    rep.compact_through(Slot(63), b"stale-ckpt-63".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );

  // Finish Append #1 so durable_next_commit_slot advances to 65 and epoch 1 is scheduled.
  disk.extend(joint_recs);
  let joint_acts = rep
    .step(Input::Persisted(joint_pid))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, joint_acts, &mut disk);
  let eff_slot = Slot(64 + CFG_LAG);
  assert_eq!(rep.next_commit_slot(), Slot(65));
  assert_eq!(rep.config_at(eff_slot).cfg_epoch, 1);

  // Persist Register(128, cfg_epoch=1, V1); block compaction while Register Append is in-flight.
  let v1_key = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 200,
  };
  let reg_acts = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: eff_slot,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: v1_key,
          payload: b"v1".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  assert!(rep.has_pending_persist());
  assert_eq!(
    rep.compact_through(Slot(63), b"during-reg-128".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );
  let _ = ack_all(&mut rep, reg_acts, &mut disk);

  // Compact through slot 63 and crash-recover.
  let (_snap, comp_act) = rep
    .compact_through(Slot(63), b"ckpt-63-joint".to_vec())
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, vec![comp_act], &mut disk);

  let mut recovered = Replica::recover(cfg, &disk, 20).map_err(|e| e.to_string())?;
  assert_eq!(recovered.next_commit_slot(), Slot(65));
  assert_eq!(recovered.config_at(eff_slot).cfg_epoch, 1);
  assert_eq!(recovered.latest_cfg().cfg_epoch, 1);

  // Conflicting RecordReq for V2 must preserve V1 vote memory in RecordReply.
  let v2_key = ValueKey {
    origin: c,
    incarnation: 1,
    seq: 201,
  };
  let rival_acts = recovered
    .step(Input::Msg(Envelope {
      from: c,
      to: a,
      msg: Msg::RecordReq {
        slot: eff_slot,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: v2_key,
          payload: b"v2-conflict".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let rival_follow = ack_all(&mut recovered, rival_acts, &mut disk);
  let first_voted = rival_follow.iter().find_map(|act| match act {
    Action::Send(Envelope {
      msg: Msg::RecordReply { summary, .. },
      ..
    }) => summary.first.as_ref().map(|p| p.key),
    _ => None,
  });
  assert_eq!(
    first_voted,
    Some(v1_key),
    "recovered replica must retain V1 vote memory at slot 128"
  );
  Ok(())
}

#[test]
fn lr2_01_compact_rejected_when_unconfirmed_config_cmd_after_gap() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();
  commit_prefix(&mut rep, b, 2, &mut disk)?;

  // Deliver out-of-order `ConfigCmd::Joint` at slot 5 beyond a gap at slots 2..=4.
  let joint_cmd = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let k5 = ValueKey {
    origin: b,
    incarnation: 1,
    seq: 10,
  };
  let acts = decide_slot(&mut rep, b, 5, k5, joint_cmd.encode())?;
  let _ = ack_all(&mut rep, acts, &mut disk);
  assert!(!rep.has_pending_persist());
  assert_eq!(rep.next_commit_slot(), Slot(2));
  assert_eq!(
    rep.compact_through(Slot(0), b"ckpt-0".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );
  Ok(())
}
