//! Regression tests for `GV1_11`: zero-clone shared proposals, key-only decisions, and slotless read barriers.

use std::{collections::VecDeque, rc::Rc};

use aok::{OK, Void};
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConsensusCfg, ConsensusErr, DecidedKey, Envelope, Input, LEADER_PRIORITY, Msg,
  PersistRecord, Proposal, ReadAction, ReadReply, Replica, SharedBytes, Slot, Snapshot,
  VoterConfig, VoterPhase,
};

fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 4,
    max_payload_byte: 8192,
  }
}

fn ack_all_persists(
  rep: &mut Replica,
  acts: Vec<Action>,
  queue: &mut VecDeque<Envelope>,
) -> Vec<Action> {
  let mut out = Vec::new();
  let mut pend = Vec::new();
  for act in acts {
    match act {
      Action::Persist { id, then, .. } => {
        for env in then {
          queue.push_back(env);
        }
        pend.push(id);
      }
      Action::Send(env) => queue.push_back(env),
      other => out.push(other),
    }
  }
  for id in pend {
    let follow = rep.step(Input::Persisted(id)).unwrap();
    for act in follow {
      match act {
        Action::Send(env) => queue.push_back(env),
        other => out.push(other),
      }
    }
  }
  out
}

fn drive_cluster_one_slot(
  reps: &mut HashMap<NodeId, Replica>,
  queue: &mut VecDeque<Envelope>,
  initial: Vec<Action>,
  origin: NodeId,
) -> Vec<(NodeId, Action)> {
  let mut emitted = Vec::new();
  let acts = ack_all_persists(reps.get_mut(&origin).unwrap(), initial, queue);
  for a in acts {
    emitted.push((origin, a));
  }
  while let Some(env) = queue.pop_front() {
    let target = env.to;
    let step_acts = reps
      .get_mut(&target)
      .unwrap()
      .step(Input::Msg(env))
      .unwrap();
    let done = ack_all_persists(reps.get_mut(&target).unwrap(), step_acts, queue);
    for a in done {
      emitted.push((target, a));
    }
  }
  emitted
}

fn persist_startup_incarnation(rep: &mut Replica, records: &mut Vec<PersistRecord>) {
  let acts = rep.startup_incarnation_actions();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist {
        id,
        mode,
        records: recs,
        ..
      } => {
        assert_eq!(mode, quepaxa_io::PersistMode::Append);
        records.extend(recs);
        pids.push(id);
      }
      other => panic!("unexpected startup action: {other:?}"),
    }
  }
  for id in pids {
    let follow = rep.step(Input::Persisted(id)).unwrap();
    assert!(follow.is_empty());
  }
}

#[test]
fn gv1_11_propose_shared_shares_rc_bytes_end_to_end_and_prunes_on_compaction() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut reps = HashMap::with_capacity(3);
  for &id in &members {
    reps.insert(id, Replica::new(cfg_for(id, &members))?);
  }

  let shared_payload: SharedBytes = Rc::from(vec![0xAB_u8; 2048]);
  let (key, init_acts) = reps
    .get_mut(&NodeId(1))
    .unwrap()
    .propose_shared(Rc::clone(&shared_payload))?;

  // Origin replica shares exact same allocation across proposal cache and strong input handle.
  let rep1 = reps.get(&NodeId(1)).unwrap();
  let cached = rep1
    .shared_payload_by_key(key)
    .expect("origin replica must cache shared payload");
  assert!(
    Rc::ptr_eq(&shared_payload, &cached),
    "propose_shared must reuse caller Rc<[u8]> without byte copying"
  );
  drop(cached);
  assert_eq!(rep1.cached_payload_count(), 1);

  let mut queue = VecDeque::new();
  let emitted = drive_cluster_one_slot(&mut reps, &mut queue, init_acts, NodeId(1));
  let commit_cnt = emitted
    .iter()
    .filter(|(_, a)| matches!(a, Action::Commit { slot: Slot(0), .. }))
    .count();
  assert_eq!(commit_cnt, 3);

  let rep1 = reps.get_mut(&NodeId(1)).unwrap();
  assert_eq!(rep1.durable_next_commit_slot(), Slot(1));
  let dkey = rep1
    .decided_key(Slot(0))
    .expect("Slot(0) must have DecidedKey metadata");
  assert_eq!(
    dkey,
    DecidedKey {
      slot: Slot(0),
      priority: LEADER_PRIORITY,
      key,
    }
  );
  let decided_sp = rep1
    .decided_shared(Slot(0))
    .expect("Slot(0) must hold SharedProposal");
  assert!(
    Rc::ptr_eq(&shared_payload, decided_sp.shared_payload()),
    "decided_map must point to the exact Rc<[u8]> submitted via propose_shared"
  );
  assert!(Rc::strong_count(&shared_payload) >= 3);

  // Compaction prunes decided_map and payload_cache together, releasing shared references.
  let (_, comp_act) = rep1.compact_through(Slot(0), Vec::new())?;
  if let Action::Persist { id, .. } = comp_act {
    let _ = rep1.step(Input::Persisted(id))?;
  }
  assert_eq!(rep1.cached_payload_count(), 0);
  assert_eq!(Rc::strong_count(&shared_payload), 1);
  OK
}

#[test]
fn gv1_11_try_decide_key_resolves_from_record_req_cache_without_payload_bytes() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut r1 = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut r2 = Replica::new(cfg_for(NodeId(2), &members))?;
  let mut r3 = Replica::new(cfg_for(NodeId(3), &members))?;

  let raw = b"lease-grant-payload-zero-clone".to_vec();
  let (key, init_acts) = r1.propose_shared(Rc::from(raw.clone()))?;
  let mut q = VecDeque::new();
  let mut r1_done = ack_all_persists(&mut r1, init_acts, &mut q);
  assert!(r1_done.is_empty());

  // Deliver RecordReq only to NodeId(2), withholding NodeId(3).
  let mut r2_replies = Vec::new();
  while let Some(env) = q.pop_front() {
    if env.to == NodeId(2) {
      let mut sub = VecDeque::new();
      let acts = r2.step(Input::Msg(env))?;
      let _ = ack_all_persists(&mut r2, acts, &mut sub);
      for reply in sub {
        r2_replies.push(reply);
      }
    }
  }
  assert_eq!(r2_replies.len(), 1);
  assert!(matches!(r2_replies[0].msg, Msg::RecordReply { .. }));
  assert_eq!(r2.cached_payload_count(), 1);

  // NodeId(1) reaches round-1 fast-path decision with NodeId(2)'s reply.
  let rep_acts = r1.step(Input::Msg(r2_replies.pop().unwrap()))?;
  let mut q_dec = VecDeque::new();
  r1_done.extend(ack_all_persists(&mut r1, rep_acts, &mut q_dec));
  assert!(
    r1_done
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
  );
  let dkey = r1.decided_key(Slot(0)).unwrap();

  // NodeId(3) never saw the payload -> key-only Decided emits CatchUpReq without committing.
  let key_only_msg = Msg::Decided {
    slot: Slot(0),
    proposal: Proposal::key_only(dkey.priority, dkey.key),
  };
  let r3_acts = r3.step(Input::Msg(Envelope {
    from: NodeId(1),
    to: NodeId(3),
    msg: key_only_msg.clone(),
  }))?;
  assert!(r3_acts.iter().any(|a| matches!(
    a,
    Action::Send(Envelope {
      msg: Msg::CatchUpReq { from_slot: Slot(0) },
      ..
    })
  )));
  assert_eq!(r3.decided_key(Slot(0)), None);

  // NodeId(2) resolves decision from key-only metadata using its RecordReq payload cache.
  let dec_env_r2 = Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: key_only_msg,
  };
  let dec_acts = r2.step(Input::Msg(dec_env_r2.clone()))?;
  let r2_cached = r2.shared_payload_by_key(key).unwrap();
  let r2_decided = r2.decided_shared(Slot(0)).unwrap();
  assert!(Rc::ptr_eq(&r2_cached, r2_decided.shared_payload()));

  let mut dummy_q = VecDeque::new();
  let commits = ack_all_persists(&mut r2, dec_acts, &mut dummy_q);
  assert!(matches!(
    commits.as_slice(),
    [Action::Commit { slot: Slot(0), key: ck, payload }] if *ck == key && payload == &raw
  ));

  // Idempotent on already decided slot, fences on key mismatch, and Err(Fenced) once fenced.
  assert_eq!(r2.step(Input::Msg(dec_env_r2.clone()))?, Vec::new());
  let mut conflict_key = dkey.key;
  conflict_key.seq = conflict_key.seq.wrapping_add(1);
  let _ = r2.step(Input::Msg(Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal::key_only(dkey.priority, conflict_key),
    },
  }))?;
  assert!(r2.is_fenced());
  assert_eq!(r2.step(Input::Msg(dec_env_r2)), Err(ConsensusErr::Fenced));
  OK
}

#[test]
fn gv1_11_slotless_read_barrier_uses_zero_wal_slots_and_waits_for_durable_catchup() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut reps = HashMap::with_capacity(3);
  for &id in &members {
    reps.insert(id, Replica::new(cfg_for(id, &members))?);
  }

  // Commit Slot(0) cleanly on all nodes.
  let (_, acts0) = reps
    .get_mut(&NodeId(1))
    .unwrap()
    .propose_shared(Rc::from(b"slot-0".as_slice()))?;
  let mut q = VecDeque::new();
  let emitted0 = drive_cluster_one_slot(&mut reps, &mut q, acts0, NodeId(1));
  assert_eq!(
    emitted0
      .iter()
      .filter(|(_, a)| matches!(a, Action::Commit { slot: Slot(0), .. }))
      .count(),
    3
  );

  // NodeId(2) & NodeId(3) also decide Slot(1) while NodeId(1) lags behind at durable_next_commit_slot = 1.
  let slot1_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: quepaxa_io::ValueKey {
      origin: NodeId(2),
      incarnation: 1,
      seq: 1,
    },
    payload: b"slot-1-on-peer".to_vec(),
  };
  for id in [NodeId(2), NodeId(3)] {
    let mut sub = VecDeque::new();
    let acts = reps.get_mut(&id).unwrap().step(Input::Msg(Envelope {
      from: NodeId(2),
      to: id,
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: slot1_prop.clone(),
      },
    }))?;
    let done = ack_all_persists(reps.get_mut(&id).unwrap(), acts, &mut sub);
    assert!(
      done
        .iter()
        .any(|a| matches!(a, Action::Commit { slot: Slot(1), .. }))
    );
  }

  let rep1 = reps.get_mut(&NodeId(1)).unwrap();
  let before_open = rep1.next_open_slot_hint();
  assert_eq!(rep1.durable_next_commit_slot(), Slot(1));
  assert_eq!(rep1.high_water(), Slot(1));

  // Begin slotless read barrier on NodeId(1): zero WAL slots allocated.
  let (read_id, req_acts) = rep1.begin_read_barrier()?;
  assert_eq!(rep1.next_open_slot_hint(), before_open);
  assert_eq!(rep1.pending_read_barrier_count(), 1);
  assert_eq!(req_acts.len(), 2);

  let req_to_n2 = match req_acts[0] {
    ReadAction::SendReq { to, req } => {
      assert_eq!(to, NodeId(2));
      req
    }
    other => panic!("expected ReadAction::SendReq, got {other:?}"),
  };

  // NodeId(2) responds with higher watermark Slot(2).
  let reply_action = reps
    .get(&NodeId(2))
    .unwrap()
    .on_read_req(NodeId(1), req_to_n2)
    .expect("NodeId(2) must emit ReadReply");
  let reply = match reply_action {
    ReadAction::SendReply { to, reply } => {
      assert_eq!(to, NodeId(1));
      assert_eq!(reply.high_water, Slot(2));
      reply
    }
    other => panic!("expected ReadAction::SendReply, got {other:?}"),
  };

  // Quorum reached on NodeId(1), but durable_next_commit_slot=1 < k=2 -> must NOT resolve Ready yet.
  let rep1 = reps.get_mut(&NodeId(1)).unwrap();
  let early = rep1.on_read_reply(NodeId(2), reply);
  assert!(
    early.is_empty(),
    "read barrier must block until local durable_next_commit_slot catches up to peer high_water"
  );
  assert_eq!(rep1.pending_read_barrier_count(), 1);

  // Deliver Slot(1) decision to NodeId(1), keeping WAL persistence pending first.
  let catchup_acts = rep1.step(Input::Msg(Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(1),
      proposal: slot1_prop,
    },
  }))?;
  assert!(rep1.poll_read_barriers().is_empty());

  // Persist completes -> durable_next_commit_slot advances to Slot(2) -> poll_read_barriers resolves Ready!
  let mut q_done = VecDeque::new();
  let committed = ack_all_persists(rep1, catchup_acts, &mut q_done);
  assert!(
    committed
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(1), .. }))
  );
  assert_eq!(rep1.durable_next_commit_slot(), Slot(2));
  let ready = rep1.poll_read_barriers();
  assert_eq!(
    ready,
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(2),
    }]
  );
  assert_eq!(rep1.pending_read_barrier_count(), 0);
  // Confirm zero WAL slots were consumed by the read barrier itself.
  assert_eq!(rep1.next_open_slot_hint(), Slot(2));
  OK
}

#[test]
fn gv1_11_read_barrier_cancels_and_fences_cleanly() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members))?;

  let (r1, _) = rep.begin_read_barrier()?;
  let (r2, _) = rep.begin_read_barrier()?;
  assert_eq!(rep.pending_read_barrier_count(), 2);
  let (removed, promoted_acts) = rep.cancel_read_barrier_with_actions(r1);
  assert!(removed);
  assert_eq!(promoted_acts.len(), 2);
  assert!(promoted_acts.iter().all(|act| matches!(
    act,
    ReadAction::SendReq { to, req }
      if (*to == NodeId(2) || *to == NodeId(3)) && req.read_id == r2
  )));
  assert_eq!(rep.cancel_read_barrier_with_actions(r1), (false, vec![]));
  assert_eq!(rep.pending_read_barrier_count(), 1);

  let _ = rep.fence();
  assert_eq!(
    rep.poll_read_barriers(),
    vec![ReadAction::Failed {
      read_id: r2,
      reason: ConsensusErr::Fenced,
    }]
  );
  assert_eq!(rep.pending_read_barrier_count(), 0);
  assert_eq!(rep.begin_read_barrier(), Err(ConsensusErr::Fenced));

  // Verify PersistRecord variants remain intact on external checkpoint calls.
  let ckpt = rep.export_checkpoint(None);
  assert!(ckpt.iter().any(|r| matches!(r, PersistRecord::Meta { .. })));
  OK
}

#[test]
fn gv1_11_read_barrier_spans_joint_reconfig_voter_sets() -> Void {
  let initial = vec![NodeId(1), NodeId(2), NodeId(3)];
  let r1 = Replica::new(cfg_for(NodeId(1), &initial))?;
  let sets0 = r1.read_member_sets(0);
  assert_eq!(sets0, vec![vec![NodeId(1), NodeId(2), NodeId(3)]]);

  let req = quepaxa_io::ReadReq {
    read_id: 7,
    reader_incarnation: r1.incarnation(),
    min_committed: Slot(0),
    cfg_epoch: 0,
  };
  assert!(r1.on_read_req(NodeId(2), req).is_some());
  assert_eq!(r1.on_read_req(NodeId(99), req), None);
  assert_eq!(r1.on_read_req(NodeId(1), req), None);

  // Single-voter replica resolves begin_read_barrier immediately in 0 WAL slots.
  let mut solo = Replica::new(cfg_for(NodeId(1), &[NodeId(1)]))?;
  let (rid, solo_acts) = solo.begin_read_barrier()?;
  assert_eq!(
    solo_acts,
    vec![ReadAction::Ready {
      read_id: rid,
      high_water: Slot(0),
    }]
  );
  assert_eq!(solo.pending_read_barrier_count(), 0);
  assert_eq!(solo.next_open_slot_hint(), Slot(0));
  OK
}

#[test]
fn gv1_11_read_barrier_uses_committed_epoch_at_reconfig_boundary() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let members = vec![a, b, c];
  let joint = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(2),
    phase: VoterPhase::Joint {
      old_li: members.clone(),
      new_li: vec![a, b],
    },
  };
  let effective = Slot(1 + CFG_LAG);
  let single = VoterConfig {
    cfg_epoch: 2,
    effective_slot: effective,
    phase: VoterPhase::Single {
      voter_li: vec![a, b],
    },
  };
  let snap = Snapshot::new_with_cfg(Slot(1), Vec::new(), joint.clone())
    .with_pending_cfg(Some(single.clone()));
  let records = vec![
    PersistRecord::Meta {
      member_li: members.clone(),
      tick_now: 1,
      next_seq: 0,
      next_commit_slot: effective.0,
      snap_through: Some(Slot(1)),
      voter_cfg: Some(joint.clone()),
    },
    PersistRecord::Snapshot(snap),
  ];
  let mut rep = Replica::recover(cfg_for(a, &members), &records, 1)?;
  assert_eq!(rep.committed_cfg(), &single);
  assert_eq!(rep.committed_slot(), Some(Slot(effective.0 - 1)));
  assert_eq!(rep.config_at(Slot(effective.0 - 1)).cfg_epoch, 1);

  let (read_id, acts) = rep.begin_read_barrier()?;
  let mut targets = Vec::new();
  for act in &acts {
    if let ReadAction::SendReq { to, .. } = act {
      targets.push(*to);
    }
  }
  assert_eq!(targets, vec![b], "retired voter C must not be probed");
  let high_water = rep.high_water();
  let reader_incarnation = rep.incarnation();
  let ready = rep.on_read_reply(
    b,
    ReadReply {
      read_id,
      reader_incarnation,
      high_water,
    },
  );
  assert!(ready.contains(&ReadAction::Ready {
    read_id,
    high_water
  }));
  OK
}

#[path = "gv1_11_zero_clone_read_barrier_test/part2.rs"]
mod part2;
