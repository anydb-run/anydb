//! Regression tests for `LR2_35`: cross-epoch snapshot catch-up, read-round incarnation reset, and key-only `Decided` barrier/fence propagation.

use std::collections::VecDeque;

use aok::{OK, Void};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusCfg, ConsensusErr, DropReason, Envelope, Input, Msg,
  PersistId, PersistMode, Proposal, ReadAction, ReadReply, Replica, Slot, Snapshot, ValueKey,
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

fn find_first_persist(acts: &[Action]) -> Option<(PersistId, PersistMode, usize)> {
  acts.iter().find_map(|act| match act {
    Action::Persist {
      id, mode, records, ..
    } => Some((*id, *mode, records.len())),
    _ => None,
  })
}

fn setup_decided_slot0_on_r2() -> (Replica, Replica, ValueKey, u64) {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut r1 = Replica::new(cfg_for(NodeId(1), &members)).unwrap();
  let mut r2 = Replica::new(cfg_for(NodeId(2), &members)).unwrap();

  let (_, init_acts) = r1.propose(b"lr2-35-key-only-payload".to_vec()).unwrap();
  let mut q = VecDeque::new();
  let _ = ack_all_persists(&mut r1, init_acts, &mut q);

  let mut r2_replies = Vec::new();
  while let Some(env) = q.pop_front() {
    if env.to == NodeId(2) {
      let mut sub = VecDeque::new();
      let acts = r2.step(Input::Msg(env)).unwrap();
      let _ = ack_all_persists(&mut r2, acts, &mut sub);
      r2_replies.extend(sub);
    }
  }
  assert_eq!(r2_replies.len(), 1);
  assert!(matches!(r2_replies[0].msg, Msg::RecordReply { .. }));

  let rep_acts = r1.step(Input::Msg(r2_replies.pop().unwrap())).unwrap();
  let mut q_dec = VecDeque::new();
  let committed = ack_all_persists(&mut r1, rep_acts, &mut q_dec);
  assert!(
    committed
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
  );
  let dkey = r1.decided_key(Slot(0)).unwrap();
  (r1, r2, dkey.key, dkey.priority)
}

#[test]
fn lr2_35_catchup_snap_slot_accepts_new_epoch_voter() -> Void {
  let old_li = vec![NodeId(1), NodeId(2), NodeId(3)];
  let new_li = vec![NodeId(3), NodeId(4), NodeId(5)];
  let mut node_c = Replica::new(cfg_for(NodeId(3), &old_li))?;

  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: old_li.clone(),
    new_li: new_li.clone(),
  }
  .encode();
  let joint_env = Envelope {
    from: NodeId(1),
    to: NodeId(3),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: NodeId(1),
          incarnation: 1,
          seq: 1,
        },
        payload: joint_payload,
      },
    },
  };
  let mut q = VecDeque::new();
  let acts = node_c.step(Input::Msg(joint_env))?;
  let _ = ack_all_persists(&mut node_c, acts, &mut q);

  assert_eq!(node_c.committed_cfg().cfg_epoch, 0);
  assert_eq!(node_c.latest_cfg().cfg_epoch, 1);
  assert_eq!(node_c.latest_cfg().effective_slot, Slot(CFG_LAG));
  assert!(!node_c.committed_cfg().is_voter(NodeId(4)));
  assert!(node_c.config_at(Slot(200)).is_voter(NodeId(4)));

  // Outsider snapshot pointer must still be rejected.
  let outsider_reply = Envelope {
    from: NodeId(9),
    to: NodeId(3),
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(200)),
    },
  };
  let outsider_acts = node_c.step(Input::Msg(outsider_reply))?;
  assert!(outsider_acts.is_empty());

  // New-epoch voters D (NodeId(4)) and E (NodeId(5)) must trigger NeedSnapshot.
  for peer in [NodeId(4), NodeId(5)] {
    let reply = Envelope {
      from: peer,
      to: NodeId(3),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(200)),
      },
    };
    let reply_acts = node_c.step(Input::Msg(reply))?;
    assert!(reply_acts.contains(&Action::NeedSnapshot {
      peer,
      through: Slot(200),
    }));
  }

  let final_cfg = VoterConfig {
    cfg_epoch: 2,
    effective_slot: Slot(CFG_LAG * 2),
    phase: VoterPhase::Single { voter_li: new_li },
  };
  let snap = Snapshot::new_with_cfg(Slot(200), b"snap-200".to_vec(), final_cfg.clone());
  let install_acts = node_c.step(Input::InstallSnapshot(snap))?;
  let mut snap_q = VecDeque::new();
  let installed = ack_all_persists(&mut node_c, install_acts, &mut snap_q);
  assert!(
    installed
      .iter()
      .any(|a| matches!(a, Action::SnapshotInstalled(_)))
  );
  assert_eq!(node_c.snap_through(), Some(Slot(200)));
  assert_eq!(node_c.committed_cfg(), &final_cfg);
  assert_eq!(node_c.next_commit_slot(), Slot(201));
  assert!(node_c.is_voter(NodeId(3)));
  assert!(!node_c.is_voter(NodeId(1)));
  OK
}

#[test]
fn lr2_35_snapshot_incarnation_advance_resets_read_round() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members))?;
  assert_eq!(rep.incarnation(), 1);

  let (read_1, init_acts) = rep.begin_read_barrier()?;
  let initial_reqs: Vec<_> = init_acts
    .iter()
    .filter_map(|act| match act {
      ReadAction::SendReq { to, req } => Some((*to, *req)),
      _ => None,
    })
    .collect();
  assert_eq!(initial_reqs.len(), 2);
  assert!(
    initial_reqs
      .iter()
      .all(|(_, req)| req.reader_incarnation == 1)
  );

  // Queue a second barrier so batching is preserved across the incarnation reset.
  let (read_2, queued_acts) = rep.begin_read_barrier()?;
  assert!(queued_acts.is_empty());
  assert_eq!(rep.pending_read_barrier_count(), 2);

  let snap =
    Snapshot::new(Slot(10), b"snap-10".to_vec()).with_origin_watermarks(vec![(NodeId(1), 1, 5)]);
  let install_acts = rep.step(Input::InstallSnapshot(snap))?;
  let (persist_id, mode, _) = find_first_persist(&install_acts).expect("install must persist");
  assert_eq!(mode, PersistMode::Replace);

  let persisted_acts = rep.step(Input::Persisted(persist_id))?;
  assert_eq!(rep.incarnation(), 2);

  let reprobe_reqs: Vec<_> = persisted_acts
    .iter()
    .filter_map(|act| match act {
      Action::Send(Envelope {
        from,
        to,
        msg:
          Msg::ReadReq {
            read_id,
            reader_incarnation,
            min_committed,
            cfg_epoch,
          },
      }) if *from == NodeId(1) => Some((
        *to,
        *read_id,
        *reader_incarnation,
        *min_committed,
        *cfg_epoch,
      )),
      _ => None,
    })
    .collect();
  assert_eq!(reprobe_reqs.len(), 2);
  let probe_id = reprobe_reqs[0].1;
  assert!(
    reprobe_reqs
      .iter()
      .all(|(_, rid, inc, min_c, ep)| *rid == probe_id
        && *inc == 2
        && *min_c == Slot(11)
        && *ep == 0)
  );

  // Old incarnation reply must be ignored.
  let stale_acts = rep.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: probe_id,
      reader_incarnation: 1,
      high_water: Slot(11),
    },
  );
  assert!(stale_acts.is_empty());
  assert_eq!(rep.pending_read_barrier_count(), 2);

  // New incarnation majority reply completes both barriers immediately without ticking.
  let ready_acts = rep.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: probe_id,
      reader_incarnation: 2,
      high_water: Slot(11),
    },
  );
  assert!(ready_acts.contains(&ReadAction::Ready {
    read_id: read_1,
    high_water: Slot(11),
  }));
  assert!(ready_acts.contains(&ReadAction::Ready {
    read_id: read_2,
    high_water: Slot(11),
  }));
  assert_eq!(rep.pending_read_barrier_count(), 0);
  assert_eq!(rep.take_read_barrier_result(read_1), Some(Ok(Slot(11))));
  assert_eq!(rep.take_read_barrier_result(read_2), Some(Ok(Slot(11))));
  OK
}

#[test]
fn lr2_35_key_only_decided_emits_append_barrier_while_unpersisted() -> Void {
  let (_, mut r2, key, priority) = setup_decided_slot0_on_r2();
  let decided_env = Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal::key_only(priority, key),
    },
  };

  let first_acts = r2.step(Input::Msg(decided_env.clone()))?;
  let (p1, mode1, rec1) = find_first_persist(&first_acts).expect("first Decided must persist");
  assert_eq!(mode1, PersistMode::Append);
  assert!(rec1 > 0);

  // Second key-only Decided before p1 fsyncs must emit an empty Append barrier.
  let second_acts = r2.step(Input::Msg(decided_env.clone()))?;
  let (p2, mode2, rec2) =
    find_first_persist(&second_acts).expect("duplicate unpersisted Decided must emit barrier");
  assert_eq!(mode2, PersistMode::Append);
  assert_eq!(rec2, 0);

  // Direct try_decide_key must emit the same empty Append barrier while unpersisted.
  let dkey = r2.decided_key(Slot(0)).unwrap();
  let direct_acts = r2
    .try_decide_key(dkey)?
    .expect("decided slot must resolve locally");
  let (_, direct_mode, direct_rec) =
    find_first_persist(&direct_acts).expect("direct unpersisted Decided must emit barrier");
  assert_eq!(direct_mode, PersistMode::Append);
  assert_eq!(direct_rec, 0);

  // After durability completes, further duplicate key-only Decided notifications emit no barrier.
  let committed = r2.step(Input::Persisted(p1))?;
  assert!(
    committed
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), key: ck, .. } if *ck == key))
  );
  assert!(r2.step(Input::Persisted(p2))?.is_empty());
  assert!(r2.step(Input::Msg(decided_env))?.is_empty());
  assert_eq!(r2.try_decide_key(dkey)?, Some(Vec::new()));
  OK
}

#[test]
fn lr2_35_key_only_decided_conflict_emits_dropped_fenced() -> Void {
  let (_, mut r2, key, priority) = setup_decided_slot0_on_r2();
  let decided_env = Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal::key_only(priority, key),
    },
  };
  let mut q = VecDeque::new();
  let first_acts = r2.step(Input::Msg(decided_env.clone()))?;
  let _ = ack_all_persists(&mut r2, first_acts, &mut q);
  let dkey = r2.decided_key(Slot(0)).unwrap();

  let (local_key, _) = r2.propose(b"in-flight-local".to_vec())?;
  let conflict_key = ValueKey {
    seq: key.seq.wrapping_add(1),
    ..key
  };
  let conflict_env = Envelope {
    from: NodeId(1),
    to: NodeId(2),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal::key_only(priority, conflict_key),
    },
  };

  let conflict_acts = r2.step(Input::Msg(conflict_env))?;
  assert!(r2.is_fenced());
  assert!(conflict_acts.contains(&Action::Dropped {
    key: local_key,
    slot: Some(Slot(1)),
    reason: DropReason::Fenced,
  }));
  assert_eq!(r2.step(Input::Msg(decided_env)), Err(ConsensusErr::Fenced));
  assert_eq!(r2.try_decide_key(dkey), Err(ConsensusErr::Fenced));
  OK
}
