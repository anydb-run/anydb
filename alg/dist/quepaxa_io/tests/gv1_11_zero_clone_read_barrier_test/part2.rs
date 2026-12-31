use super::*;

#[test]
fn gv1_11_decided_broadcast_is_key_only_and_peers_resolve_cached_bytes() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut reps = HashMap::with_capacity(3);
  for &id in &members {
    reps.insert(id, Replica::new(cfg_for(id, &members))?);
  }
  let payload: SharedBytes = Rc::from(vec![0x5A_u8; 4096]);
  let (key, init_acts) = reps
    .get_mut(&NodeId(1))
    .unwrap()
    .propose_shared(Rc::clone(&payload))?;

  let mut queue = VecDeque::new();
  let origin_done = ack_all_persists(reps.get_mut(&NodeId(1)).unwrap(), init_acts, &mut queue);
  assert!(
    origin_done.is_empty(),
    "leader must wait for a recorder reply before deciding: {origin_done:?}"
  );

  let mut key_only_cnt = 0_usize;
  let mut commit_cnt = 0_usize;
  while let Some(env) = queue.pop_front() {
    if let Msg::Decided { proposal, .. } = &env.msg {
      assert!(
        proposal.payload.is_empty(),
        "Decided broadcast must not copy payload bytes"
      );
      assert_eq!((proposal.priority, proposal.key), (LEADER_PRIORITY, key));
      key_only_cnt += 1;
    }
    let target = env.to;
    let acts = reps.get_mut(&target).unwrap().step(Input::Msg(env))?;
    let done = ack_all_persists(reps.get_mut(&target).unwrap(), acts, &mut queue);
    commit_cnt += done
      .iter()
      .filter(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
      .count();
  }
  assert_eq!(key_only_cnt, 2, "one key-only Decided per peer voter");
  assert_eq!(commit_cnt, 3, "every voter commits Slot(0)");

  for &id in &[NodeId(2), NodeId(3)] {
    let rep = reps.get(&id).unwrap();
    let decided = rep
      .decided_shared(Slot(0))
      .expect("peer must decide Slot(0)");
    let cached = rep
      .shared_payload_by_key(key)
      .expect("peer must keep the shared payload cached");
    assert!(
      Rc::ptr_eq(decided.shared_payload(), &cached),
      "key-only decision must reuse the cached Rc<[u8]> allocation"
    );
    assert_eq!(decided.payload(), &payload[..]);
  }
  OK
}

#[test]
fn gv1_11_key_only_decided_without_cached_payload_requests_catchup_then_commits() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut r1 = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut r2 = Replica::new(cfg_for(NodeId(2), &members))?;
  let mut r3 = Replica::new(cfg_for(NodeId(3), &members))?;

  let raw = vec![0x33_u8; 1024];
  let (key, init_acts) = r1.propose_shared(Rc::from(raw.clone()))?;
  let mut q = VecDeque::new();
  let origin_done = ack_all_persists(&mut r1, init_acts, &mut q);
  assert!(origin_done.is_empty());

  // Deliver RecordReq only to NodeId(2); NodeId(3) never observes the payload bytes.
  let mut r2_replies = VecDeque::new();
  while let Some(env) = q.pop_front() {
    if env.to == NodeId(2) {
      let mut sub = VecDeque::new();
      let acts = r2.step(Input::Msg(env))?;
      let _ = ack_all_persists(&mut r2, acts, &mut sub);
      r2_replies.extend(sub);
    }
  }

  let reply_env = r2_replies
    .pop_front()
    .expect("NodeId(2) must answer with RecordReply");
  let dec_acts = r1.step(Input::Msg(reply_env))?;
  let mut q_dec = VecDeque::new();
  let r1_done = ack_all_persists(&mut r1, dec_acts, &mut q_dec);
  assert!(
    r1_done
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
  );

  let key_only_env = q_dec
    .into_iter()
    .find(|env| env.to == NodeId(3))
    .expect("leader must broadcast Decided to NodeId(3)");
  assert!(matches!(&key_only_env.msg, Msg::Decided { proposal, .. } if proposal.is_key_only()));
  assert_eq!(r3.cached_payload_count(), 0);

  // NodeId(3) cannot decide without bytes: it requests catch-up instead.
  let r3_acts = r3.step(Input::Msg(key_only_env))?;
  assert!(
    r3_acts.iter().all(|a| !matches!(a, Action::Commit { .. })),
    "key-only decision must not commit without local payload bytes"
  );
  assert!(
    r3_acts.iter().any(|a| matches!(
      a,
      Action::Send(Envelope {
        msg: Msg::CatchUpReq { from_slot: Slot(0) },
        ..
      })
    )),
    "missed payload must trigger CatchUpReq from the decided slot"
  );
  assert_eq!(r3.decided_key(Slot(0)), None);

  let catchup_acts = r3.step(Input::Msg(Envelope {
    from: NodeId(1),
    to: NodeId(3),
    msg: Msg::CatchUpReply {
      entry_li: vec![(
        Slot(0),
        Proposal {
          priority: LEADER_PRIORITY,
          key,
          payload: raw.clone(),
        },
      )],
      snap_slot: None,
    },
  }))?;
  let mut q3 = VecDeque::new();
  let r3_done = ack_all_persists(&mut r3, catchup_acts, &mut q3);
  assert!(matches!(
    r3_done.as_slice(),
    [Action::Commit { slot: Slot(0), key: ck, payload }] if *ck == key && payload == &raw
  ));
  OK
}

#[test]
fn gv1_11_read_barrier_rounds_allocate_zero_wal_slot_and_emit_zero_persist() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members))?;
  let ckpt_len = rep.export_checkpoint(None).len();
  let open_slot = rep.next_open_slot_hint();
  let durable_slot = rep.durable_next_commit_slot();

  for round in 0..3_u64 {
    let (read_id, act_li) = rep.begin_read_barrier()?;
    assert!(
      act_li
        .iter()
        .all(|a| matches!(a, ReadAction::SendReq { .. })),
      "round {round} must only probe peers without allocating a WAL slot"
    );
    let req = act_li
      .iter()
      .find_map(|a| match a {
        ReadAction::SendReq { to, req } if *to == NodeId(2) => Some(*req),
        _ => None,
      })
      .expect("barrier must probe every peer voter");
    assert_eq!(req.read_id, read_id);
    assert_eq!(req.min_committed, Slot(0));
    let reader_incarnation = rep.incarnation();
    assert_eq!(req.reader_incarnation, reader_incarnation);

    let ready = rep.on_read_reply(
      NodeId(2),
      ReadReply {
        read_id,
        reader_incarnation,
        high_water: open_slot,
      },
    );
    assert_eq!(
      ready,
      vec![ReadAction::Ready {
        read_id,
        high_water: open_slot,
      }],
      "round {round} must resolve on the existing WAL frontier"
    );
    assert_eq!(rep.pending_read_barrier_count(), 0);
    assert_eq!(rep.next_open_slot_hint(), open_slot);
    assert_eq!(rep.durable_next_commit_slot(), durable_slot);
  }

  assert_eq!(
    rep.export_checkpoint(None).len(),
    ckpt_len,
    "read barriers must not add WAL records that trigger fsync"
  );
  assert_eq!(rep.cached_payload_count(), 0);
  OK
}

#[test]
fn gv1_11_read_barrier_rejects_delayed_replies_across_read_only_restarts() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut reps = HashMap::with_capacity(3);
  for &id in &members {
    reps.insert(id, Replica::new(cfg_for(id, &members))?);
  }

  // Commit Slot(0) on all three voters.
  let (_, acts0) = reps
    .get_mut(&NodeId(1))
    .unwrap()
    .propose_shared(Rc::from(b"slot-0".as_slice()))?;
  let mut queue = VecDeque::new();
  let emitted0 = drive_cluster_one_slot(&mut reps, &mut queue, acts0, NodeId(1));
  assert_eq!(
    emitted0
      .iter()
      .filter(|(_, a)| matches!(a, Action::Commit { slot: Slot(0), .. }))
      .count(),
    3
  );

  // A's durable checkpoint through Slot(0) carries incarnation 1.
  let mut disk_a = reps.get(&NodeId(1)).unwrap().export_checkpoint(None);
  assert!(
    disk_a
      .iter()
      .any(|r| matches!(r, PersistRecord::Incarnation(1)))
  );

  // A starts read id 0 before restart; record B's delayed high_water=1 reply.
  let (old_read_id, old_acts) = reps.get_mut(&NodeId(1)).unwrap().begin_read_barrier()?;
  assert_eq!(old_read_id, 0);
  let old_req = old_acts
    .iter()
    .find_map(|a| match a {
      ReadAction::SendReq { to, req } if *to == NodeId(2) => Some(*req),
      _ => None,
    })
    .expect("A must probe B");
  assert_eq!(old_req.reader_incarnation, 1);
  let old_reply = match reps
    .get(&NodeId(2))
    .unwrap()
    .on_read_req(NodeId(1), old_req)
    .expect("B must answer old read")
  {
    ReadAction::SendReply { to, reply } => {
      assert_eq!(to, NodeId(1));
      assert_eq!(reply.high_water, Slot(1));
      reply
    }
    other => panic!("expected ReadAction::SendReply, got {other:?}"),
  };

  // Remove A; B and C commit Slot(1) without A.
  reps.remove(&NodeId(1));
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
  assert_eq!(reps.get(&NodeId(2)).unwrap().high_water(), Slot(2));

  // First read-only restart: recover A1 and durably record startup incarnation 2.
  let mut a1 = Replica::recover(cfg_for(NodeId(1), &members), &disk_a, 1)?;
  assert_eq!(a1.incarnation(), 2);
  persist_startup_incarnation(&mut a1, &mut disk_a);
  assert!(a1.is_incarnation_persisted());
  assert!(
    disk_a
      .iter()
      .any(|r| matches!(r, PersistRecord::Incarnation(2)))
  );

  // Read ids restart at 0, but the delayed incarnation-1 reply must not count.
  let (read1, acts1) = a1.begin_read_barrier()?;
  assert_eq!(read1, 0);
  assert!(acts1.iter().all(|act| matches!(
    act,
    ReadAction::SendReq { req, .. } if req.reader_incarnation == 2
  )));
  assert!(
    a1.on_read_reply(NodeId(2), old_reply).is_empty(),
    "delayed reply from incarnation 1 must not count after first restart"
  );
  assert_eq!(a1.pending_read_barrier_count(), 1);

  // Hold a reply to A1's own read so it can be delayed across a second restart.
  let req1 = acts1
    .iter()
    .find_map(|a| match a {
      ReadAction::SendReq { to, req } if *to == NodeId(2) => Some(*req),
      _ => None,
    })
    .expect("A1 must probe B");
  let delayed_reply = match reps
    .get(&NodeId(2))
    .unwrap()
    .on_read_req(NodeId(1), req1)
    .expect("B must answer A1 read")
  {
    ReadAction::SendReply { to, reply } => {
      assert_eq!(to, NodeId(1));
      assert_eq!(reply.reader_incarnation, 2);
      assert_eq!(reply.high_water, Slot(2));
      reply
    }
    other => panic!("expected ReadAction::SendReply, got {other:?}"),
  };

  // Second read-only restart from the same durable records records incarnation 3.
  let mut a2 = Replica::recover(cfg_for(NodeId(1), &members), &disk_a, 2)?;
  assert_eq!(a2.incarnation(), 3);
  persist_startup_incarnation(&mut a2, &mut disk_a);
  assert!(a2.is_incarnation_persisted());
  assert!(
    disk_a
      .iter()
      .any(|r| matches!(r, PersistRecord::Incarnation(3)))
  );
  let (read2, acts2) = a2.begin_read_barrier()?;
  assert_eq!(read2, 0);
  assert!(acts2.iter().all(|act| matches!(
    act,
    ReadAction::SendReq { req, .. } if req.reader_incarnation == 3
  )));
  assert!(
    a2.on_read_reply(NodeId(2), delayed_reply).is_empty(),
    "delayed reply from incarnation 2 must not count after second restart"
  );
  assert_eq!(a2.pending_read_barrier_count(), 1);

  // Durable progress alone is insufficient without a fresh-majority reply.
  let catchup_acts = a2.step(Input::Msg(Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(1),
      proposal: slot1_prop,
    },
  }))?;
  let mut sub = VecDeque::new();
  let committed = ack_all_persists(&mut a2, catchup_acts, &mut sub);
  assert!(
    committed
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(1), .. }))
  );
  assert!(a2.poll_read_barriers().is_empty());
  assert_eq!(a2.pending_read_barrier_count(), 1);

  // A fresh reply carrying incarnation 3 and high_water=2 finally unlocks Ready.
  let ready = a2.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: read2,
      reader_incarnation: 3,
      high_water: Slot(2),
    },
  );
  assert_eq!(
    ready,
    vec![ReadAction::Ready {
      read_id: read2,
      high_water: Slot(2),
    }]
  );
  assert_eq!(a2.pending_read_barrier_count(), 0);
  assert_eq!(a2.next_open_slot_hint(), Slot(2));
  OK
}

#[test]
fn gv1_11_snapshot_incarnation_bump_persists_new_record_before_read() -> Void {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let members = vec![a, b, c];
  let mut rep = Replica::new(cfg_for(a, &members))?;
  let genesis = VoterConfig::genesis(members.clone())?;
  let snap =
    Snapshot::new_with_cfg(Slot(0), Vec::new(), genesis).with_origin_watermarks(vec![(a, 2, 1)]);

  let inst_acts = rep.step(Input::InstallSnapshot(snap))?;
  let inst_id = inst_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist {
        id,
        mode: quepaxa_io::PersistMode::Replace,
        records,
        ..
      } if records
        .iter()
        .any(|rec| matches!(rec, PersistRecord::Incarnation(3))) =>
      {
        Some(*id)
      }
      _ => None,
    })
    .expect("InstallSnapshot must emit Replace persist containing Incarnation(3)");
  assert_eq!(rep.incarnation(), 1);
  let follow = rep.step(Input::Persisted(inst_id))?;
  assert_eq!(rep.incarnation(), 3);
  assert!(
    rep.is_incarnation_persisted(),
    "Replace persist carrying Incarnation(3) must mark the raised incarnation durable"
  );
  assert!(
    follow.iter().all(|act| !matches!(
      act,
      Action::Persist {
        mode: quepaxa_io::PersistMode::Append,
        records,
        ..
      } if records
        .iter()
        .any(|rec| matches!(rec, PersistRecord::Incarnation(3)))
    )),
    "must not emit a redundant Append Incarnation(3) after Replace already persisted it"
  );
  OK
}
