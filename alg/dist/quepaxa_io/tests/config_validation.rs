#[path = "common/cfg.rs"]
mod cfg;

use aok::{OK, Void};
use cfg::cfg_for;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusErr, DropReason, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg,
  PersistMode, PersistRecord, Proposal, Register, Replica, Slot, Snapshot, ValueKey, VoterConfig,
  VoterPhase,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

#[test]
fn install_snapshot_crash_and_validation() -> Void {
  let member_li: Vec<NodeId> = (1..=5).map(NodeId).collect();
  let mut rep = Replica::new(cfg_for(NodeId(5), &member_li))?;

  // Corrupted snapshot is rejected without mutating replica state.
  let mut bad = Snapshot::new(Slot(4), b"good-state".to_vec());
  bad.state_byte[0] ^= 0xFF;
  assert!(!bad.verify());
  assert_eq!(
    rep.step(Input::InstallSnapshot(bad)).unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  assert_eq!(rep.next_commit_slot(), Slot(0));
  assert_eq!(rep.snap_through(), None);

  // Valid snapshot emits atomic Replace before updating durable state.
  let good = Snapshot::new(Slot(4), b"good-state".to_vec());
  assert!(good.verify());
  let act_li = rep.step(Input::InstallSnapshot(good.clone()))?;
  assert!(matches!(
    act_li.first(),
    Some(Action::Persist {
      mode: PersistMode::Replace,
      ..
    })
  ));

  // Crash before Replace: recovering from empty disk keeps frontier 0 safely.
  let r_before = Replica::recover(cfg_for(NodeId(5), &member_li), &[], 10)?;
  assert_eq!(r_before.next_commit_slot(), Slot(0));

  // Crash after Replace: recovering preserves snapshot slot and explicit clock.
  let records = match &act_li[0] {
    Action::Persist { records, .. } => records.clone(),
    _ => panic!("expected Persist"),
  };
  let r_after = Replica::recover(cfg_for(NodeId(5), &member_li), &records, 42)?;
  assert_eq!(r_after.next_commit_slot(), Slot(5));
  assert_eq!(r_after.snap_through(), Some(Slot(4)));
  assert_eq!(r_after.tick_now(), 42);

  // Mismatched member set is rejected explicitly on recovery.
  let wrong_members: Vec<NodeId> = vec![NodeId(1), NodeId(2), NodeId(5)];
  assert_eq!(
    Replica::recover(cfg_for(NodeId(5), &wrong_members), &records, 42).unwrap_err(),
    ConsensusErr::MemberMismatch
  );

  // Corrupt snapshot inside durable log is rejected on recovery.
  let mut bad_records = records;
  for rec in &mut bad_records {
    if let PersistRecord::Snapshot(s) = rec {
      s.crc32 ^= 1;
    }
  }
  assert_eq!(
    Replica::recover(cfg_for(NodeId(5), &member_li), &bad_records, 42).unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );

  // Verify InstallSnapshot does NOT advance in-memory state before Persisted arrives,
  // and StorageFailed permanently fences the replica without mutating state.
  let mut rep2 = Replica::new(cfg_for(NodeId(5), &member_li))?;
  let (prop_key, prop_acts) = rep2.propose(b"in-flight".to_vec())?;
  assert!(!prop_acts.is_empty());
  let snap_acts = rep2.step(Input::InstallSnapshot(good))?;
  assert_eq!(rep2.next_commit_slot(), Slot(0));
  assert_eq!(rep2.snap_through(), None);
  let snap_pid = match &snap_acts[0] {
    Action::Persist { id, .. } => *id,
    _ => panic!("expected Replace Persist"),
  };

  // Feed StorageFailed: replica permanently fences and drops unfinished proposal.
  let fenced_acts = rep2.step(Input::StorageFailed)?;
  assert!(rep2.is_fenced());
  assert_eq!(rep2.snap_through(), None);
  assert_eq!(rep2.next_commit_slot(), Slot(0));
  assert!(fenced_acts.contains(&Action::Dropped {
    key: prop_key,
    slot: Some(Slot(0)),
    reason: DropReason::Fenced,
  }));
  assert_eq!(
    rep2.propose(b"after-fence".to_vec()).unwrap_err(),
    ConsensusErr::Fenced
  );
  assert_eq!(
    rep2.step(Input::Persisted(snap_pid)).unwrap_err(),
    ConsensusErr::Fenced
  );
  assert_eq!(
    rep2.compact_through(Slot(0), Vec::new()).unwrap_err(),
    ConsensusErr::Fenced
  );
  OK
}

#[test]
fn rv11_01_recover_replays_valid_config_over_large_data_and_rejects_invalid_config() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let cfg = cfg_for(a, &[a, b, c]);

  // Committed ordinary proposals (large payloads), one valid Joint config at slot 2,
  // and one decided-but-uncommitted bogus Finalize at slot 3 (>= durable_next_commit_slot).
  let valid_joint = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let future_bogus = ConfigCmd::Finalize {
    cfg_epoch: 99,
    new_li: vec![d],
  };
  let base_records = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 10,
      next_seq: 4,
      next_commit_slot: 3,
      snap_through: None,
      voter_cfg: None,
    },
    PersistRecord::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 0,
        },
        payload: vec![0xAB; 16 * 1024],
      },
    },
    PersistRecord::Decided {
      slot: Slot(1),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 1,
        },
        payload: vec![0xCD; 16 * 1024],
      },
    },
    PersistRecord::Decided {
      slot: Slot(2),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 2,
        },
        payload: valid_joint.encode(),
      },
    },
    PersistRecord::Decided {
      slot: Slot(3),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 3,
        },
        payload: future_bogus.encode(),
      },
    },
  ];
  let rep = Replica::recover(cfg.clone(), &base_records, 10)?;
  assert_eq!(rep.latest_cfg().cfg_epoch, 1);
  assert_eq!(
    rep.latest_cfg().effective_slot,
    Slot(2 + quepaxa_io::CFG_LAG)
  );
  assert!(rep.latest_cfg().is_joint());
  assert_eq!(rep.committed_cfg().cfg_epoch, 0);

  // A committed invalid config transition (Finalize directly from Single / skipped epoch)
  // below durable_next_commit_slot must fail closed rather than silently staying stale.
  let bad_records = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 10,
      next_seq: 1,
      next_commit_slot: 1,
      snap_through: None,
      voter_cfg: None,
    },
    PersistRecord::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: 0,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 0,
        },
        payload: ConfigCmd::Finalize {
          cfg_epoch: 1,
          new_li: vec![a, b, d],
        }
        .encode(),
      },
    },
  ];
  let err = Replica::recover(cfg, &bad_records, 10).unwrap_err();
  assert_eq!(err, ConsensusErr::MemberMismatch);
  OK
}

#[test]
fn rv21_04_online_invalid_config_and_invalid_snap_cfg_fail_closed() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(c, &[a, b, c]))?;

  // Propose 3 local slots; slots 0 and 1 will be overwritten by decided messages
  // while slot 2 (local_key2) stays unfinished in proposer_map.
  let (_, p0_acts) = rep.propose(b"p0".to_vec())?;
  let (_, p1_acts) = rep.propose(b"p1".to_vec())?;
  let (local_key2, p2_acts) = rep.propose(b"pending-slot-2".to_vec())?;

  let bad_cfg_payload = ConfigCmd::Finalize {
    cfg_epoch: 1,
    new_li: vec![a, b, d],
  }
  .encode();
  let dec0 = rep.step(Input::Msg(Envelope {
    from: a,
    to: c,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 1,
        },
        payload: bad_cfg_payload,
      },
    },
  }))?;
  let dec1 = rep.step(Input::Msg(Envelope {
    from: a,
    to: c,
    msg: Msg::Decided {
      slot: Slot(1),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 2,
        },
        payload: b"slot-1-after-bad-cfg".to_vec(),
      },
    },
  }))?;

  let mut pids = Vec::new();
  for act in p0_acts
    .into_iter()
    .chain(p1_acts)
    .chain(p2_acts)
    .chain(dec0)
    .chain(dec1)
  {
    if let Action::Persist { id, .. } = act {
      pids.push(id);
    }
  }
  assert!(!pids.is_empty());

  let mut emitted = Vec::new();
  for pid in pids {
    if !rep.is_fenced() {
      emitted.extend(rep.step(Input::Persisted(pid))?);
    }
  }

  assert!(rep.is_fenced());
  assert!(
    !emitted
      .iter()
      .any(|a| matches!(a, Action::ConfigChanged { .. })),
    "invalid ConfigCmd must not emit Action::ConfigChanged"
  );
  assert!(
    !emitted
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(1), .. })),
    "subsequent slot 1 must not commit after invalid ConfigCmd"
  );
  assert!(
    emitted.contains(&Action::Dropped {
      key: local_key2,
      slot: Some(Slot(2)),
      reason: DropReason::Fenced,
    }),
    "unfinished local proposal must receive DropReason::Fenced, got {emitted:?}"
  );

  // Invalid voter_cfg inside Snapshot must be rejected with zero SnapshotInstalled.
  let mut rep_snap = Replica::new(cfg_for(c, &[a, b, c]))?;
  let invalid_vc = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(5),
    phase: VoterPhase::Single {
      voter_li: vec![b, a], // unsorted / invalid
    },
  };
  let bad_snap = Snapshot::new_with_cfg(Slot(4), b"snap-state".to_vec(), invalid_vc);
  assert_eq!(
    rep_snap.step(Input::InstallSnapshot(bad_snap)).unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  assert_eq!(rep_snap.snap_through(), None);
  OK
}

#[test]
fn cs1_01_uncommitted_config_prev_agg_allows_lagged_next_slot() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c]))?;

  let joint_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: b,
      incarnation: 0,
      seq: 1,
    },
    payload: ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    }
    .encode(),
  };
  let ord_prop = Proposal {
    priority: LEADER_PRIORITY - 1,
    key: ValueKey {
      origin: c,
      incarnation: 0,
      seq: 1,
    },
    payload: b"ordinary-x".to_vec(),
  };

  // Directly verify Register::contains_config covers prev_agg too.
  let mut reg = Register::default();
  assert!(reg.record(FIRST_STEP, joint_prop.clone()));
  assert!(reg.record(FIRST_STEP + 1, ord_prop.clone()));
  assert!(reg.contains_config());

  // Step 4 records Joint, then step 5 moves Joint into prev_agg under ordinary X.
  for (step, prop) in [(FIRST_STEP, joint_prop), (FIRST_STEP + 1, ord_prop)] {
    let acts = rep.step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(0),
        step,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: prop,
      },
    }))?;
    for act in acts {
      if let Action::Persist { id, .. } = act {
        let _ = rep.step(Input::Persisted(id))?;
      }
    }
  }

  // Plan A: CFG_LAG > 1 means slot 1 runs under epoch 0 regardless of slot 0, so no blocking occurs.
  let slot1_acts = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::RecordReq {
      slot: Slot(1),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 2,
        },
        payload: b"slot-1-lagged".to_vec(),
      },
    },
  }))?;
  assert!(
    slot1_acts.iter().any(|act| matches!(
      act,
      Action::Persist { then, .. }
        if then.iter().any(|env| matches!(env.msg, Msg::RecordReply { slot: Slot(1), .. }))
    )),
    "slot 1 RecordReq must proceed under epoch 0 while slot 0 holds Joint in prev_agg: {slot1_acts:?}"
  );
  OK
}

#[test]
fn cs1_03_non_voter_decided_catchup_payload_cap_and_conflict_fence() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut cfg = cfg_for(a, &[a, b, c]);
  cfg.max_payload_byte = 64;
  let mut rep = Replica::new(cfg)?;
  let _ = rep.add_learner(d)?;

  let rogue_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: d,
      incarnation: 0,
      seq: 1,
    },
    payload: b"from-non-voter".to_vec(),
  };

  // Non-voter Decided and CatchUpReply (snapshot and entries) must produce zero actions.
  let d_dec = rep.step(Input::Msg(Envelope {
    from: d,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: rogue_prop.clone(),
    },
  }))?;
  assert!(d_dec.is_empty());

  let d_snap = rep.step(Input::Msg(Envelope {
    from: d,
    to: a,
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(99)),
    },
  }))?;
  assert!(d_snap.is_empty());

  let d_cu = rep.step(Input::Msg(Envelope {
    from: d,
    to: a,
    msg: Msg::CatchUpReply {
      entry_li: vec![(Slot(0), rogue_prop)],
      snap_slot: None,
    },
  }))?;
  assert!(d_cu.is_empty());
  assert_eq!(rep.committed_slot(), None);

  // Oversized Decided from a legitimate voter must be dropped without persisting.
  let big = rep.step(Input::Msg(Envelope {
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
        payload: vec![0x55; 65],
      },
    },
  }))?;
  assert!(big.is_empty());

  // Valid Decided on slot 0 from voter B, local in-flight proposal on slot 1, then conflicting
  // ValueKey on slot 0 from voter C -> replica must fence immediately and drop slot 1 with Fenced.
  let mut pending_pids = Vec::new();
  let dec0 = rep.step(Input::Msg(Envelope {
    from: b,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: b,
          incarnation: 0,
          seq: 2,
        },
        payload: b"ok-slot-0".to_vec(),
      },
    },
  }))?;
  for act in dec0 {
    if let Action::Persist { id, .. } = act {
      pending_pids.push(id);
    }
  }
  let (local_key, p1_acts) = rep.propose(b"in-flight-1".to_vec())?;
  for act in p1_acts {
    if let Action::Persist { id, .. } = act {
      pending_pids.push(id);
    }
  }
  for pid in pending_pids {
    let _ = rep.step(Input::Persisted(pid))?;
  }

  let conflict_acts = rep.step(Input::Msg(Envelope {
    from: c,
    to: a,
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: c,
          incarnation: 0,
          seq: 3,
        },
        payload: b"conflict-slot-0".to_vec(),
      },
    },
  }))?;
  assert!(rep.is_fenced());
  assert!(conflict_acts.contains(&Action::Dropped {
    key: local_key,
    slot: Some(Slot(1)),
    reason: DropReason::Fenced,
  }));
  assert!(
    !conflict_acts
      .iter()
      .any(|a| matches!(a, Action::Persist { .. } | Action::Commit { .. }))
  );

  // Conflicting CatchUpReply from a legitimate voter must also fence immediately.
  let mut rep_cu = Replica::new(cfg_for(a, &[a, b, c]))?;
  let dec_cu = rep_cu.step(Input::Msg(Envelope {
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
        payload: b"v1".to_vec(),
      },
    },
  }))?;
  for act in dec_cu {
    if let Action::Persist { id, .. } = act {
      let _ = rep_cu.step(Input::Persisted(id))?;
    }
  }
  let (cu_local, _) = rep_cu.propose(b"local-1".to_vec())?;
  let cu_conflict = rep_cu.step(Input::Msg(Envelope {
    from: c,
    to: a,
    msg: Msg::CatchUpReply {
      entry_li: vec![(
        Slot(0),
        Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: c,
            incarnation: 0,
            seq: 2,
          },
          payload: b"v2".to_vec(),
        },
      )],
      snap_slot: None,
    },
  }))?;
  assert!(rep_cu.is_fenced());
  assert!(cu_conflict.contains(&Action::Dropped {
    key: cu_local,
    slot: Some(Slot(1)),
    reason: DropReason::Fenced,
  }));
  OK
}

#[test]
fn cs1_04_recover_preserves_intermediate_epoch_cfg_history_and_export_self_consistent() -> Void {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let cfg = cfg_for(a, &[a, b, c]);
  let joint_cmd = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let fin_cmd = ConfigCmd::Finalize {
    cfg_epoch: 2,
    new_li: vec![a, b, d],
  };
  let joint_slot = 5u64;
  let joint_eff = joint_slot + quepaxa_io::CFG_LAG;
  let fin_slot = joint_eff;
  let fin_eff = fin_slot + quepaxa_io::CFG_LAG;
  let wal = vec![
    PersistRecord::Meta {
      member_li: vec![a, b, c],
      tick_now: 20,
      next_seq: 10,
      next_commit_slot: fin_eff + 2,
      snap_through: None,
      voter_cfg: None,
    },
    PersistRecord::Decided {
      slot: Slot(4),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 4,
        },
        payload: b"data-4".to_vec(),
      },
    },
    PersistRecord::Decided {
      slot: Slot(joint_slot),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 5,
        },
        payload: joint_cmd.encode(),
      },
    },
    PersistRecord::Decided {
      slot: Slot(fin_slot),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 6,
        },
        payload: fin_cmd.encode(),
      },
    },
    PersistRecord::Decided {
      slot: Slot(fin_eff + 1),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: a,
          incarnation: 0,
          seq: 7,
        },
        payload: b"data-tail".to_vec(),
      },
    },
  ];
  let mut rep = Replica::recover(cfg.clone(), &wal, 20)?;
  let (snap4, compact_act) = rep.compact_through(Slot(4), b"snap-4".to_vec())?;
  assert_eq!(snap4.voter_cfg.as_ref().map(|vc| vc.cfg_epoch), Some(0));
  let (pid, records) = match compact_act {
    Action::Persist { id, records, .. } => (id, records),
    _ => panic!("expected Replace Persist"),
  };
  let _ = rep.step(Input::Persisted(pid))?;

  let mut recovered = Replica::recover(cfg.clone(), &records, 25)?;
  assert_eq!(recovered.config_at(Slot(4)).cfg_epoch, 0);
  assert_eq!(recovered.config_at(Slot(joint_eff)).cfg_epoch, 1);
  assert!(matches!(
    recovered.config_at(Slot(joint_eff)).phase,
    VoterPhase::Joint { .. }
  ));
  assert_eq!(recovered.config_at(Slot(fin_eff)).cfg_epoch, 2);
  assert_eq!(
    recovered.config_at(Slot(fin_eff)).phase,
    VoterPhase::Single {
      voter_li: vec![a, b, d]
    }
  );

  // Subsequent compaction just before Finalize effective_slot embeds intermediate epoch 1!
  let (snap_mid, _) = recovered.compact_through(Slot(fin_eff - 2), b"snap-mid".to_vec())?;
  assert_eq!(snap_mid.voter_cfg.as_ref().map(|vc| vc.cfg_epoch), Some(1));
  assert_eq!(
    snap_mid.pending_cfg.as_ref().map(|vc| vc.cfg_epoch),
    Some(2)
  );

  // Self-consistent export_checkpoint(None) after compaction recovers cleanly.
  let exported = recovered.export_checkpoint(None);
  let re_exported = Replica::recover(cfg, &exported, 30)?;
  assert_eq!(re_exported.committed_cfg().cfg_epoch, 2);

  // Installing voter_cfg: None snapshot on an epoch > 0 replica fails closed.
  assert_eq!(
    recovered
      .step(Input::InstallSnapshot(Snapshot::new(
        Slot(fin_eff + 2),
        b"missing-cfg".to_vec(),
      )))
      .unwrap_err(),
    ConsensusErr::CorruptSnapshot
  );
  OK
}
