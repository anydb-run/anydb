//! P0 regression tests for CS1_02 and CS1_03 in `quepaxa_io`.

use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, ConsensusErr, DropReason, Envelope, FIRST_STEP, Input, LEADER_PRIORITY,
  Msg, PersistMode, PersistRecord, Proposal, ReadAction, Replica, Slot, Snapshot, ValueKey,
};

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

fn ack_all(rep: &mut Replica, acts: Vec<Action>) -> Vec<Action> {
  let mut out = Vec::new();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist { id, then, .. } => {
        for env in then {
          out.push(Action::Send(env));
        }
        pids.push(id);
      }
      other => out.push(other),
    }
  }
  for pid in pids {
    let more = rep.step(Input::Persisted(pid)).unwrap();
    if !more.is_empty() {
      out.extend(ack_all(rep, more));
    }
  }
  out
}

#[test]
fn cs1_02_self_fence_immediately_fails_pending_read_barriers_and_bumps_seq() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members)).map_err(|e| e.to_string())?;

  // Commit slot 0 with key k0.
  let k0 = ValueKey {
    origin: NodeId(2),
    incarnation: 1,
    seq: 1,
  };
  let env0 = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: k0,
        payload: b"slot-0".to_vec(),
      },
    },
  };
  let acts0 = rep.step(Input::Msg(env0)).map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, acts0);
  assert_eq!(rep.next_commit_slot(), Slot(1));

  // Start a local proposal (remains uncommitted) and a pending slotless read barrier.
  let (live_key, prop_acts) = rep.propose(b"slot-1".to_vec()).map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, prop_acts);
  let (read_id, _) = rep.begin_read_barrier().map_err(|e| e.to_string())?;
  assert_eq!(rep.pending_read_barrier_count(), 1);
  let seq_before = rep.read_barrier_finished_seq();

  // Trigger an internal self-fence via a conflicting Decided on slot 0.
  let k_conflict = ValueKey {
    origin: NodeId(3),
    incarnation: 1,
    seq: 1,
  };
  let conflict_env = Envelope {
    from: NodeId(3),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: k_conflict,
        payload: b"slot-0-conflict".to_vec(),
      },
    },
  };
  let fence_acts = rep
    .step(Input::Msg(conflict_env))
    .map_err(|e| e.to_string())?;
  assert!(rep.is_fenced());
  assert_eq!(rep.pending_read_barrier_count(), 0);
  assert_ne!(rep.read_barrier_finished_seq(), seq_before);
  assert!(fence_acts.iter().any(|act| matches!(
    act,
    Action::Dropped {
      key,
      reason: DropReason::Fenced,
      ..
    } if *key == live_key
  )));

  // poll_read_barriers surfaces the Failed signal once, and take_read_barrier_result returns Err(Fenced).
  assert_eq!(
    rep.poll_read_barriers(),
    vec![ReadAction::Failed {
      read_id,
      reason: ConsensusErr::Fenced,
    }]
  );
  assert_eq!(rep.poll_read_barriers(), Vec::new());
  assert_eq!(
    rep.take_read_barrier_result(read_id),
    Some(Err(ConsensusErr::Fenced))
  );
  Ok(())
}

#[test]
fn cs1_03_pending_install_gates_decisions_and_abort_stale_replace_resumes() -> TestRes {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members)).map_err(|e| e.to_string())?;

  // Decide slot 1 (leaving slot 0 as a gap) and slot 5, then persist them.
  for slot_idx in [1_u64, 5] {
    let env = Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(slot_idx),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 1,
            seq: slot_idx + 1,
          },
          payload: format!("slot-{slot_idx}").into_bytes(),
        },
      },
    };
    let acts = rep.step(Input::Msg(env)).map_err(|e| e.to_string())?;
    let _ = ack_all(&mut rep, acts);
  }
  assert_eq!(rep.next_commit_slot(), Slot(0));

  // Begin installing snapshot through slot 4 (emits Replace with PersistId).
  let snap = Snapshot::new(Slot(4), b"snap-4".to_vec());
  let install_acts = rep
    .step(Input::InstallSnapshot(snap))
    .map_err(|e| e.to_string())?;
  let replace_id = install_acts
    .iter()
    .find_map(|act| match act {
      Action::Persist {
        id,
        mode: PersistMode::Replace,
        ..
      } => Some(*id),
      _ => None,
    })
    .ok_or_else(|| String::from("expected Replace persist action"))?;
  assert!(rep.has_pending_persist());

  // While Replace is pending, CatchUpReply filling gap slot 0..=4 and slot 6 must NOT advance next_commit_slot.
  let catchup = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReply {
      entry_li: vec![
        (
          Slot(0),
          Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: NodeId(2),
              incarnation: 1,
              seq: 1,
            },
            payload: b"slot-0".to_vec(),
          },
        ),
        (
          Slot(6),
          Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: NodeId(2),
              incarnation: 1,
              seq: 7,
            },
            payload: b"slot-6".to_vec(),
          },
        ),
      ],
      snap_slot: None,
    },
  };
  let cu_acts = rep.step(Input::Msg(catchup)).map_err(|e| e.to_string())?;
  // Slot 6 was recorded as Decided, while slot 0 <= 4 was skipped and drain_commit stayed gated.
  assert_eq!(rep.next_commit_slot(), Slot(0));
  assert!(rep.decided_key(Slot(0)).is_none());
  assert!(rep.decided_key(Slot(6)).is_some());
  assert!(!cu_acts.iter().any(|act| matches!(
    act,
    Action::Persist { records, .. }
      if records.iter().any(|r| matches!(r, PersistRecord::CommitFrontier { .. }))
  )));
  let _ = ack_all(&mut rep, cu_acts);
  assert_eq!(rep.next_commit_slot(), Slot(0));

  // Aborting stale Replace releases pending_install_through and unpersisted_slots without fencing.
  let abort_acts = rep.abort_stale_replace(replace_id);
  assert!(!rep.is_fenced());
  assert!(!rep.has_pending_persist());
  assert!(abort_acts.is_empty());

  // Now slot 0 can be decided and drains cleanly through slot 1 (and up to slot 2 if decided).
  let reg_env = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: NodeId(2),
          incarnation: 1,
          seq: 1,
        },
        payload: b"slot-0".to_vec(),
      },
    },
  };
  let _ = FIRST_STEP;
  let acts0 = rep.step(Input::Msg(reg_env)).map_err(|e| e.to_string())?;
  let committed = ack_all(&mut rep, acts0);
  assert_eq!(rep.next_commit_slot(), Slot(2));
  assert!(
    committed
      .iter()
      .any(|act| matches!(act, Action::Commit { slot: Slot(1), .. }))
  );
  Ok(())
}
