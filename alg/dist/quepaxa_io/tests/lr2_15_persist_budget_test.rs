//! Regression tests (`LR2_15`) for gap-recovery and `step_persisted_with` persist permit budgets.

#[path = "common/cfg.rs"]
mod cfg;

use cfg::cfg_for;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, Envelope, Input, LEADER_PRIORITY, Msg, PersistId, PersistMode, PersistRecord, Proposal,
  Replica, Slot, Snapshot, ValueKey,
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

fn count_persists(acts: &[Action]) -> usize {
  acts
    .iter()
    .filter(|act| matches!(act, Action::Persist { .. }))
    .count()
}

fn first_pid(acts: &[Action]) -> PersistId {
  acts
    .iter()
    .find_map(|act| match act {
      Action::Persist { id, .. } => Some(*id),
      _ => None,
    })
    .expect("expected Action::Persist")
}

fn persisted_record_req_slots(acts: &[Action]) -> Vec<Slot> {
  let mut slots: Vec<Slot> = acts
    .iter()
    .filter_map(|act| match act {
      Action::Persist { then, .. } => Some(then.iter()),
      _ => None,
    })
    .flatten()
    .filter_map(|env| match env.msg {
      Msg::RecordReq { slot, .. } => Some(slot),
      _ => None,
    })
    .collect();
  slots.sort_unstable();
  slots.dedup();
  slots
}

fn seed_decided(rep: &mut Replica, from: NodeId, to: NodeId, slot: Slot, seq: u64) {
  let acts = rep
    .step(Input::Msg(Envelope {
      from,
      to,
      msg: Msg::Decided {
        slot,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: from,
            incarnation: 0,
            seq,
          },
          payload: format!("dec-{seq}").into_bytes(),
        },
      },
    }))
    .unwrap();
  let _ = ack_all(rep, acts, &mut Vec::new());
}

#[test]
fn lr2_15_step_tick_gap_budget_respects_single_permit() {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  seed_decided(&mut rep, b, a, Slot(3), 4);
  assert_eq!(rep.next_commit_slot(), Slot(0));

  // cfg_for uses retransmit_tick = 2, so stall_ticks = 4.
  // Tick 1 records gap_first_seen = 1 for slots 0..=2; ticks 2..=5 stay within stall_ticks.
  for _ in 0..5 {
    let acts = rep.step_tick(true).unwrap();
    assert_eq!(count_persists(&acts), 0);
    assert!(!rep.is_fenced());
  }

  let mut disk = Vec::new();
  let mut repaired = Vec::new();

  // Tick 6 (6 - 1 > 4): budget = 1 drives only Slot(0).
  let tick6 = rep.step_tick(true).unwrap();
  assert_eq!(count_persists(&tick6), 1);
  assert_eq!(persisted_record_req_slots(&tick6), vec![Slot(0)]);
  assert!(!rep.is_fenced());

  // Tick 7 with exhausted permit (budget = 0) emits zero persists and does not self-fence.
  let tick7 = rep.step_tick(false).unwrap();
  assert_eq!(count_persists(&tick7), 0);
  assert!(!rep.is_fenced());

  // Releasing Slot(0)'s persist allows Slot(1) and Slot(2) to be repaired one permit at a time.
  let _ = ack_all(&mut rep, tick6, &mut disk);
  repaired.push(Slot(0));

  for expected_slot in [Slot(1), Slot(2)] {
    let acts = rep.step_tick(true).unwrap();
    assert_eq!(count_persists(&acts), 1);
    assert_eq!(persisted_record_req_slots(&acts), vec![expected_slot]);
    assert!(!rep.is_fenced());
    let _ = ack_all(&mut rep, acts, &mut disk);
    repaired.push(expected_slot);
  }

  assert_eq!(repaired, vec![Slot(0), Slot(1), Slot(2)]);
  assert!(!rep.is_fenced());
}

#[test]
fn lr2_15_step_persisted_with_fn_mut_covers_every_emitted_persist() {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).unwrap();
  seed_decided(&mut rep, b, a, Slot(2), 2);
  assert!(!rep.add_learner(d).unwrap().is_empty());
  let hb_acts = rep
    .step(Input::Msg(Envelope {
      from: d,
      to: a,
      msg: Msg::Heartbeat {
        sender: d,
        committed_slot: Some(Slot(2)),
      },
    }))
    .unwrap();
  let _ = ack_all(&mut rep, hb_acts, &mut Vec::new());
  let reconf_acts = rep.begin_reconfig(vec![a, b, d]).unwrap();
  let _ = ack_all(&mut rep, reconf_acts, &mut Vec::new());

  let snap = Snapshot::new(Slot(1), b"snap-lr2-15".to_vec());
  let snap_pid = first_pid(&rep.step(Input::InstallSnapshot(snap)).unwrap());

  // Stateful FnMut closure: 1 permit covers check_drain, leaving 0 for check_reconfig.
  let budget = 1_usize;
  let mut seen_emitted = Vec::new();
  let snap_out = rep
    .step_persisted_with(snap_pid, |emitted| {
      seen_emitted.push(emitted);
      emitted < budget
    })
    .unwrap();
  assert_eq!(seen_emitted, vec![1]);
  assert_eq!(count_persists(&snap_out), 1);
  assert!(!persisted_record_req_slots(&snap_out).contains(&Slot(3)));

  // After drain persist completes, 1 permit covers auto-reconfig at Slot(3).
  let drain_pid = first_pid(&snap_out);
  let mut seen_after_drain = Vec::new();
  let commit_out = rep
    .step_persisted_with(drain_pid, |emitted| {
      seen_after_drain.push(emitted);
      emitted < budget
    })
    .unwrap();
  assert_eq!(seen_after_drain, vec![0]);
  assert_eq!(count_persists(&commit_out), 1);
  assert!(persisted_record_req_slots(&commit_out).contains(&Slot(3)));
  assert!(!rep.is_fenced());
}
