//! Regression tests for read-barrier catch-up recovery after peer heartbeat quiescence.

#[path = "common/cfg.rs"]
mod cfg;

use std::collections::VecDeque;

use aok::{OK, Void};
use cfg::cfg_for;
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, Envelope, Input, LEADER_PRIORITY, Msg, PersistId, Proposal, ReadAction, Replica, Slot,
  ValueKey,
};

fn ack_persists(
  rep: &mut Replica,
  acts: Vec<Action>,
  outbox: &mut VecDeque<Envelope>,
) -> Vec<Action> {
  let mut emitted = Vec::new();
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist { id, then, .. } => {
        for env in then {
          outbox.push_back(env);
        }
        pids.push(id);
      }
      Action::Send(env) => outbox.push_back(env),
      other => emitted.push(other),
    }
  }
  for pid in pids {
    let more = rep.step(Input::Persisted(pid)).unwrap();
    for act in more {
      match act {
        Action::Send(env) => outbox.push_back(env),
        other => emitted.push(other),
      }
    }
  }
  emitted
}

fn collect_sends(acts: Vec<Action>, outbox: &mut VecDeque<Envelope>) -> Vec<PersistId> {
  let mut pids = Vec::new();
  for act in acts {
    match act {
      Action::Persist { id, .. } => pids.push(id),
      Action::Send(env) => outbox.push_back(env),
      _ => {}
    }
  }
  pids
}

fn commit_slot_on_first_two(
  n1: &mut Replica,
  n2: &mut Replica,
  payload: Vec<u8>,
  slot: Slot,
) -> (ValueKey, Proposal) {
  let (key, init_acts) = n1.propose(payload.clone()).unwrap();
  let mut q = VecDeque::new();
  let _ = ack_persists(n1, init_acts, &mut q);

  let mut n2_replies = VecDeque::new();
  while let Some(env) = q.pop_front() {
    if env.to == NodeId(2) {
      let acts = n2.step(Input::Msg(env)).unwrap();
      let _ = ack_persists(n2, acts, &mut n2_replies);
    }
  }
  assert!(!n2_replies.is_empty());

  let mut dec_q = VecDeque::new();
  for reply in n2_replies {
    let acts = n1.step(Input::Msg(reply)).unwrap();
    let _ = ack_persists(n1, acts, &mut dec_q);
  }
  while let Some(env) = dec_q.pop_front() {
    if env.to == NodeId(2) {
      let mut sub = VecDeque::new();
      let acts = n2.step(Input::Msg(env)).unwrap();
      let _ = ack_persists(n2, acts, &mut sub);
    }
  }
  assert_eq!(n1.committed_slot(), Some(slot));
  assert_eq!(n2.committed_slot(), Some(slot));

  let prop = Proposal {
    priority: LEADER_PRIORITY,
    key,
    payload,
  };
  (key, prop)
}

#[test]
fn sf19_read_barrier_recovers_after_quiesce_without_heartbeats() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut reps = HashMap::with_capacity(3);
  for &id in &members {
    reps.insert(id, Replica::new(cfg_for(id, &members))?);
  }

  let (mut n1, mut n2, mut n3) = (
    reps.remove(&NodeId(1)).unwrap(),
    reps.remove(&NodeId(2)).unwrap(),
    reps.remove(&NodeId(3)).unwrap(),
  );
  // 2/3 quorum commits Slot(0); NodeId(3) missed RecordReq and Decided, and no Heartbeat arrives.
  commit_slot_on_first_two(&mut n1, &mut n2, b"sf19-quorum-slot-0".to_vec(), Slot(0));
  assert_eq!(n3.committed_slot(), None);

  let (read_id, req_acts) = n3.begin_read_barrier()?;
  let mut reqs = VecDeque::new();
  for act in req_acts {
    if let Some(env) = n3.read_action_envelope(act) {
      reqs.push_back(env);
    }
  }
  assert_eq!(reqs.len(), 2);

  let mut replies = Vec::new();
  while let Some(env) = reqs.pop_front() {
    let acts = match env.to {
      NodeId(1) => n1.step(Input::Msg(env))?,
      NodeId(2) => n2.step(Input::Msg(env))?,
      other => panic!("unexpected probe target {other:?}"),
    };
    let mut sub = VecDeque::new();
    let _ = ack_persists(
      if acts
        .iter()
        .any(|a| matches!(a, Action::Send(e) if e.from == NodeId(1)))
      {
        &mut n1
      } else {
        &mut n2
      },
      acts,
      &mut sub,
    );
    replies.extend(sub);
  }
  assert_eq!(replies.len(), 2);

  // First ReadReply raises round.k to Slot(1) > next_commit_slot(0) and triggers 1 CatchUpReq.
  let mut n3_out = VecDeque::new();
  let r1_acts = n3.step(Input::Msg(replies[0].clone()))?;
  let _ = ack_persists(&mut n3, r1_acts, &mut n3_out);
  let catchups_first: Vec<Envelope> = n3_out
    .drain(..)
    .filter(|e| matches!(e.msg, Msg::CatchUpReq { from_slot: Slot(0) }))
    .collect();
  assert_eq!(catchups_first.len(), 1);

  // Second ReadReply with the same high_water does not amplify CatchUpReq.
  let r2_acts = n3.step(Input::Msg(replies[1].clone()))?;
  let _ = ack_persists(&mut n3, r2_acts, &mut n3_out);
  assert!(
    !n3_out
      .iter()
      .any(|e| matches!(e.msg, Msg::CatchUpReq { .. })),
    "second reply at same high_water must not duplicate CatchUpReq"
  );
  assert_eq!(n3.pending_read_barrier_count(), 1);

  // Deliver CatchUpReq -> CatchUpReply -> Persist -> ReadAction::Ready.
  let cu_req = catchups_first[0].clone();
  let mut cu_replies = VecDeque::new();
  let peer_acts = match cu_req.to {
    NodeId(1) => {
      let a = n1.step(Input::Msg(cu_req))?;
      ack_persists(&mut n1, a, &mut cu_replies)
    }
    NodeId(2) => {
      let a = n2.step(Input::Msg(cu_req))?;
      ack_persists(&mut n2, a, &mut cu_replies)
    }
    other => panic!("unexpected catchup peer {other:?}"),
  };
  assert!(peer_acts.is_empty());
  assert_eq!(cu_replies.len(), 1);

  let apply_acts = n3.step(Input::Msg(cu_replies.pop_front().unwrap()))?;
  let mut n3_post = VecDeque::new();
  let committed = ack_persists(&mut n3, apply_acts, &mut n3_post);
  assert!(
    committed
      .iter()
      .any(|a| matches!(a, Action::Commit { slot: Slot(0), .. }))
  );
  assert_eq!(n3.committed_slot(), Some(Slot(0)));
  assert_eq!(
    n3.poll_read_barriers(),
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(1),
    }]
  );
  assert_eq!(n3.pending_read_barrier_count(), 0);
  OK
}

#[test]
fn sf19_read_barrier_retransmit_recovers_after_unpersisted_peer_and_drop() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut n1 = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut n2 = Replica::new(cfg_for(NodeId(2), &members))?;
  let mut n3 = Replica::new(cfg_for(NodeId(3), &members))?;

  // NodeId(2) commits and persists Slot(0) with NodeId(1) as voter; NodeId(1) holds Decided unpersisted.
  let (_, init_acts) = n2.propose(b"sf19-unpersisted-peer".to_vec())?;
  let mut q = VecDeque::new();
  let _ = ack_persists(&mut n2, init_acts, &mut q);
  let mut n1_dec_env = None;
  while let Some(env) = q.pop_front() {
    match env.to {
      NodeId(1) => {
        if matches!(env.msg, Msg::Decided { .. }) {
          n1_dec_env = Some(env);
          continue;
        }
        let acts = n1.step(Input::Msg(env))?;
        let _ = ack_persists(&mut n1, acts, &mut q);
      }
      NodeId(2) => {
        let acts = n2.step(Input::Msg(env))?;
        let _ = ack_persists(&mut n2, acts, &mut q);
      }
      _ => {}
    }
  }
  let n1_dec_env = n1_dec_env.expect("NodeId(2) must broadcast Decided to NodeId(1)");
  let n1_dec_acts = n1.step(Input::Msg(n1_dec_env))?;
  let mut n1_pending_q = VecDeque::new();
  let n1_pending_pids = collect_sends(n1_dec_acts, &mut n1_pending_q);
  assert!(!n1_pending_pids.is_empty());
  assert_eq!(n2.committed_slot(), Some(Slot(0)));
  assert_eq!(n1.committed_slot(), None);

  // NodeId(3) starts a read barrier and receives ReadReply from NodeId(1) first, then NodeId(2).
  let (read_id, req_acts) = n3.begin_read_barrier()?;
  let reqs: Vec<Envelope> = req_acts
    .into_iter()
    .filter_map(|a| n3.read_action_envelope(a))
    .collect();
  let mut reply_n1 = None;
  let mut reply_n2 = None;
  for req in reqs {
    match req.to {
      NodeId(1) => {
        let mut sub = VecDeque::new();
        let _ = collect_sends(n1.step(Input::Msg(req))?, &mut sub);
        reply_n1 = sub.pop_front();
      }
      NodeId(2) => {
        let mut sub = VecDeque::new();
        let acts = n2.step(Input::Msg(req))?;
        let _ = ack_persists(&mut n2, acts, &mut sub);
        reply_n2 = sub.pop_front();
      }
      other => panic!("unexpected peer {other:?}"),
    }
  }

  let mut n3_out = VecDeque::new();
  let r1_acts = n3.step(Input::Msg(reply_n1.unwrap()))?;
  let _ = ack_persists(&mut n3, r1_acts, &mut n3_out);
  let r2_acts = n3.step(Input::Msg(reply_n2.unwrap()))?;
  let _ = ack_persists(&mut n3, r2_acts, &mut n3_out);

  // Initial CatchUpReq hits NodeId(1) while Slot(0) is still unpersisted -> empty response.
  let first_cu = n3_out
    .drain(..)
    .find(|e| matches!(e.msg, Msg::CatchUpReq { from_slot: Slot(0) }))
    .expect("first ReadReply must emit CatchUpReq");
  assert_eq!(first_cu.to, NodeId(1));
  let mut n1_cu_out = VecDeque::new();
  let _ = collect_sends(n1.step(Input::Msg(first_cu))?, &mut n1_cu_out);
  assert!(
    n1_cu_out.is_empty(),
    "unpersisted peer must not answer CatchUpReq before WAL flush"
  );

  // Now NodeId(1) persists Slot(0), but no heartbeats are sent. NodeId(3) ticks to retransmit_tick (2).
  for pid in n1_pending_pids {
    let _ = n1.step(Input::Persisted(pid))?;
  }
  assert_eq!(n1.committed_slot(), Some(Slot(0)));

  let t1 = n3.step(Input::Tick)?;
  assert!(
    !t1.iter().any(|a| matches!(a, Action::Send(_))),
    "tick 1 before retransmit_tick=2 must stay quiet"
  );
  let t2 = n3.step(Input::Tick)?;
  let retry_cu: Vec<Envelope> = t2
    .into_iter()
    .filter_map(|a| match a {
      Action::Send(e) if matches!(e.msg, Msg::CatchUpReq { from_slot: Slot(0) }) => Some(e),
      _ => None,
    })
    .collect();
  assert_eq!(
    retry_cu.len(),
    1,
    "retransmit tick must emit bounded single CatchUpReq"
  );
  assert_eq!(
    retry_cu[0].to,
    NodeId(2),
    "round-robin cursor should rotate to the other eligible responder"
  );

  let mut cu_replies = VecDeque::new();
  let cu_acts = n2.step(Input::Msg(retry_cu[0].clone()))?;
  let _ = ack_persists(&mut n2, cu_acts, &mut cu_replies);
  assert_eq!(cu_replies.len(), 1);

  let apply_acts = n3.step(Input::Msg(cu_replies.pop_front().unwrap()))?;
  let mut n3_post = VecDeque::new();
  let _ = ack_persists(&mut n3, apply_acts, &mut n3_post);
  assert_eq!(
    n3.poll_read_barriers(),
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(1),
    }]
  );
  OK
}

#[test]
fn sf19_read_barrier_skips_catchup_when_only_waiting_on_local_persist() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut n1 = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut n2 = Replica::new(cfg_for(NodeId(2), &members))?;
  let mut n3 = Replica::new(cfg_for(NodeId(3), &members))?;

  let (_, prop0) =
    commit_slot_on_first_two(&mut n1, &mut n2, b"sf19-local-persist".to_vec(), Slot(0));

  // Deliver Decided(Slot(0)) to NodeId(3) and hold its WAL persist in flight.
  let dec_acts = n3.step(Input::Msg(Envelope {
    from: NodeId(1),
    to: NodeId(3),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: prop0,
    },
  }))?;
  let mut n3_q = VecDeque::new();
  let n3_pids = collect_sends(dec_acts, &mut n3_q);
  assert_eq!(n3_pids.len(), 1);
  assert_eq!(n3.next_commit_slot(), Slot(0));
  assert_eq!(n3.high_water(), Slot(1));

  // Start read barrier and receive ReadReply { high_water: Slot(1) } from both peers.
  let (read_id, req_acts) = n3.begin_read_barrier()?;
  let mut replies = Vec::new();
  for act in req_acts {
    if let Some(env) = n3.read_action_envelope(act) {
      let mut sub = VecDeque::new();
      match env.to {
        NodeId(1) => {
          let acts = n1.step(Input::Msg(env))?;
          let _ = ack_persists(&mut n1, acts, &mut sub);
        }
        NodeId(2) => {
          let acts = n2.step(Input::Msg(env))?;
          let _ = ack_persists(&mut n2, acts, &mut sub);
        }
        other => panic!("unexpected peer {other:?}"),
      }
      replies.extend(sub);
    }
  }
  for reply in replies {
    let acts = n3.step(Input::Msg(reply))?;
    assert!(
      !acts.iter().any(|a| matches!(
        a,
        Action::Send(Envelope {
          msg: Msg::CatchUpReq { .. },
          ..
        })
      )),
      "replica already caught up in memory must not emit CatchUpReq on ReadReply"
    );
  }
  for _ in 0..6 {
    let tick_acts = n3.step(Input::Tick)?;
    assert!(
      !tick_acts.iter().any(|a| matches!(
        a,
        Action::Send(Envelope {
          msg: Msg::CatchUpReq { .. },
          ..
        })
      )),
      "replica already caught up in memory must not emit CatchUpReq on Tick"
    );
  }
  assert_eq!(n3.pending_read_barrier_count(), 1);

  // Local WAL persist completes -> ReadAction::Ready resolves immediately.
  let _ = n3.step(Input::Persisted(n3_pids[0]))?;
  assert_eq!(
    n3.poll_read_barriers(),
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(1),
    }]
  );
  OK
}

#[test]
fn sf19_read_barrier_catches_up_only_missing_tail_past_unpersisted_local_slot() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut n1 = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut n2 = Replica::new(cfg_for(NodeId(2), &members))?;
  let mut n3 = Replica::new(cfg_for(NodeId(3), &members))?;

  let (_, prop0) = commit_slot_on_first_two(&mut n1, &mut n2, b"sf19-slot-0".to_vec(), Slot(0));
  let _ = commit_slot_on_first_two(&mut n1, &mut n2, b"sf19-slot-1".to_vec(), Slot(1));

  // NodeId(3) has Slot(0) in memory (WAL persist pending) and is missing Slot(1).
  let dec0_acts = n3.step(Input::Msg(Envelope {
    from: NodeId(1),
    to: NodeId(3),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: prop0,
    },
  }))?;
  let mut n3_q = VecDeque::new();
  let n3_slot0_pids = collect_sends(dec0_acts, &mut n3_q);
  assert_eq!(n3_slot0_pids.len(), 1);

  let (read_id, req_acts) = n3.begin_read_barrier()?;
  let req = req_acts
    .into_iter()
    .filter_map(|a| n3.read_action_envelope(a))
    .find(|e| e.to == NodeId(1))
    .unwrap();
  let mut sub = VecDeque::new();
  let req_step_acts = n1.step(Input::Msg(req))?;
  let _ = ack_persists(&mut n1, req_step_acts, &mut sub);
  let reply = sub.pop_front().unwrap();

  let r_acts = n3.step(Input::Msg(reply))?;
  let cu_req = r_acts
    .into_iter()
    .find_map(|a| match a {
      Action::Send(e) if matches!(e.msg, Msg::CatchUpReq { .. }) => Some(e),
      _ => None,
    })
    .expect("must request catch-up for missing Slot(1)");
  assert_eq!(
    cu_req.msg,
    Msg::CatchUpReq { from_slot: Slot(1) },
    "catch-up must start at in-memory next_commit_slot=1, not re-fetch Slot(0)"
  );

  let mut cu_replies = VecDeque::new();
  let cu_acts = n1.step(Input::Msg(cu_req))?;
  let _ = ack_persists(&mut n1, cu_acts, &mut cu_replies);
  let dec1_acts = n3.step(Input::Msg(cu_replies.pop_front().unwrap()))?;
  let n3_slot1_pids = collect_sends(dec1_acts, &mut n3_q);
  assert_eq!(n3_slot1_pids.len(), 1);

  // Now both Slot(0) and Slot(1) are in memory -> ticks emit zero CatchUpReq while waiting for disk.
  for _ in 0..4 {
    let tick_acts = n3.step(Input::Tick)?;
    assert!(!tick_acts.iter().any(|a| matches!(
      a,
      Action::Send(Envelope {
        msg: Msg::CatchUpReq { .. },
        ..
      })
    )));
  }

  for pid in n3_slot0_pids.into_iter().chain(n3_slot1_pids) {
    let _ = n3.step(Input::Persisted(pid))?;
  }
  assert_eq!(n3.committed_slot(), Some(Slot(1)));
  assert_eq!(
    n3.poll_read_barriers(),
    vec![ReadAction::Ready {
      read_id,
      high_water: Slot(2),
    }]
  );
  OK
}
