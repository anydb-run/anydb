//! Regression tests for `LA5_25` batched slotless read-barrier rounds.

use aok::{OK, Void};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, ReadAction, ReadReply, Replica};

fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 4,
    max_payload_byte: 8192,
  }
}

fn measure_before_first_reply(read_cnt: usize) -> (usize, usize) {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members)).expect("replica must build");
  let mut probe_cnt = 0_usize;
  let mut ids = Vec::with_capacity(read_cnt);
  for _ in 0..read_cnt {
    let (read_id, acts) = rep.begin_read_barrier().expect("read barrier must start");
    ids.push(read_id);
    probe_cnt += acts
      .iter()
      .filter(|act| matches!(act, ReadAction::SendReq { .. }))
      .count();
  }
  assert_eq!(rep.pending_read_barrier_count(), read_cnt);
  for &read_id in ids.iter().skip(1) {
    assert!(
      rep.take_read_barrier_result(read_id).is_none(),
      "delayed replies must keep queued reads pending"
    );
  }
  // Confirm queued reads were NOT probed individually and a single reply resolves only the active round.
  let reply_acts = rep.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: ids[0],
      reader_incarnation: rep.incarnation(),
      high_water: rep.high_water(),
    },
  );
  let ready_cnt = reply_acts
    .iter()
    .filter(|act| matches!(act, ReadAction::Ready { .. }))
    .count();
  (probe_cnt, ready_cnt)
}

#[test]
fn la5_25_read_barrier_batches_requests_into_one_round() -> Void {
  let (probes256, ready256) = measure_before_first_reply(256);
  let (probes512, ready512) = measure_before_first_reply(512);
  let (probes1024, ready1024) = measure_before_first_reply(1024);

  for (count, probes, ready) in [
    (256, probes256, ready256),
    (512, probes512, ready512),
    (1024, probes1024, ready1024),
  ] {
    assert_eq!(
      probes, 2,
      "{count} queued reads must share one probe round before the first reply"
    );
    assert_eq!(
      ready, 1,
      "only the active round read must resolve on first reply while {count} - 1 stay queued"
    );
  }
  OK
}

#[test]
fn la5_25_read_barrier_next_round_waits_for_own_replies() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members))?;
  let (first, first_acts) = rep.begin_read_barrier()?;
  let first_req = first_acts
    .iter()
    .find_map(|act| match act {
      ReadAction::SendReq { to, req } if *to == NodeId(2) => Some(*req),
      _ => None,
    })
    .expect("first round must probe peers");

  let (second, second_acts) = rep.begin_read_barrier()?;
  assert!(
    second_acts.is_empty(),
    "a request arriving after the first probe must queue for the next round"
  );
  assert_eq!(rep.pending_read_barrier_count(), 2);

  let incarnation = rep.incarnation();
  let high_water = rep.high_water();
  let first_reply_acts = rep.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: first_req.read_id,
      reader_incarnation: incarnation,
      high_water,
    },
  );
  assert!(first_reply_acts.contains(&ReadAction::Ready {
    read_id: first,
    high_water,
  }));
  assert!(
    !first_reply_acts.iter().any(|act| matches!(
      act,
      ReadAction::Ready { read_id, .. } if *read_id == second
    )),
    "first round replies must not release requests queued for the next round"
  );
  let next_req = first_reply_acts
    .iter()
    .find_map(|act| match act {
      ReadAction::SendReq { req, .. } => Some(*req),
      _ => None,
    })
    .expect("completing the first round must launch probes for the next round");
  assert_eq!(next_req.read_id, second);

  assert_eq!(rep.take_read_barrier_result(first), Some(Ok(high_water)));
  assert!(rep.take_read_barrier_result(second).is_none());
  assert_eq!(rep.pending_read_barrier_count(), 1);

  let next_acts = rep.on_read_reply(
    NodeId(2),
    ReadReply {
      read_id: next_req.read_id,
      reader_incarnation: incarnation,
      high_water,
    },
  );
  assert!(next_acts.contains(&ReadAction::Ready {
    read_id: second,
    high_water,
  }));
  assert_eq!(rep.pending_read_barrier_count(), 0);
  OK
}

#[test]
fn la5_25_read_barrier_cancel_clears_all_rounds() -> Void {
  let members = vec![NodeId(1), NodeId(2), NodeId(3)];
  let mut rep = Replica::new(cfg_for(NodeId(1), &members))?;
  let mut ids = Vec::new();
  for _ in 0..8_u64 {
    let (read_id, _) = rep.begin_read_barrier()?;
    ids.push(read_id);
  }
  assert_eq!(rep.pending_read_barrier_count(), ids.len());
  for (idx, &read_id) in ids.iter().enumerate() {
    let (removed, _) = rep.cancel_read_barrier_with_actions(read_id);
    assert!(removed);
    assert_eq!(
      rep.cancel_read_barrier_with_actions(read_id),
      (false, vec![])
    );
    assert_eq!(rep.pending_read_barrier_count(), ids.len() - idx - 1);
  }
  assert_eq!(rep.pending_read_barrier_count(), 0);
  assert!(rep.take_read_barrier_result(ids[0]).is_none());

  // Canceling the active round promotes queued reads and emits fresh probes.
  let (active, _) = rep.begin_read_barrier()?;
  let (queued, _) = rep.begin_read_barrier()?;
  let (removed, acts) = rep.cancel_read_barrier_with_actions(active);
  assert!(removed);
  assert!(acts.iter().any(|act| matches!(
    act,
    ReadAction::SendReq { req, .. } if req.read_id == queued
  )));
  assert_eq!(rep.pending_read_barrier_count(), 1);
  assert_eq!(rep.cancel_read_barrier_with_actions(queued), (true, vec![]));
  assert_eq!(rep.pending_read_barrier_count(), 0);
  OK
}
