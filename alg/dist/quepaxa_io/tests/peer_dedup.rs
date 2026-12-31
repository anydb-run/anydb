#[path = "common/cfg.rs"]
mod cfg;

use aok::{OK, Void};
use cfg::cfg_for;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, ConsensusErr, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, Proposal,
  Replica, Slot, Summary, ValueKey,
};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn peer_cfg(id: NodeId, member_li: Vec<NodeId>) -> ConsensusCfg {
  ConsensusCfg {
    retransmit_tick: 10,
    heartbeat_tick: 1,
    ..cfg_for(id, &member_li)
  }
}

fn assert_strictly_sorted_unique(actual: &[NodeId], expected: &[NodeId], label: &str) {
  for pair in actual.windows(2) {
    assert!(
      pair[0] < pair[1],
      "{label}: expected strictly increasing unique peers, got {actual:?}"
    );
  }
  assert_eq!(actual, expected, "{label}: unexpected peer set");
}

fn decided_recipients_for_local_proposal(
  rep: &mut Replica,
  reply_from: &[NodeId],
  payload: &[u8],
) -> Vec<NodeId> {
  let (key, prop_acts) = rep.propose(payload.to_vec()).unwrap();
  for act in prop_acts {
    if let Action::Persist { id, .. } = act {
      let _ = rep.step(Input::Persisted(id)).unwrap();
    }
  }
  let prop = Proposal {
    priority: LEADER_PRIORITY,
    key,
    payload: payload.to_vec(),
  };
  let slot = Slot(rep.next_commit_slot().0);
  let mut recipients = Vec::new();
  for &from in reply_from {
    let reply_env = Envelope {
      from,
      to: rep.self_id(),
      msg: Msg::RecordReply {
        slot,
        req_step: FIRST_STEP,
        cfg_epoch: rep.committed_cfg().cfg_epoch,
        req_incarnation: rep.incarnation(),
        summary: Summary {
          step: FIRST_STEP,
          first: Some(prop.clone()),
          prev_agg: Some(prop.clone()),
        },
      },
    };
    let dec_acts = rep.step(Input::Msg(reply_env)).unwrap();
    for act in dec_acts {
      match act {
        Action::Persist { then, .. } => {
          for env in then {
            if matches!(env.msg, Msg::Decided { .. }) {
              recipients.push(env.to);
            }
          }
        }
        Action::Send(env) => {
          if matches!(env.msg, Msg::Decided { .. }) {
            recipients.push(env.to);
          }
        }
        _ => {}
      }
    }
  }
  recipients
}

fn heartbeat_recipients(rep: &mut Replica) -> Vec<NodeId> {
  let acts = rep.step(Input::Tick).unwrap();
  let mut recipients = Vec::new();
  for act in acts {
    if let Action::Send(Envelope {
      to,
      msg: Msg::Heartbeat { .. },
      ..
    }) = act
    {
      recipients.push(to);
    }
  }
  recipients
}

#[test]
fn rv31_01_comm_and_broadcast_peers_sorted_unique_across_orders() -> Void {
  // Cover [1, 2, 3] -> target [1, 4, 10] with learner_set containing {4, 10}
  // in both insertion orders before begin_reconfig.
  for learner_order in [[NodeId(4), NodeId(10)], [NodeId(10), NodeId(4)]] {
    let mut rep = Replica::new(peer_cfg(NodeId(1), vec![NodeId(1), NodeId(2), NodeId(3)]))?;
    for learner in learner_order {
      let _ = rep.add_learner(learner)?;
    }
    let _ = rep.begin_reconfig(vec![NodeId(1), NodeId(4), NodeId(10)])?;

    let expected = [NodeId(2), NodeId(3), NodeId(4), NodeId(10)];
    assert_strictly_sorted_unique(
      &rep.comm_peer_li(),
      &expected,
      &format!("comm_peer_li order={learner_order:?}"),
    );
    assert_strictly_sorted_unique(
      &heartbeat_recipients(&mut rep),
      &expected,
      &format!("heartbeat order={learner_order:?}"),
    );
    assert_strictly_sorted_unique(
      &decided_recipients_for_local_proposal(&mut rep, &[NodeId(2)], b"rv31-base"),
      &expected,
      &format!("broadcast_peer_li order={learner_order:?}"),
    );
  }

  // Cover existing voter set containing an ID larger than a newly added target ID:
  // [1, 2, 3, 5] -> target [1, 4, 10] with learners {4, 10} (triggers unsorted push before binary_search).
  for learner_order in [[NodeId(4), NodeId(10)], [NodeId(10), NodeId(4)]] {
    let mut rep = Replica::new(peer_cfg(
      NodeId(1),
      vec![NodeId(1), NodeId(2), NodeId(3), NodeId(5)],
    ))?;
    for learner in learner_order {
      let _ = rep.add_learner(learner)?;
    }
    let _ = rep.begin_reconfig(vec![NodeId(1), NodeId(4), NodeId(10)])?;

    let expected = [NodeId(2), NodeId(3), NodeId(4), NodeId(5), NodeId(10)];
    assert_strictly_sorted_unique(
      &rep.comm_peer_li(),
      &expected,
      &format!("comm_peer_li with NodeId(5) order={learner_order:?}"),
    );
    assert_strictly_sorted_unique(
      &heartbeat_recipients(&mut rep),
      &expected,
      &format!("heartbeat with NodeId(5) order={learner_order:?}"),
    );
    assert_strictly_sorted_unique(
      &decided_recipients_for_local_proposal(
        &mut rep,
        &[NodeId(2), NodeId(3)],
        b"rv31-out-of-order",
      ),
      &expected,
      &format!("broadcast_peer_li with NodeId(5) order={learner_order:?}"),
    );
  }

  OK
}

#[test]
fn rv31_01_joint_config_and_normalize_voter_li_invariants() -> Void {
  // Unsorted initial member_li normalizes cleanly; duplicates still fail.
  let rep = Replica::new(peer_cfg(
    NodeId(3),
    vec![NodeId(10), NodeId(3), NodeId(1), NodeId(4)],
  ))?;
  assert_eq!(
    rep.member_li(),
    &[NodeId(1), NodeId(3), NodeId(4), NodeId(10)]
  );

  let dup_err = Replica::new(peer_cfg(
    NodeId(1),
    vec![NodeId(10), NodeId(1), NodeId(4), NodeId(10)],
  ))
  .unwrap_err();
  assert_eq!(dup_err, ConsensusErr::InvalidMemberSet);

  // Verify Joint phase + out-of-order learners never emit duplicate peers.
  let mut rep_joint = Replica::new(peer_cfg(NodeId(1), vec![NodeId(1), NodeId(2), NodeId(3)]))?;
  for learner in [NodeId(10), NodeId(4), NodeId(7)] {
    let _ = rep_joint.add_learner(learner)?;
    let _ = rep_joint.step(Input::Msg(Envelope {
      from: learner,
      to: NodeId(1),
      msg: Msg::Heartbeat {
        sender: learner,
        committed_slot: None,
      },
    }))?;
  }
  let joint_acts = rep_joint.propose_joint(vec![NodeId(1), NodeId(4), NodeId(10)])?;
  let mut pids = Vec::new();
  for act in joint_acts {
    if let Action::Persist { id, .. } = act {
      pids.push(id);
    }
  }
  for pid in pids {
    let _ = rep_joint.step(Input::Persisted(pid))?;
  }

  let cmd_prop = Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin: NodeId(1),
      incarnation: 1,
      seq: 1,
    },
    payload: quepaxa_io::ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![NodeId(1), NodeId(2), NodeId(3)],
      new_li: vec![NodeId(1), NodeId(4), NodeId(10)],
    }
    .encode(),
  };
  let reply_acts = rep_joint.step(Input::Msg(Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::RecordReply {
      slot: Slot(0),
      req_step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      summary: Summary {
        step: FIRST_STEP,
        first: Some(cmd_prop.clone()),
        prev_agg: Some(cmd_prop),
      },
    },
  }))?;
  for act in reply_acts {
    if let Action::Persist { id, .. } = act {
      let _ = rep_joint.step(Input::Persisted(id))?;
    }
  }
  assert!(rep_joint.latest_cfg().is_joint());
  assert_eq!(
    rep_joint.latest_cfg().effective_slot,
    Slot(quepaxa_io::CFG_LAG)
  );
  for s in 1..quepaxa_io::CFG_LAG {
    let pad = rep_joint.step(Input::Msg(Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(s),
        proposal: Proposal {
          priority: 0,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 0,
            seq: s + 10,
          },
          payload: quepaxa_io::ConfigCmd::encode_noop(),
        },
      },
    }))?;
    for act in pad {
      if let Action::Persist { id, .. } = act {
        let _ = rep_joint.step(Input::Persisted(id))?;
      }
    }
  }
  assert!(rep_joint.committed_cfg().is_joint());

  let expected_joint = [NodeId(2), NodeId(3), NodeId(4), NodeId(7), NodeId(10)];
  assert_strictly_sorted_unique(
    &rep_joint.comm_peer_li(),
    &expected_joint,
    "joint comm_peer_li",
  );
  assert_strictly_sorted_unique(
    &heartbeat_recipients(&mut rep_joint),
    &expected_joint,
    "joint heartbeat",
  );
  assert_strictly_sorted_unique(
    &decided_recipients_for_local_proposal(&mut rep_joint, &[NodeId(2), NodeId(4)], b"rv31-joint"),
    &expected_joint,
    "joint broadcast_peer_li",
  );
  OK
}
