#[path = "common/ack.rs"]
mod ack;
#[path = "ar21_regress/ar21_part2.rs"]
mod ar21_part2;
#[path = "common/reconfig_sim.rs"]
mod common;

use std::collections::BTreeSet;

use aok::{OK, Void};
use ar21_part2::has_slot_req;
use common::ReconfigSim;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, ConsensusErr, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg,
  PersistRecord, Proposal, Slot, ValueKey,
};

fn setup_6node_seeded(
  leader: NodeId,
  voters: &[NodeId],
  learner: NodeId,
) -> aok::Result<ReconfigSim> {
  let mut sim = ReconfigSim::new(voters);
  sim.add_candidate(learner);
  for &id in voters {
    let acts = sim.replica_map.get_mut(&id).unwrap().add_learner(learner)?;
    sim.apply_act(id, acts);
  }
  seed_three_slots(&mut sim, leader)?;
  Ok(sim)
}

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

fn seed_three_slots(sim: &mut ReconfigSim, leader: NodeId) -> Void {
  for i in 0..3 {
    let (_, acts) = sim
      .replica_map
      .get_mut(&leader)
      .unwrap()
      .propose(format!("seed-{i}").into_bytes())?;
    sim.apply_act(leader, acts);
    sim.settle(4);
  }
  OK
}

fn drain_holding_decided(
  sim: &mut ReconfigSim,
  hold_from: Slot,
  held_decided: &mut Vec<Envelope>,
  stop_node: NodeId,
  stop_slot: Slot,
) -> Void {
  let mut budget = 2_000_usize;
  while let Some(env) = sim.queue.pop_front() {
    if budget == 0 {
      break;
    }
    budget -= 1;
    if sim.blocked.contains(&(env.from, env.to)) {
      continue;
    }
    if matches!(&env.msg, Msg::Decided { slot, .. } if *slot >= hold_from) {
      held_decided.push(env);
      continue;
    }
    let to = env.to;
    let acts = sim
      .replica_map
      .get_mut(&to)
      .unwrap()
      .step(Input::Msg(env))?;
    sim.apply_act(to, acts);
    if sim.replica_map[&stop_node].committed_slot() >= Some(stop_slot) {
      break;
    }
  }
  OK
}

fn run_ar21_01_counterexample1(probe_higher_step_peer: bool) -> Void {
  let (a, b, c, d, e, f) = (
    NodeId(1),
    NodeId(2),
    NodeId(3),
    NodeId(4),
    NodeId(5),
    NodeId(6),
  );
  let mut sim = setup_6node_seeded(a, &[a, b, c, d, e], f)?;
  assert_eq!(sim.replica_map[&f].committed_slot(), Some(Slot(2)));

  // Partition {A, B, F} from {C, D, E}. C proposes v1 at Slot(3) and decides at step = 6,
  // holding Msg::Decided(3, v1) back from D and E so they retain register[3] = (step=6, prev_agg=v1).
  sim.isolate(&[a, b, f], &[c, d, e]);
  let mut held_decided_s3 = Vec::new();
  let (_, c3) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"v1-slot-3".to_vec())?;
  sim.apply_act(c, c3);
  drain_holding_decided(&mut sim, Slot(3), &mut held_decided_s3, c, Slot(3))?;
  assert_eq!(sim.replica_map[&c].committed_slot(), Some(Slot(3)));
  assert_eq!(sim.replica_map[&d].committed_slot(), Some(Slot(2)));
  assert_eq!(sim.replica_map[&e].committed_slot(), Some(Slot(2)));
  assert!(sim.disk_map[&d].iter().any(|r| matches!(
    r,
    PersistRecord::Register { slot: Slot(3), register, .. }
      if register.step == 6
        && register.prev_agg.as_ref().is_some_and(|p| p.payload == b"v1-slot-3")
  )));

  // C advances Slot(4) with v2 while D and E still lack Decided(3, v1).
  let (c4_key, c4) = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose(b"v2-slot-4".to_vec())?;
  sim.apply_act(c, c4);
  drain_holding_decided(&mut sim, Slot(3), &mut held_decided_s3, c, Slot(4))?;
  // Clear queued Decided(3, v1) before probing Slot(3) with Joint.
  sim
    .queue
    .retain(|env| !matches!(&env.msg, Msg::Decided { slot: Slot(3), .. }));

  // Unaware B proposes Joint at Slot(3).
  let b_joint = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .propose_joint(vec![a, b, c, d, f])?;
  sim.apply_act(b, b_joint);
  assert!(sim.disk_map[&b].iter().any(|r| matches!(
    r,
    PersistRecord::Register { slot: Slot(3), register, .. } if register.contains_config()
  )));

  if probe_higher_step_peer {
    // Variant B: Isolate C so B cannot learn Decided(3, v1) from C; D replies with step=6, prev_agg=v1.
    sim.heal();
    sim.isolate(&[c], &[a, b, d, e, f]);
    let joint_to_d = Envelope {
      from: b,
      to: d,
      msg: Msg::RecordReq {
        slot: Slot(3),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 100,
          key: ValueKey {
            origin: b,
            incarnation: 0,
            seq: 99,
          },
          payload: ConfigCmd::Joint {
            cfg_epoch: 1,
            old_li: vec![a, b, c, d, e],
            new_li: vec![a, b, c, d, f],
          }
          .encode(),
        },
      },
    };
    let d_acts = sim
      .replica_map
      .get_mut(&d)
      .unwrap()
      .step(Input::Msg(joint_to_d))?;
    assert!(d_acts.iter().any(|act| {
      match act {
        Action::Send(env) => {
          env.to == b && matches!(env.msg, Msg::RecordReply { slot: Slot(3), .. })
        }
        Action::Persist { then, .. } => then
          .iter()
          .any(|env| env.to == b && matches!(env.msg, Msg::RecordReply { slot: Slot(3), .. })),
        _ => false,
      }
    }));
    sim.apply_act(d, d_acts);
  } else {
    // Variant A: Deliver Decided(4, v2) to B while delaying Decided(3, v1), then isolate C and heal {A,B,D,E}.
    let dec4_env = Envelope {
      from: c,
      to: b,
      msg: Msg::Decided {
        slot: Slot(4),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: c4_key,
          payload: b"v2-slot-4".to_vec(),
        },
      },
    };
    let b_acts = sim
      .replica_map
      .get_mut(&b)
      .unwrap()
      .step(Input::Msg(dec4_env))?;
    sim.apply_act(b, b_acts);
    sim.heal();
    sim.isolate(&[c], &[a, b, d, e, f]);
  }

  sim.settle(16);
  // Even before C reconnects, {A, B, D, E} must decide Slot(3) = v1 (never NOOP Skip) with 0 fences.
  for id in [a, b, d, e] {
    assert!(!sim.replica_map[&id].is_fenced());
    assert!(
      sim.replica_map[&id].committed_slot().unwrap() >= Slot(4),
      "node {id} stalled at {:?}",
      sim.replica_map[&id].committed_slot()
    );
  }
  sim.heal();
  sim.queue.extend(held_decided_s3);
  sim.settle(8);
  assert_eq!(
    sim.decided_by_slot[&Slot(3)],
    BTreeSet::from([b"v1-slot-3".to_vec()])
  );
  assert_eq!(
    sim.decided_by_slot[&Slot(4)],
    BTreeSet::from([b"v2-slot-4".to_vec()])
  );
  for id in [a, b, c, d, e] {
    assert!(!sim.replica_map[&id].is_fenced());
    assert!(sim.replica_map[&id].committed_slot().unwrap() >= Slot(4));
  }
  OK
}

#[test]
fn ar21_01_counterexample1_decided_higher_slot_and_reject_preserve_v1() -> Void {
  run_ar21_01_counterexample1(false)?;
  run_ar21_01_counterexample1(true)?;
  OK
}

#[test]
fn ar21_01_counterexample2_joint_not_split_brained_under_plan_a() -> Void {
  let (a, b, c, d, e, f) = (
    NodeId(1),
    NodeId(2),
    NodeId(3),
    NodeId(4),
    NodeId(5),
    NodeId(6),
  );
  let mut sim = setup_6node_seeded(a, &[a, b, c, d, e], f)?;
  assert_eq!(sim.replica_map[&f].committed_slot(), Some(Slot(2)));

  // Isolate {B, E} from {A, C, D}. C decides Joint at Slot(3) via {A, C, D},
  // holding Msg::Decided(3, Joint) back from A and D.
  sim.isolate(&[b, e], &[a, c, d, f]);
  let mut held_decided_s3 = Vec::new();
  let c_joint = sim
    .replica_map
    .get_mut(&c)
    .unwrap()
    .propose_joint(vec![a, b, c, d, f])?;
  sim.apply_act(c, c_joint);
  drain_holding_decided(&mut sim, Slot(3), &mut held_decided_s3, c, Slot(3))?;
  assert_eq!(sim.replica_map[&c].committed_slot(), Some(Slot(3)));
  assert_eq!(sim.replica_map[&c].latest_cfg().cfg_epoch, 1);
  assert_eq!(sim.replica_map[&d].committed_slot(), Some(Slot(2)));

  // B holds uncommitted register[4] = v2 while A checks duplicate local Joint initiation.
  let b_s4 = sim
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(Envelope {
      from: e,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(4),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: 88,
          key: ValueKey {
            origin: e,
            incarnation: 0,
            seq: 77,
          },
          payload: b"v2-uncommitted".to_vec(),
        },
      },
    }))?;
  sim.apply_act(b, b_s4);

  // Verify A rejects duplicate local Joint initiation while uncommitted Slot(3) Joint exists.
  let reconfig_err = sim
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose_joint(vec![a, b, c, d, f])
    .unwrap_err();
  assert_eq!(reconfig_err, ConsensusErr::ReconfigInProgress);
  sim.heal();
  sim.isolate(&[c], &[a, b, d, e, f]);

  sim.settle(16);
  sim.heal();
  sim.queue.extend(held_decided_s3);
  sim.settle(10);

  let joint_payload = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c, d, e],
    new_li: vec![a, b, c, d, f],
  }
  .encode();
  assert!(
    !sim.decided_by_slot.contains_key(&Slot(3)),
    "Slot(3) must not emit Skip or app Commit when Joint won"
  );
  for id in [a, b, c, d, e] {
    assert!(!sim.replica_map[&id].is_fenced());
    assert!(sim.replica_map[&id].committed_cfg().cfg_epoch >= 1);
    assert!(sim.disk_map[&id].iter().any(|r| matches!(
      r,
      PersistRecord::Decided { slot: Slot(3), proposal } if proposal.payload == joint_payload
    )));
  }

  // Dedicated scenario where A initiates a local Joint proposer at Slot(3) alongside in-flight Slot(4) on B.
  let mut sim2 = setup_6node_seeded(a, &[a, b, c, d, e], f)?;
  sim2.isolate(&[b, e], &[a, c, d, f]);
  let s4_prop = Proposal {
    priority: 88,
    key: ValueKey {
      origin: e,
      incarnation: 0,
      seq: 77,
    },
    payload: b"v2-uncommitted".to_vec(),
  };
  let b2_s4 = sim2
    .replica_map
    .get_mut(&b)
    .unwrap()
    .step(Input::Msg(Envelope {
      from: e,
      to: b,
      msg: Msg::RecordReq {
        slot: Slot(4),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: s4_prop,
      },
    }))?;
  sim2.apply_act(b, b2_s4);
  let a2_joint = sim2
    .replica_map
    .get_mut(&a)
    .unwrap()
    .propose_joint(vec![a, b, c, d, f])?;
  assert!(has_slot_req(&a2_joint, Slot(3), true));
  sim2.apply_act(a, a2_joint);
  sim2.heal();
  sim2.settle(16);
  for id in [a, b, c, d, e, f] {
    assert!(!sim2.replica_map[&id].is_fenced());
    assert!(sim2.replica_map[&id].committed_cfg().cfg_epoch >= 1);
    assert!(sim2.disk_map[&id].iter().any(|r| matches!(
      r,
      PersistRecord::Decided { slot, proposal } if *slot >= Slot(3) && proposal.payload == joint_payload
    )));
  }
  OK
}
