//! Regression tests for UR2_01: InstallSnapshot window guards, stale proposer pruning, and ConfigChanged idempotency.

#[path = "common/ack.rs"]
mod ack;
#[path = "common/reconfig_sim.rs"]
mod reconfig_sim;

use ack::{ack_all, all_envelopes};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusErr, DropReason, Envelope, FIRST_STEP, Input,
  LEADER_PRIORITY, Msg, PersistMode, PersistRecord, Proposal, Replica, Slot, Snapshot, ValueKey,
  VoterConfig, VoterPhase,
};
use reconfig_sim::{ReconfigSim, cfg_for};

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

type TestRes = Result<(), String>;

fn deliver_decided(
  rep: &mut Replica,
  from: NodeId,
  slot: u64,
  key: ValueKey,
  payload: Vec<u8>,
  disk: &mut Vec<PersistRecord>,
) -> Result<Vec<Action>, String> {
  let env = Envelope {
    from,
    to: rep.self_id(),
    msg: Msg::Decided {
      slot: Slot(slot),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key,
        payload,
      },
    },
  };
  let acts = rep.step(Input::Msg(env)).map_err(|e| e.to_string())?;
  Ok(ack_all(rep, acts, disk))
}

#[test]
fn ur2_01_install_snapshot_window_blocks_all_bypass_proposals_and_allows_compact_propose() -> TestRes
{
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();

  // Commit Slot(0), then verify local `compact_through` in-flight does NOT block `propose()`.
  let (k0, p0) = rep.propose(b"slot-0".to_vec()).map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, p0, &mut disk);
  let _ = deliver_decided(&mut rep, b, 0, k0, b"slot-0".to_vec(), &mut disk)?;
  assert_eq!(rep.committed_slot(), Some(Slot(0)));

  let (_comp_snap, comp_act) = rep
    .compact_through(Slot(0), b"ckpt-0".to_vec())
    .map_err(|e| e.to_string())?;
  let comp_pid = match comp_act {
    Action::Persist {
      id,
      mode: PersistMode::Replace,
      records,
      ..
    } => {
      disk = records;
      id
    }
    other => return Err(format!("expected Replace persist, got {other:?}")),
  };
  let (k1, p1) = rep
    .propose(b"during-compact".to_vec())
    .map_err(|e| e.to_string())?;
  assert_eq!(k1.seq, 2);
  let comp_follow = rep
    .step(Input::Persisted(comp_pid))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, comp_follow, &mut disk);
  let _ = ack_all(&mut rep, p1, &mut disk);
  let _ = deliver_decided(&mut rep, b, 1, k1, b"during-compact".to_vec(), &mut disk)?;
  assert_eq!(rep.committed_slot(), Some(Slot(1)));

  // Start `InstallSnapshot(through=50)` without acking `Persisted` yet.
  let genesis_cfg = VoterConfig::genesis(vec![a, b, c]).map_err(|e| e.to_string())?;
  let snap50 = Snapshot::new_with_cfg(Slot(50), b"snap-50".to_vec(), genesis_cfg.clone())
    .with_origin_watermarks(vec![(a, 1, 10)]);
  let inst_acts = rep
    .step(Input::InstallSnapshot(snap50))
    .map_err(|e| e.to_string())?;
  let inst_pid = match inst_acts.as_slice() {
    [
      Action::Persist {
        id,
        mode: PersistMode::Replace,
        records,
        ..
      },
    ] => {
      disk = records.clone();
      *id
    }
    other => return Err(format!("expected single Replace action, got {other:?}")),
  };

  assert_eq!(
    rep.propose(b"blocked".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );
  assert_eq!(
    rep.begin_reconfig(vec![a, b, d]),
    Err(ConsensusErr::ReconfigInProgress)
  );
  assert_eq!(
    rep.propose_joint(vec![a, b, d]),
    Err(ConsensusErr::ReconfigInProgress)
  );
  assert_eq!(
    rep.compact_through(Slot(1), b"concurrent-compact".to_vec()),
    Err(ConsensusErr::ReconfigInProgress)
  );

  // Receive `RecordReq(slot=55)` then run multiple ticks; zero gap-fill `RecordReq` or `Seq`/`Incarnation` Append may emit.
  let req55 = rep
    .step(Input::Msg(Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: Slot(55),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: b,
            incarnation: 1,
            seq: 1,
          },
          payload: b"peer-55".to_vec(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, req55, &mut disk);

  for _ in 0..8 {
    let tick_acts = rep.step(Input::Tick).map_err(|e| e.to_string())?;
    for act in &tick_acts {
      if let Action::Persist { mode, records, .. } = act {
        assert_ne!(
          *mode,
          PersistMode::Append,
          "must not emit Append during InstallSnapshot window: {records:?}"
        );
        for rec in records {
          assert!(
            !matches!(
              rec,
              PersistRecord::Seq { .. } | PersistRecord::Incarnation(_)
            ),
            "must not persist Seq/Incarnation during InstallSnapshot window: {rec:?}"
          );
        }
      }
    }
    for env in all_envelopes(&tick_acts) {
      assert!(
        !matches!(env.msg, Msg::RecordReq { .. }),
        "must not emit RecordReq during InstallSnapshot window: {env:?}"
      );
    }
    let _ = ack_all(&mut rep, tick_acts, &mut disk);
  }

  // Finish `InstallSnapshot(50)`, then verify `propose_finalize` is also blocked during a second `InstallSnapshot`.
  let inst_follow = rep
    .step(Input::Persisted(inst_pid))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, inst_follow, &mut disk);

  let joint_cfg = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(74),
    phase: VoterPhase::Joint {
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    },
  };
  let snap80 = Snapshot::new_with_cfg(Slot(80), b"snap-80".to_vec(), joint_cfg.clone());
  let a80 = rep
    .step(Input::InstallSnapshot(snap80))
    .map_err(|e| e.to_string())?;
  let _ = ack_all(&mut rep, a80, &mut disk);

  let snap90 = Snapshot::new_with_cfg(Slot(90), b"snap-90".to_vec(), joint_cfg);
  let _ = rep
    .step(Input::InstallSnapshot(snap90))
    .map_err(|e| e.to_string())?;
  assert_eq!(
    rep.propose_finalize(),
    Err(ConsensusErr::ReconfigInProgress)
  );
  Ok(())
}

#[test]
fn ur2_01_install_snapshot_prunes_stale_incarnation_proposers_above_through() -> TestRes {
  let (a, b, c) = (NodeId(1), NodeId(2), NodeId(3));
  let mut rep = Replica::new(cfg_for(a, &[a, b, c])).map_err(|e| e.to_string())?;
  let mut disk = Vec::new();

  // Raise `next_open_slot()` to 55 without committing prefix, then propose locally at Slot(55) with inc=1.
  let _ = deliver_decided(
    &mut rep,
    b,
    54,
    ValueKey {
      origin: b,
      incarnation: 1,
      seq: 10,
    },
    b"slot-54".to_vec(),
    &mut disk,
  )?;
  let (prop_key, prop_acts) = rep
    .propose(b"in-flight-55".to_vec())
    .map_err(|e| e.to_string())?;
  assert_eq!(prop_key.incarnation, 1);
  let _ = ack_all(&mut rep, prop_acts, &mut disk);

  // Install Snapshot(through=50) raising A's watermark `(a, 2, 1)` -> self incarnation becomes 3.
  let genesis_cfg = VoterConfig::genesis(vec![a, b, c]).map_err(|e| e.to_string())?;
  let snap50 = Snapshot::new_with_cfg(Slot(50), b"snap-50".to_vec(), genesis_cfg)
    .with_origin_watermarks(vec![(a, 2, 1)]);
  let inst_acts = rep
    .step(Input::InstallSnapshot(snap50))
    .map_err(|e| e.to_string())?;
  let follow = ack_all(&mut rep, inst_acts, &mut disk);
  assert_eq!(rep.incarnation(), 3);
  assert!(
    follow.iter().any(|act| matches!(
      act,
      Action::Dropped {
        key,
        slot: Some(Slot(55)),
        reason: DropReason::SnapshotCovered,
      } if *key == prop_key
    )),
    "stale inc=1 proposer at Slot(55) must be dropped cleanly: {follow:?}"
  );

  // Retransmit ticks must emit zero stale `RecordReq` carrying old `key.incarnation = 1`.
  for _ in 0..8 {
    let ticks = rep.step(Input::Tick).map_err(|e| e.to_string())?;
    let tick_follow = ack_all(&mut rep, ticks, &mut disk);
    for env in all_envelopes(&tick_follow) {
      assert!(
        !matches!(
          &env.msg,
          Msg::RecordReq {
            slot: Slot(55),
            proposal,
            ..
          } if proposal.key == prop_key
        ),
        "must not retransmit stale key under new incarnation: {env:?}"
      );
    }
  }
  Ok(())
}

#[test]
fn ur2_01_install_snapshot_with_already_scheduled_epoch_does_not_duplicate_config_changed()
-> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let mut sim = ReconfigSim::new(&[a, b, c]);
  sim.add_candidate(d);
  let _ = sim
    .replica_map
    .get_mut(&a)
    .ok_or("missing a")?
    .add_learner(d)
    .map_err(|e| e.to_string())?;
  sim.settle(4);

  // Commit user ops at Slots 0..=9 and `Joint(epoch=1, effective_slot=74)` at Slot(10).
  for s in 0..10_u64 {
    let payload = format!("op-{s}").into_bytes();
    let (_, acts) = sim
      .replica_map
      .get_mut(&a)
      .ok_or("missing a")?
      .propose(payload)
      .map_err(|e| e.to_string())?;
    sim.apply_act(a, acts);
    sim.settle(2);
  }
  sim.settle(6);
  let j_acts = sim
    .replica_map
    .get_mut(&a)
    .ok_or("missing a")?
    .propose_joint(vec![a, b, d])
    .map_err(|e| e.to_string())?;
  sim.apply_act(a, j_acts);
  while let Some(env) = sim.queue.pop_front() {
    let target = env.to;
    if let Some(rep) = sim.replica_map.get_mut(&target) {
      let acts = rep.step(Input::Msg(env)).map_err(|e| e.to_string())?;
      sim.apply_act(target, acts);
    }
    if sim
      .replica_map
      .get(&a)
      .is_some_and(|r| r.latest_cfg().cfg_epoch == 1)
    {
      break;
    }
  }
  sim.queue.clear();

  let rep_a_pre = sim.replica_map.get(&a).ok_or("missing a")?;
  assert_eq!(rep_a_pre.committed_cfg().cfg_epoch, 0);
  let joint_cfg = rep_a_pre.latest_cfg().clone();
  assert_eq!(joint_cfg.cfg_epoch, 1);
  assert_eq!(joint_cfg.effective_slot, Slot(10 + CFG_LAG));
  assert_eq!(
    sim.seen_cfg_by_node.get(&a).map(|s| s.contains(&1)),
    Some(true)
  );

  // Install `Snapshot(through=80, voter_cfg=epoch 1, pending_cfg=None)` on A via `ReconfigSim`.
  // `ReconfigSim::apply_act` asserts `ConfigChanged` for epoch 1 cannot fire twice.
  let snap80 = Snapshot::new_with_cfg(Slot(80), b"snap-80".to_vec(), joint_cfg);
  let inst_acts = sim
    .replica_map
    .get_mut(&a)
    .ok_or("missing a")?
    .step(Input::InstallSnapshot(snap80))
    .map_err(|e| e.to_string())?;
  sim.apply_act(a, inst_acts);

  let rep_a = sim.replica_map.get(&a).ok_or("missing a")?;
  assert_eq!(rep_a.snap_through(), Some(Slot(80)));
  assert_eq!(rep_a.committed_cfg().cfg_epoch, 1);

  sim.isolate(&[a], &[b]);
  sim.heal();
  sim.restart(a);
  let rec_a = sim.replica_map.get(&a).ok_or("missing restarted a")?;
  assert_eq!(rec_a.snap_through(), Some(Slot(80)));
  assert_eq!(rec_a.committed_cfg().cfg_epoch, 1);
  Ok(())
}

#[test]
fn ul1_56_snapshot_preserves_decided_joint_across_activation_and_recovery() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let cfg = cfg_for(b, &[a, b, c]);
  let mut rep = Replica::new(cfg.clone()).map_err(|e| e.to_string())?;
  let genesis = rep.committed_cfg().clone();
  let mut disk = Vec::new();
  let cmd = ConfigCmd::Joint {
    cfg_epoch: 1,
    old_li: vec![a, b, c],
    new_li: vec![a, b, d],
  };
  let acts = rep
    .step(Input::Msg(Envelope {
      from: a,
      to: b,
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: a,
            incarnation: 1,
            seq: 1,
          },
          payload: cmd.encode(),
        },
      },
    }))
    .map_err(|e| e.to_string())?;
  let joint = cmd.into_voter_config(Slot(CFG_LAG));
  let stale = |s| Snapshot::new_with_cfg(Slot(s), vec![], genesis.clone());

  // The commit is queued, but the public durable frontier must not move before the ack.
  assert_eq!(rep.next_commit_slot(), Slot(0));
  assert!(
    acts
      .iter()
      .any(|act| matches!(act, Action::Persist { records, .. }
        if records.contains(&PersistRecord::CommitFrontier { next_commit_slot: 1 })
      ))
  );
  assert_eq!(
    rep.step(Input::InstallSnapshot(stale(CFG_LAG))),
    Err(ConsensusErr::CorruptSnapshot)
  );
  let _ = ack_all(&mut rep, acts, &mut disk);
  assert_eq!(rep.latest_cfg(), &joint);
  assert_eq!(rep.committed_cfg(), &genesis);

  let mut other = joint.clone();
  other.phase = VoterPhase::Joint {
    old_li: vec![a, b, c],
    new_li: vec![b, c, d],
  };
  let mut shifted = joint.clone();
  shifted.effective_slot = Slot(CFG_LAG + 1);
  for bad in [
    stale(CFG_LAG),
    stale(1),
    stale(1).with_pending_cfg(Some(other.clone())),
    stale(1).with_pending_cfg(Some(shifted)),
    Snapshot::new_with_cfg(Slot(CFG_LAG), vec![], other),
  ] {
    assert_eq!(
      rep.step(Input::InstallSnapshot(bad)),
      Err(ConsensusErr::CorruptSnapshot)
    );
  }
  assert_eq!(rep.snap_through(), None);
  assert_eq!(rep.latest_cfg(), &joint);

  // The snapshot records the active configuration of the next slot.
  for snap in [
    stale(CFG_LAG - 2).with_pending_cfg(Some(joint.clone())),
    Snapshot::new_with_cfg(Slot(CFG_LAG - 1), vec![], joint.clone()),
  ] {
    let through = snap.through_slot;
    let install = rep
      .step(Input::InstallSnapshot(snap))
      .map_err(|e| e.to_string())?;
    let follow = ack_all(&mut rep, install, &mut disk);
    assert!(
      !follow
        .iter()
        .any(|act| matches!(act, Action::ConfigChanged { .. }))
    );
    let recovered = Replica::recover(cfg.clone(), &disk, 4).map_err(|e| e.to_string())?;
    assert_eq!(recovered.snap_through(), Some(through));
    assert_eq!(
      rep.committed_cfg(),
      if through.0 + 1 == CFG_LAG {
        &joint
      } else {
        &genesis
      }
    );
    assert_eq!(recovered.committed_cfg(), rep.committed_cfg());
    assert_eq!(recovered.latest_cfg(), &joint);
  }
  Ok(())
}

#[test]
fn ul1_56_snapshot_cannot_erase_an_earlier_install_awaiting_ack() -> TestRes {
  let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
  let cfg = cfg_for(b, &[a, b, c]);
  let mut rep = Replica::new(cfg.clone()).map_err(|e| e.to_string())?;
  let genesis = rep.committed_cfg().clone();
  let joint = VoterConfig {
    cfg_epoch: 1,
    effective_slot: Slot(10 + CFG_LAG),
    phase: VoterPhase::Joint {
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    },
  };
  let initial =
    Snapshot::new_with_cfg(Slot(10), vec![], genesis.clone()).with_pending_cfg(Some(joint.clone()));
  let first = rep
    .step(Input::InstallSnapshot(initial))
    .map_err(|e| e.to_string())?;
  let missing = Snapshot::new_with_cfg(Slot(80), vec![], genesis);
  assert_eq!(
    rep.step(Input::InstallSnapshot(missing)),
    Err(ConsensusErr::CorruptSnapshot)
  );
  let valid = Snapshot::new_with_cfg(Slot(80), vec![], joint.clone());
  let second = rep
    .step(Input::InstallSnapshot(valid))
    .map_err(|e| e.to_string())?;
  let mut disk = Vec::new();
  let _ = ack_all(&mut rep, first, &mut disk);
  let _ = ack_all(&mut rep, second, &mut disk);
  assert_eq!(rep.committed_cfg(), &joint);
  let recovered = Replica::recover(cfg, &disk, 4).map_err(|e| e.to_string())?;
  assert_eq!(recovered.committed_cfg(), &joint);
  Ok(())
}
