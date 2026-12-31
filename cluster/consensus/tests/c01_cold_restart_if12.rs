//! C01 cold-restart replay and stale-compaction rejection tests (`IF12`).

use quepaxa_io::Replica;
#[path = "support/mem_node.rs"]
pub mod mem_node;
#[path = "support/sim_net.rs"]
mod sim_net;
#[path = "support/sm.rs"]
mod sm;
#[path = "support/tmp.rs"]
mod tmp;

use std::{
  collections::VecDeque,
  fs,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, SpiConsensusDriver, WalIdentity, WitnessDriver,
  decode_checkpoint_with, encode_wal_frame,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{ConsensusDriver, ConsensusEvent, Slot as SpiSlot};
use hio::{spawn_local, time::sleep};
use mem_node::start_mem_node;
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusErr, Envelope, Msg, PersistRecord, Proposal, Register, Slot, Snapshot, ValueKey,
};
use sim_net::{SimNet, cfg_for};
use sm::TestStateMachine;
use tmp::make_tmp_dir;

/// Encodes a checkpoint frame carrying the default unbound zero identity.
fn encode_frame(epoch: u64, records: &[PersistRecord]) -> Result<Vec<u8>, DriverErr> {
  encode_wal_frame(
    FrameSpec {
      epoch,
      is_checkpoint: true,
      ..FrameSpec::default()
    },
    records,
  )
  .map(|(bytes, _)| bytes)
}

/// Decodes a checkpoint frame carrying the default unbound zero identity.
fn decode_checkpoint(bytes: &[u8]) -> Result<(u64, Vec<PersistRecord>), DriverErr> {
  decode_checkpoint_with(bytes, WalIdentity::default())
}

#[hio::test]
async fn if12_cold_restart_replays_snapshot_and_committed_prefix_only() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let mut logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let mut nodes = Vec::new();
  for (&id, log) in members.iter().zip(logs.iter().cloned()) {
    nodes.push(
      WitnessDriver::open(cfg_for(id, &members), log, 0)
        .await
        .unwrap(),
    );
  }
  let mut net = SimNet::new(members.to_vec(), nodes);

  for s in 0..=4_u64 {
    let (_, out) = net.nodes[0]
      .propose(format!("val-{s}").into_bytes())
      .await
      .unwrap();
    net.record_out(0, out).await;
    assert!(net.drive_until(s + 1, 40).await);
  }
  assert_eq!(net.nodes[0].committed_slot(), Some(Slot(4)));

  // 1. Reopen uncompacted: fresh state machine receives commits 0..=4.
  let mut reopened_uncompacted =
    WitnessDriver::open(cfg_for(NodeId(1), &members), logs[0].reboot(), 10)
      .await
      .unwrap();
  let mut sm_uncompacted = TestStateMachine::default();
  sm_uncompacted.apply_events(reopened_uncompacted.drain_events());
  assert_eq!(sm_uncompacted.snap, None);
  assert_eq!(sm_uncompacted.applied.len(), 5);
  for s in 0..=4_u64 {
    assert_eq!(
      sm_uncompacted.applied.get(&s),
      Some(&format!("val-{s}").into_bytes())
    );
  }

  // 2. Compact to 2, reopen: must deliver Snapshot(2) followed by Commit(3), Commit(4).
  net.nodes[0]
    .compact_through(Slot(2), b"snap-through-2".to_vec())
    .await
    .unwrap();
  let mut reopened_c2 = WitnessDriver::open(cfg_for(NodeId(1), &members), logs[0].reboot(), 11)
    .await
    .unwrap();
  let ev_c2 = reopened_c2.drain_events();
  assert_eq!(ev_c2.len(), 3);
  assert!(matches!(
    &ev_c2[0],
    ConsensusEvent::Snapshot { through: SpiSlot(2), state_byte } if state_byte == b"snap-through-2"
  ));
  assert!(matches!(&ev_c2[1], ConsensusEvent::Commit(c) if c.slot == SpiSlot(3)));
  assert!(matches!(&ev_c2[2], ConsensusEvent::Commit(c) if c.slot == SpiSlot(4)));
  let mut sm_c2 = TestStateMachine::default();
  sm_c2.apply_events(ev_c2);
  assert_eq!(sm_c2.snap, Some((2, b"snap-through-2".to_vec())));
  assert_eq!(
    sm_c2.applied.keys().copied().collect::<Vec<_>>(),
    vec![3, 4]
  );

  // 3. Commit slot 5 on reopened driver and apply real driver commit events (asserting zero replay).
  net.nodes[0] = reopened_c2;
  let _ = net.take_node0_commits();
  let (_, out5) = net.nodes[0].propose(b"val-5".to_vec()).await.unwrap();
  net.record_out(0, out5).await;
  assert!(net.drive_until(6, 40).await);
  sm_c2.apply_events(net.take_node0_commits());
  assert_eq!(
    sm_c2.applied.keys().copied().collect::<Vec<_>>(),
    vec![3, 4, 5]
  );
  assert_eq!(sm_c2.applied.get(&5), Some(&b"val-5".to_vec()));

  // 4. Compact to 4 on node 1, reopen: must deliver Snapshot(4) and Commit(5).
  net.nodes[1]
    .compact_through(Slot(4), b"snap-through-4".to_vec())
    .await
    .unwrap();
  let mut reopened_c4 = WitnessDriver::open(cfg_for(NodeId(2), &members), logs[1].reboot(), 12)
    .await
    .unwrap();
  let ev_c4 = reopened_c4.drain_events();
  assert_eq!(ev_c4.len(), 2);
  assert!(matches!(
    &ev_c4[0],
    ConsensusEvent::Snapshot { through: SpiSlot(4), state_byte } if state_byte == b"snap-through-4"
  ));
  assert!(matches!(&ev_c4[1], ConsensusEvent::Commit(c) if c.slot == SpiSlot(5)));

  // 5. Out-of-frontier Decided (slot 7) and uncommitted Register (slot 6) must NOT replay.
  let mut frontier_log = logs[1].reboot();
  frontier_log.load().await.unwrap();
  let mut reg6 = Register::default();
  reg6.record(
    1,
    Proposal {
      priority: 1,
      key: ValueKey {
        origin: NodeId(1),
        incarnation: 0,
        seq: 99,
      },
      payload: b"uncommitted-6".to_vec(),
    },
  );
  frontier_log
    .append_batch(&[
      PersistRecord::Register {
        slot: Slot(6),
        cfg_epoch: 0,
        register: reg6,
      },
      PersistRecord::Decided {
        slot: Slot(7),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(1),
            incarnation: 0,
            seq: 100,
          },
          payload: b"out-of-frontier-7".to_vec(),
        },
      },
    ])
    .await
    .unwrap();
  let mut reopened_frontier =
    WitnessDriver::open(cfg_for(NodeId(2), &members), frontier_log.reboot(), 13)
      .await
      .unwrap();
  let ev_frontier = reopened_frontier.drain_events();
  assert!(
    !ev_frontier.iter().any(|ev| matches!(
      ev,
      ConsensusEvent::Commit(c) if c.slot.0 >= 6
    )),
    "out-of-frontier or uncommitted entries must not be delivered"
  );
  logs[0] = logs[0].reboot();
}

#[hio::test]
async fn if12_rejects_stale_compact_persisted_and_pending_and_meta_mismatch() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let dir0 = make_tmp_dir("if12_stale");
  let log0 = FsDurableLog::open_current(dir0.clone()).await.unwrap();
  let ckpt_path = log0.checkpoint_path();
  let mut n0 = WitnessDriver::open(cfg_for(NodeId(1), &members), log0, 0)
    .await
    .unwrap();
  let mut mem_logs = [CrashableMemLog::new(), CrashableMemLog::new()];
  let mut n2 = WitnessDriver::open(cfg_for(NodeId(2), &members), mem_logs[0].clone(), 0)
    .await
    .unwrap();
  let mut n3 = WitnessDriver::open(cfg_for(NodeId(3), &members), mem_logs[1].clone(), 0)
    .await
    .unwrap();

  let mut queue: VecDeque<Envelope> = VecDeque::new();
  for s in 0..=4_u64 {
    let (_, out) = n0.propose(format!("if12-{s}").into_bytes()).await.unwrap();
    queue.extend(out.outbound);
    for _ in 0..40 {
      while let Some(env) = queue.pop_front() {
        let out = match env.to.0 {
          1 => n0.deliver(env).await.unwrap(),
          2 => n2.deliver(env).await.unwrap(),
          _ => n3.deliver(env).await.unwrap(),
        };
        queue.extend(out.outbound);
      }
      if n0.committed_slot() >= Some(Slot(s)) {
        break;
      }
      queue.extend(n0.tick().await.unwrap().outbound);
      queue.extend(n2.tick().await.unwrap().outbound);
      queue.extend(n3.tick().await.unwrap().outbound);
    }
    assert_eq!(n0.committed_slot(), Some(Slot(s)));
  }

  let recs1 = n2.log().reboot().load().await.unwrap();
  let mut pending_rep = Replica::recover(cfg_for(NodeId(2), &members), &recs1, 0).unwrap();
  let _ = pending_rep
    .compact_through(Slot(4), b"pending-4".to_vec())
    .unwrap();
  assert!(matches!(
    pending_rep.compact_through(Slot(2), b"stale-pending-2".to_vec()),
    Err(ConsensusErr::StaleSnapshot {
      snap_slot: Slot(2),
      local_slot: Slot(4),
    })
  ));

  let (snap4, _) = n0
    .compact_through(Slot(4), b"persisted-4".to_vec())
    .await
    .unwrap();
  let ckpt_bytes_before = fs::read(&ckpt_path).unwrap();
  assert!(matches!(
    n0.compact_through(Slot(2), b"stale-2".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot {
      snap_slot: Slot(2),
      local_slot: Slot(4),
    }))
  ));
  assert!(matches!(
    n0.compact_through(Slot(4), b"equal-4".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot {
      snap_slot: Slot(4),
      local_slot: Slot(4),
    }))
  ));
  assert_eq!(n0.last_snapshot(), Some(&snap4));
  assert_eq!(fs::read(&ckpt_path).unwrap(), ckpt_bytes_before);

  drop(n0);
  drop(n2);
  drop(n3);
  let reopened_log0 = FsDurableLog::open_current(dir0.clone()).await.unwrap();
  let mut reopened0 = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log0, 10)
    .await
    .unwrap();
  let mut sm = TestStateMachine::default();
  sm.apply_events(reopened0.drain_events());
  assert_eq!(sm.snap, Some((4, b"persisted-4".to_vec())));
  assert!(sm.applied.is_empty());

  mem_logs[0] = mem_logs[0].reboot();
  mem_logs[1] = mem_logs[1].reboot();
  let mut n2 = WitnessDriver::open(cfg_for(NodeId(2), &members), mem_logs[0].clone(), 10)
    .await
    .unwrap();
  let mut n3 = WitnessDriver::open(cfg_for(NodeId(3), &members), mem_logs[1].clone(), 10)
    .await
    .unwrap();
  let (_, out5) = reopened0.propose(b"if12-5".to_vec()).await.unwrap();
  queue.clear();
  queue.extend(out5.outbound);
  let to_spi = |commits: Vec<anydb_cluster_consensus::CommittedEntry>| -> Vec<ConsensusEvent> {
    commits
      .into_iter()
      .map(|c| {
        ConsensusEvent::Commit(anydb_spi_cluster::CommittedEntry {
          slot: SpiSlot(c.slot.0),
          key: anydb_spi_cluster::ValueKey {
            origin: anydb_spi_type::NodeId(c.key.origin.0),
            incarnation: c.key.incarnation,
            seq: c.key.seq,
          },
          payload: c.payload,
        })
      })
      .collect()
  };
  sm.apply_events(to_spi(out5.commits));
  for _ in 0..40 {
    while let Some(env) = queue.pop_front() {
      let to = env.to.0;
      let out = match to {
        1 => reopened0.deliver(env).await.unwrap(),
        2 => n2.deliver(env).await.unwrap(),
        _ => n3.deliver(env).await.unwrap(),
      };
      queue.extend(out.outbound);
      if to == 1 {
        sm.apply_events(to_spi(out.commits));
      }
    }
    if reopened0.committed_slot() >= Some(Slot(5)) {
      break;
    }
    queue.extend(reopened0.tick().await.unwrap().outbound);
    queue.extend(n2.tick().await.unwrap().outbound);
    queue.extend(n3.tick().await.unwrap().outbound);
  }
  assert_eq!(reopened0.committed_slot(), Some(Slot(5)));
  assert_eq!(sm.applied.keys().copied().collect::<Vec<_>>(), vec![5]);
  assert_eq!(sm.applied.get(&5), Some(&b"if12-5".to_vec()));

  let stale_snap = Snapshot::new(Slot(2), b"older-snap-2".to_vec());
  let mut bad_ckpt = reopened0.replica().export_checkpoint(Some(stale_snap));
  for rec in &mut bad_ckpt {
    if let PersistRecord::Meta { snap_through, .. } = rec {
      *snap_through = Some(Slot(4));
    }
  }
  let mut bad_log = CrashableMemLog::new();
  bad_log.replace_checkpoint(&bad_ckpt).await.unwrap();
  let bad_res = WitnessDriver::open(cfg_for(NodeId(1), &members), bad_log.reboot(), 20).await;
  assert!(matches!(
    bad_res,
    Err(DriverErr::Consensus(ConsensusErr::SnapshotMetaMismatch {
      meta_through: Some(Slot(4)),
      snap_through: Some(Slot(2)),
    }))
  ));

  let _ = fs::remove_dir_all(&dir0);
}

#[hio::test]
async fn if12_spi_driver_cold_restart_replays_snapshot_pending_compact_and_prefix() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let w1 = Rc::new(start_mem_node(NodeId(1), &members, logs[0].clone()).await);
  let w2 = start_mem_node(NodeId(2), &members, logs[1].clone()).await;
  let w3 = start_mem_node(NodeId(3), &members, logs[2].clone()).await;
  let addrs = [w1.local_addr(), w2.local_addr(), w3.local_addr()];
  w1.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();
  w1.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w2.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w2.try_set_peer_addr(NodeId(3), addrs[2]).unwrap();
  w3.try_set_peer_addr(NodeId(1), addrs[0]).unwrap();
  w3.try_set_peer_addr(NodeId(2), addrs[1]).unwrap();

  let mut sm_before = TestStateMachine::default();
  for s in 0..=4_u64 {
    w1.propose(format!("spi-{s}").into_bytes()).await.unwrap();
    let dl = Instant::now() + Duration::from_secs(5);
    while w1.committed_slot() < Some(Slot(s)) {
      assert!(Instant::now() < dl);
      sleep(Duration::from_millis(10)).await;
    }
    sm_before.apply_events(w1.drain_events());
  }
  assert_eq!(sm_before.applied.len(), 5);

  // Stale compact_through(2) while compact_through(4) checkpoint is paused in-flight fails cleanly.
  logs[0].pause_persist();
  let w1_c4 = Rc::clone(&w1);
  let c4_task =
    spawn_local(async move { w1_c4.compact_through(Slot(4), b"spi-snap-4".to_vec()).await });
  logs[0].wait_persist_paused().await;
  let stale_pending = w1.compact_through(Slot(2), b"spi-stale-2".to_vec()).await;
  assert!(matches!(
    stale_pending,
    Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot { .. }))
  ));
  logs[0].resume_persist();
  assert_eq!(c4_task.await.unwrap().unwrap().through_slot, Slot(4));

  Rc::try_unwrap(w1).ok().unwrap().shutdown().await;
  let mut w1_re =
    SpiConsensusDriver::new(start_mem_node(NodeId(1), &members, logs[0].reboot()).await);
  let mut sm_re = TestStateMachine::default();
  sm_re.apply_events(w1_re.drain_events());
  assert_eq!(sm_re.snap, Some((4, b"spi-snap-4".to_vec())));
  assert!(sm_re.applied.is_empty());

  w1_re.into_inner().shutdown().await;
  w2.shutdown().await;
  w3.shutdown().await;
}

#[hio::test]
async fn rl4_02_codec_v2_and_clean_disk_rejoin_incarnation_isolation() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg = cfg_for(NodeId(1), &members);

  // 1. Seed a durable checkpoint on node 1 carrying origin_watermarks.
  let mut drv1 = WitnessDriver::open(cfg.clone(), CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let (k1, _) = drv1.propose(b"before-wipe".to_vec()).await.unwrap();
  assert_eq!(k1.incarnation, 1);
  assert_eq!(k1.seq, 1);
  let _ = drv1
    .deliver(Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: 1,
          key: k1,
          payload: b"before-wipe".to_vec(),
        },
      },
    })
    .await
    .unwrap();
  drv1
    .compact_through(Slot(0), b"snap-rl4-02".to_vec())
    .await
    .unwrap();
  let snap = drv1.last_snapshot().unwrap().clone();
  assert!(snap.origin_watermarks.contains(&(NodeId(1), 1, 1)));

  // 2. Codec v2 round-trips PersistRecord::Incarnation and Snapshot origin_watermarks.
  let recs = drv1.replica().export_checkpoint(Some(snap.clone()));
  let frame = encode_frame(7, &recs).unwrap();
  let (ep, decoded) = decode_checkpoint(&frame).unwrap();
  assert_eq!(ep, 7);
  assert!(
    decoded
      .iter()
      .any(|r| matches!(r, PersistRecord::Incarnation(1)))
  );

  // 3. Clean-disk node 1 installs snapshot -> incarnation jumps to 2 while seq resets cleanly.
  let clean_log = CrashableMemLog::new();
  let mut drv_rejoin = WitnessDriver::open(cfg.clone(), clean_log.clone(), 10)
    .await
    .unwrap();
  let _ = drv_rejoin.install_snapshot(snap).await.unwrap();
  let (k2, _) = drv_rejoin.propose(b"after-wipe".to_vec()).await.unwrap();
  assert_eq!(k2.incarnation, 2);
  assert_eq!(k2.seq, 1);
  assert_ne!(k1, k2);

  // 4. Crash reopen after clean-disk rejoin raises incarnation further to 3.
  let reopened = WitnessDriver::open(cfg, clean_log.reboot(), 20)
    .await
    .unwrap();
  assert_eq!(reopened.replica().incarnation(), 3);
}
