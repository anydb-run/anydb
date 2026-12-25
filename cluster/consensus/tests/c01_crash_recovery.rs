//! C01 crash-recovery, async `HioFsDurableLog` fault-injection, and safety tests.

mod support;

use std::{
  cell::Cell,
  collections::{BTreeMap, VecDeque},
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  CrashPoint, CrashableMemLog, DriverErr, DurableLog, FsDurableLog, HioFsDurableLog, StepOut,
  WitnessDriver,
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, ConsensusErr, Envelope, PersistRecord, Proposal, Register, Slot, Snapshot, ValueKey,
};
use support::{FaultFsDriver, FsFault};

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(1) };
}

fn make_tmp_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let ns = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_c01_{tag}_{}_{ns}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn cfg_for(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

struct SimNet<L: DurableLog> {
  members: Vec<NodeId>,
  nodes: Vec<WitnessDriver<L>>,
  queue: VecDeque<Envelope>,
  decided: BTreeMap<Slot, (ValueKey, Vec<u8>)>,
  max_committed: Vec<u64>,
}

impl<L: DurableLog> SimNet<L> {
  async fn record_out(&mut self, node_idx: usize, out: StepOut) {
    self.queue.extend(out.outbound);
    for entry in out.commits {
      if let Some((prev_key, prev_payload)) = self.decided.get(&entry.slot) {
        assert_eq!(
          prev_key, &entry.key,
          "conflicting value key decided at {:?} on node {}",
          entry.slot, self.members[node_idx].0
        );
        assert_eq!(
          prev_payload, &entry.payload,
          "conflicting payload decided at {:?} on node {}",
          entry.slot, self.members[node_idx].0
        );
      } else {
        self.decided.insert(entry.slot, (entry.key, entry.payload));
      }
    }
    let next = self.nodes[node_idx].next_commit_slot().0;
    assert!(
      next >= self.max_committed[node_idx],
      "committed prefix shrank on node {}: {} < {}",
      self.members[node_idx].0,
      next,
      self.max_committed[node_idx]
    );
    self.max_committed[node_idx] = next;
    for (peer, through) in out.need_snapshots {
      if let Some(peer_idx) = self.members.iter().position(|&m| m == peer)
        && let Some(snap) = self.nodes[peer_idx].last_snapshot().cloned()
        && snap.through_slot >= through
        && let Ok(snap_out) = self.nodes[node_idx].install_snapshot(snap).await
      {
        self.queue.extend(snap_out.outbound);
        let after = self.nodes[node_idx].next_commit_slot().0;
        assert!(after >= self.max_committed[node_idx]);
        self.max_committed[node_idx] = after;
      }
    }
  }

  fn node_idx(&self, id: NodeId) -> usize {
    self.members.iter().position(|&m| m == id).unwrap()
  }

  async fn drive_until(&mut self, target_commits: u64, max_rounds: usize) -> bool {
    for _ in 0..max_rounds {
      let mut drained = 0usize;
      while let Some(env) = self.queue.pop_front() {
        let idx = self.node_idx(env.to);
        if let Ok(out) = self.nodes[idx].deliver(env).await {
          self.record_out(idx, out).await;
        }
        drained += 1;
        if drained >= 256 {
          break;
        }
      }
      if self
        .nodes
        .iter()
        .all(|n| n.next_commit_slot().0 >= target_commits)
      {
        return true;
      }
      for idx in 0..self.nodes.len() {
        if let Ok(out) = self.nodes[idx].tick().await {
          self.record_out(idx, out).await;
        }
      }
    }
    self
      .nodes
      .iter()
      .all(|n| n.next_commit_slot().0 >= target_commits)
  }
}

async fn run_crash_scenario(node_cnt: usize) {
  let members: Vec<NodeId> = (1..=node_cnt as u64).map(NodeId).collect();
  let mut nodes = Vec::with_capacity(node_cnt);
  for &id in &members {
    let log = CrashableMemLog::new();
    nodes.push(
      WitnessDriver::open(cfg_for(id, &members), log, 0)
        .await
        .unwrap(),
    );
  }
  let mut net = SimNet {
    members: members.clone(),
    nodes,
    queue: VecDeque::new(),
    decided: BTreeMap::new(),
    max_committed: vec![0; node_cnt],
  };

  for slot_idx in 0..6u64 {
    let leader = (slot_idx as usize) % node_cnt;
    let (_, out) = net.nodes[leader]
      .propose(format!("cmd-{slot_idx}").into_bytes())
      .await
      .unwrap();
    net.record_out(leader, out).await;
    if slot_idx % 2 == 0 {
      let rival = (leader + 1) % node_cnt;
      let (_, rival_out) = net.nodes[rival]
        .propose(format!("rival-{slot_idx}").into_bytes())
        .await
        .unwrap();
      net.record_out(rival, rival_out).await;
    }
    assert!(
      net.drive_until(net.decided.len() as u64, 40).await,
      "failed to converge after proposing slot {slot_idx}"
    );
  }
  let baseline_commits = net.decided.len() as u64;
  assert!(baseline_commits >= 6);

  let wal_points = [
    CrashPoint::BeforeWalWrite,
    CrashPoint::TornWalTail,
    CrashPoint::AfterWalSyncBeforeReply,
  ];
  let minority = (node_cnt - 1) / 2;
  for (round, &pt) in wal_points.iter().enumerate() {
    let target = baseline_commits + (round as u64) + 1;
    let victims: Vec<usize> = (1..=minority.min(node_cnt - 1)).collect();
    for &v in &victims {
      net.nodes[v].log_mut().arm_crash(pt);
    }
    let proposer = 0;
    let (_, prop_out) = net.nodes[proposer]
      .propose(format!("wal-crash-{round}").into_bytes())
      .await
      .unwrap();
    net.record_out(proposer, prop_out).await;

    let wave_len = net.queue.len();
    for _ in 0..wave_len {
      if let Some(env) = net.queue.pop_front() {
        let idx = net.node_idx(env.to);
        match net.nodes[idx].deliver(env).await {
          Ok(out) => net.record_out(idx, out).await,
          Err(DriverErr::Io(_)) => {
            assert!(net.nodes[idx].is_fenced());
            let prev_tick = net.nodes[idx].tick_now();
            let prev_committed = net.max_committed[idx];
            let rebooted_log = net.nodes[idx].log().reboot();
            let recovered =
              WitnessDriver::open(cfg_for(members[idx], &members), rebooted_log, prev_tick + 1)
                .await
                .unwrap();
            assert_eq!(recovered.member_li(), members.as_slice());
            assert!(recovered.tick_now() > prev_tick);
            assert!(
              recovered.next_commit_slot().0 >= prev_committed,
              "committed prefix shrank after reboot on node {}: {} < {}",
              members[idx].0,
              recovered.next_commit_slot().0,
              prev_committed
            );
            net.nodes[idx] = recovered;
          }
          Err(other) => panic!("unexpected error during WAL crash injection: {other}"),
        }
      }
    }
    for &v in &victims {
      let prev_tick = net.nodes[v].tick_now();
      let prev_committed = net.max_committed[v];
      let rebooted_log = net.nodes[v].log().reboot();
      let recovered = WitnessDriver::open(cfg_for(members[v], &members), rebooted_log, prev_tick)
        .await
        .unwrap();
      assert_eq!(recovered.member_li(), members.as_slice());
      assert!(recovered.next_commit_slot().0 >= prev_committed);
      net.nodes[v] = recovered;
    }
    assert!(
      net.drive_until(target, 80).await,
      "failed to commit through {target} after WAL crash point {pt:?} ({node_cnt} nodes)"
    );
  }

  let snap_slot = Slot(net.nodes[0].next_commit_slot().0 - 2);
  let snap_points = [
    CrashPoint::BeforeSnapRename,
    CrashPoint::AfterSnapRenameBeforeWalTruncate,
  ];
  for &pt in &snap_points {
    for idx in 0..node_cnt {
      let prev_tick = net.nodes[idx].tick_now();
      let prev_committed = net.max_committed[idx];
      net.nodes[idx].log_mut().arm_crash(pt);
      let res = net.nodes[idx]
        .compact_through(snap_slot, format!("snap-{idx}").into_bytes())
        .await;
      assert!(matches!(res, Err(DriverErr::Io(_))));
      assert!(net.nodes[idx].is_fenced());
      let rebooted_log = net.nodes[idx].log().reboot();
      let recovered =
        WitnessDriver::open(cfg_for(members[idx], &members), rebooted_log, prev_tick + 5)
          .await
          .unwrap();
      assert_eq!(recovered.member_li(), members.as_slice());
      assert!(recovered.tick_now() >= prev_tick + 5);
      assert!(
        recovered.next_commit_slot().0 >= prev_committed,
        "committed prefix shrank after snapshot crash {pt:?} on node {}",
        members[idx].0
      );
      if pt == CrashPoint::AfterSnapRenameBeforeWalTruncate {
        assert_eq!(recovered.replica().snap_through(), Some(snap_slot));
      }
      net.nodes[idx] = recovered;
    }
  }

  let final_snap_slot = Slot(snap_slot.0 + 1);
  let (snap, out) = net.nodes[0]
    .compact_through(final_snap_slot, b"final-snap".to_vec())
    .await
    .unwrap();
  net.record_out(0, out).await;
  assert_eq!(net.nodes[0].log().wal_len(), 0);
  assert!(snap.verify());

  let final_target = net.nodes[0].next_commit_slot().0 + 1;
  let (_, prop_out) = net.nodes[0].propose(b"after-snap".to_vec()).await.unwrap();
  net.record_out(0, prop_out).await;
  assert!(
    net.drive_until(final_target, 80).await,
    "cluster failed to advance after snapshot compaction ({node_cnt} nodes)"
  );
}

#[hio::test]
async fn power_loss_at_every_reply_and_snapshot_switch_5_nodes() {
  run_crash_scenario(5).await;
}

#[hio::test]
async fn power_loss_at_every_reply_and_snapshot_switch_9_nodes() {
  run_crash_scenario(9).await;
}

#[hio::test]
async fn fs_durable_log_recovery_snapshot_truncation_and_torn_tail() {
  let dir = make_tmp_dir("fs_recovery");
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log1 = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let wal_path = log1.wal_path();
  let ckpt_path = log1.checkpoint_path();

  let mut n1 = WitnessDriver::open(cfg_for(NodeId(1), &members), log1, 0)
    .await
    .unwrap();
  let mut others = [
    WitnessDriver::open(cfg_for(NodeId(2), &members), CrashableMemLog::new(), 0)
      .await
      .unwrap(),
    WitnessDriver::open(cfg_for(NodeId(3), &members), CrashableMemLog::new(), 0)
      .await
      .unwrap(),
  ];

  let mut queue: VecDeque<Envelope> = VecDeque::new();
  for slot_idx in 0..6u64 {
    let (_, out) = n1
      .propose(format!("fs-{slot_idx}").into_bytes())
      .await
      .unwrap();
    queue.extend(out.outbound);
    for _ in 0..40 {
      while let Some(env) = queue.pop_front() {
        let out = match env.to.0 {
          1 => n1.deliver(env).await.unwrap(),
          2 => others[0].deliver(env).await.unwrap(),
          _ => others[1].deliver(env).await.unwrap(),
        };
        queue.extend(out.outbound);
      }
      if n1.next_commit_slot().0 > slot_idx {
        break;
      }
      queue.extend(n1.tick().await.unwrap().outbound);
      queue.extend(others[0].tick().await.unwrap().outbound);
      queue.extend(others[1].tick().await.unwrap().outbound);
    }
    assert!(n1.next_commit_slot().0 > slot_idx);
  }

  let (snap, _) = n1
    .compact_through(Slot(3), b"state-through-3".to_vec())
    .await
    .unwrap();
  assert!(ckpt_path.exists());
  assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);
  let committed_before = n1.next_commit_slot();
  let tick_before = n1.tick_now();
  drop(n1);

  fs::write(&wal_path, b"QPXW\x01\x00\x00\x00").unwrap();
  let reopened_log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let reopened = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log, tick_before + 10)
    .await
    .unwrap();
  assert_eq!(reopened.member_li(), &members);
  assert_eq!(reopened.tick_now(), tick_before + 10);
  assert!(reopened.next_commit_slot() >= committed_before);
  assert_eq!(reopened.replica().snap_through(), Some(Slot(3)));
  assert_eq!(reopened.last_snapshot(), Some(&snap));
  assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn corrupt_snapshot_and_member_mismatch_rejected() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut driver = WitnessDriver::open(cfg_for(NodeId(1), &members), log, 5)
    .await
    .unwrap();

  let mut bad_snap = Snapshot::new(Slot(0), b"good".to_vec());
  bad_snap.state_byte[0] ^= 0xFF;
  assert!(!bad_snap.verify());
  assert!(matches!(
    driver.install_snapshot(bad_snap.clone()).await,
    Err(DriverErr::CorruptSnapshot)
  ));
  assert!(matches!(
    driver
      .log_mut()
      .replace_checkpoint(&[PersistRecord::Snapshot(bad_snap)])
      .await,
    Err(DriverErr::CorruptSnapshot)
  ));
  assert!(!driver.log().has_checkpoint());
  assert_eq!(driver.next_commit_slot(), Slot(0));

  let meta = driver.replica().export_checkpoint(None);
  driver.log_mut().replace_checkpoint(&meta).await.unwrap();
  let wrong_members = [NodeId(1), NodeId(2), NodeId(4)];
  let res = WitnessDriver::open(
    cfg_for(NodeId(1), &wrong_members),
    driver.log().reboot(),
    10,
  )
  .await;
  assert!(matches!(
    res,
    Err(DriverErr::Consensus(ConsensusErr::MemberMismatch))
  ));
}

#[hio::test]
async fn hio_fs_durable_log_sync_dir_write_post_rename_faults_and_corrupt_frames() {
  // 1. Fail sync_dir immediately after creating wal.log -> open returns Io error.
  let dir1 = make_tmp_dir("fault_sync_dir");
  let fault_drv1 = Rc::new(FaultFsDriver::new(hio::current_driver()));
  fault_drv1.arm(FsFault::SyncDirOnCreateWal);
  let res1 = HioFsDurableLog::open(Rc::clone(&fault_drv1), dir1.clone()).await;
  assert!(matches!(res1, Err(DriverErr::Io(_))));
  let _ = fs::remove_dir_all(&dir1);

  // 2. Fail mid-write on WAL -> append fails and self-fences; reboot sees clean prior log.
  let dir2 = make_tmp_dir("fault_write_wal");
  let fault_drv2 = Rc::new(FaultFsDriver::new(hio::current_driver()));
  let mut log2 = HioFsDurableLog::open(Rc::clone(&fault_drv2), dir2.clone())
    .await
    .unwrap();
  log2.load().await.unwrap();
  log2
    .append_batch(&[PersistRecord::Seq { next_seq: 10 }])
    .await
    .unwrap();
  fault_drv2.arm(FsFault::WriteWal);
  let wr_err = log2
    .append_batch(&[PersistRecord::Seq { next_seq: 20 }])
    .await;
  assert!(matches!(wr_err, Err(DriverErr::Io(_))));
  assert!(log2.is_fenced());
  assert!(matches!(
    log2
      .append_batch(&[PersistRecord::Seq { next_seq: 30 }])
      .await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(log2);
  let mut reopened2 = FsDurableLog::open_current(dir2.clone()).await.unwrap();
  let recs2 = reopened2.load().await.unwrap();
  assert_eq!(recs2, vec![PersistRecord::Seq { next_seq: 10 }]);
  let _ = fs::remove_dir_all(&dir2);

  // 3. Fail WAL sync AFTER checkpoint rename -> self-fences WitnessDriver & never appends with old epoch.
  let dir3 = make_tmp_dir("fault_post_rename");
  let fault_drv3 = Rc::new(FaultFsDriver::new(hio::current_driver()));
  let log3 = HioFsDurableLog::open(Rc::clone(&fault_drv3), dir3.clone())
    .await
    .unwrap();
  let members = [NodeId(1)];
  let mut drv3 = WitnessDriver::open(cfg_for(NodeId(1), &members), log3, 0)
    .await
    .unwrap();
  let (_, out0) = drv3.propose(b"slot-0".to_vec()).await.unwrap();
  assert_eq!(out0.commits.len(), 1);
  assert_eq!(drv3.committed_slot(), Some(Slot(0)));

  fault_drv3.arm(FsFault::SyncWalAfterRename);
  let ckpt_err = drv3.compact_through(Slot(0), b"snap-0".to_vec()).await;
  assert!(matches!(ckpt_err, Err(DriverErr::Io(_))));
  assert!(drv3.is_fenced());
  assert!(drv3.log().is_fenced());
  // Failed instance must reject all subsequent proposals (never writes with old epoch 0).
  assert!(matches!(
    drv3.propose(b"after-fence".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(drv3);

  // Reopen from disk: checkpoint at epoch 1 is intact, old epoch 0 WAL frames are filtered out.
  let reopened_log3 = FsDurableLog::open_current(dir3.clone()).await.unwrap();
  let reopened_drv3 = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log3, 1)
    .await
    .unwrap();
  assert_eq!(reopened_drv3.replica().snap_through(), Some(Slot(0)));
  assert_eq!(reopened_drv3.committed_slot(), Some(Slot(0)));
  assert_eq!(reopened_drv3.log().epoch(), 1);
  let _ = fs::remove_dir_all(&dir3);

  // 4. Corrupt QPXW magic and CRC32 mismatch fail explicitly on load.
  let dir4 = make_tmp_dir("corrupt_frames");
  let wal4 = dir4.join("wal.log");
  fs::write(&wal4, b"BADM\x01\x00\x00\x00\x00\x00\x00\x00").unwrap();
  let mut bad_magic_log = FsDurableLog::open_current(dir4.clone()).await.unwrap();
  assert!(matches!(
    bad_magic_log.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  drop(bad_magic_log);

  let valid_frame =
    anydb_cluster_consensus::encode_frame(0, &[PersistRecord::Seq { next_seq: 7 }]).unwrap();
  let mut bad_crc = valid_frame.clone();
  let last = bad_crc.len() - 1;
  bad_crc[last] ^= 0xFF;
  fs::write(&wal4, &bad_crc).unwrap();
  let mut bad_crc_log = FsDurableLog::open_current(dir4.clone()).await.unwrap();
  assert!(matches!(
    bad_crc_log.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  let _ = fs::remove_dir_all(&dir4);
}

#[derive(Default, PartialEq, Eq, Debug)]
struct TestStateMachine {
  snap: Option<(u64, Vec<u8>)>,
  applied: BTreeMap<u64, Vec<u8>>,
}

impl TestStateMachine {
  fn apply_events(&mut self, events: Vec<ConsensusEvent>) {
    for ev in events {
      match ev {
        ConsensusEvent::Snapshot {
          through,
          state_byte,
        } => {
          self.snap = Some((through.0, state_byte));
          self.applied.retain(|&s, _| s > through.0);
        }
        ConsensusEvent::Commit(entry) => {
          let prev = self.applied.insert(entry.slot.0, entry.payload);
          assert!(
            prev.is_none(),
            "duplicate commit applied at slot {}",
            entry.slot.0
          );
        }
        ConsensusEvent::ConfigChanged { .. } | ConsensusEvent::ProposalDropped { .. } => {}
      }
    }
  }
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
  let mut net = SimNet {
    members: members.to_vec(),
    nodes,
    queue: VecDeque::new(),
    decided: BTreeMap::new(),
    max_committed: vec![0; 3],
  };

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

  // 3. Commit slot 5 after restart and verify it applies once without replaying 0..=4.
  net.nodes[0] = reopened_c2;
  let (_, out5) = net.nodes[0].propose(b"val-5".to_vec()).await.unwrap();
  net.record_out(0, out5).await;
  assert!(net.drive_until(6, 40).await);
  let mut sm_step5 = TestStateMachine::default();
  for s in 0..=5_u64 {
    if let Some(entry) = net.decided.get(&Slot(s)) {
      sm_step5.applied.insert(s, entry.1.clone());
    }
  }
  sm_c2
    .applied
    .insert(5, net.decided.get(&Slot(5)).unwrap().1.clone());
  assert_eq!(sm_c2.applied.get(&5), sm_step5.applied.get(&5));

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
        seq: 99,
      },
      payload: b"uncommitted-6".to_vec(),
    },
  );
  frontier_log
    .append_batch(&[
      PersistRecord::Register {
        slot: Slot(6),
        register: reg6,
      },
      PersistRecord::Decided {
        slot: Slot(7),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(1),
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

  // 1. Pending compaction at slot 4 rejects subsequent stale compact_through(2).
  let recs1 = n2.log().reboot().load().await.unwrap();
  let mut pending_rep =
    quepaxa_io::Replica::recover(cfg_for(NodeId(2), &members), &recs1, 0).unwrap();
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

  // 2. Persisted compaction at slot 4 rejects stale compact_through(2) without modifying checkpoint.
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

  // 3. Restart covers 0..=4 via Snapshot(4), then slot 5 commits and applies once.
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
  sm.apply_events(
    out5
      .commits
      .into_iter()
      .map(|c| {
        ConsensusEvent::Commit(anydb_spi_cluster::CommittedEntry {
          slot: SpiSlot(c.slot.0),
          key: anydb_spi_cluster::ValueKey {
            origin: anydb_spi_type::NodeId(c.key.origin.0),
            seq: c.key.seq,
          },
          payload: c.payload,
        })
      })
      .collect(),
  );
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
        sm.apply_events(
          out
            .commits
            .into_iter()
            .map(|c| {
              ConsensusEvent::Commit(anydb_spi_cluster::CommittedEntry {
                slot: SpiSlot(c.slot.0),
                key: anydb_spi_cluster::ValueKey {
                  origin: anydb_spi_type::NodeId(c.key.origin.0),
                  seq: c.key.seq,
                },
                payload: c.payload,
              })
            })
            .collect(),
        );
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

  // 4. Corrupt checkpoint with snap.through_slot(2) < meta.snap_through(4) is rejected on open.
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
