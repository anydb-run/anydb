//! C01 crash-recovery and safety tests for `anydb_cluster_consensus` (5 & 9 nodes).

use std::{
  cell::Cell,
  collections::{BTreeMap, VecDeque},
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  ConsensusCfg, ConsensusErr, CrashPoint, CrashableMemLog, DriverErr, DurableLog, Envelope,
  FsDurableLog, PersistRecord, Slot, Snapshot, StepOut, ValueKey, WitnessDriver,
};
use memento_hash::NodeId;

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
  fn record_out(&mut self, node_idx: usize, out: StepOut) {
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
        && let Ok(snap_out) = self.nodes[node_idx].install_snapshot(snap)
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

  fn drive_until(
    &mut self,
    target_commits: u64,
    max_rounds: usize,
  ) -> bool {
    for _ in 0..max_rounds {
      let mut drained = 0usize;
      while let Some(env) = self.queue.pop_front() {
        let idx = self.node_idx(env.to);
        if let Ok(out) = self.nodes[idx].deliver(env) {
          self.record_out(idx, out);
        }
        drained += 1;
        if drained >= 256 {
          break;
        }
      }
      if self.nodes.iter().all(|n| n.next_commit_slot().0 >= target_commits) {
        return true;
      }
      for idx in 0..self.nodes.len() {
        if let Ok(out) = self.nodes[idx].tick() {
          self.record_out(idx, out);
        }
      }
    }
    self.nodes.iter().all(|n| n.next_commit_slot().0 >= target_commits)
  }
}

fn run_crash_scenario(node_cnt: usize) {
  let members: Vec<NodeId> = (1..=node_cnt as u64).map(NodeId).collect();
  let mut nodes = Vec::with_capacity(node_cnt);
  for &id in &members {
    let log = CrashableMemLog::new();
    nodes.push(WitnessDriver::open(cfg_for(id, &members), log, 0).unwrap());
  }
  let mut net = SimNet {
    members: members.clone(),
    nodes,
    queue: VecDeque::new(),
    decided: BTreeMap::new(),
    max_committed: vec![0; node_cnt],
  };

  // Propose 6 slots across different nodes with competing proposals.
  for slot_idx in 0..6u64 {
    let leader = (slot_idx as usize) % node_cnt;
    let out = net.nodes[leader]
      .propose(format!("cmd-{slot_idx}").into_bytes())
      .unwrap();
    net.record_out(leader, out);
    if slot_idx % 2 == 0 {
      let rival = (leader + 1) % node_cnt;
      let rival_out = net.nodes[rival]
        .propose(format!("rival-{slot_idx}").into_bytes())
        .unwrap();
      net.record_out(rival, rival_out);
    }
    assert!(
      net.drive_until(net.decided.len() as u64, 40),
      "failed to converge after proposing slot {slot_idx}"
    );
  }
  let baseline_commits = net.decided.len() as u64;
  assert!(baseline_commits >= 6);

  // Inject every WAL crash point during replies on minority nodes and verify safety + monotonicity.
  let wal_points = [
    CrashPoint::BeforeWalWrite,
    CrashPoint::TornWalTail,
    CrashPoint::AfterWalSyncBeforeReply,
  ];
  let minority = (node_cnt - 1) / 2;
  for (round, &pt) in wal_points.iter().enumerate() {
    let target = baseline_commits + (round as u64) + 1;
    // Arm crash on a minority of followers.
    let victims: Vec<usize> = (1..=minority.min(node_cnt - 1)).collect();
    for &v in &victims {
      net.nodes[v].log_mut().arm_crash(pt);
    }
    let proposer = 0;
    let prop_out = net.nodes[proposer]
      .propose(format!("wal-crash-{round}").into_bytes())
      .unwrap();
    net.record_out(proposer, prop_out);

    // Deliver one wave so victims hit their armed crash points, then reboot each victim.
    let wave_len = net.queue.len();
    for _ in 0..wave_len {
      if let Some(env) = net.queue.pop_front() {
        let idx = net.node_idx(env.to);
        match net.nodes[idx].deliver(env) {
          Ok(out) => net.record_out(idx, out),
          Err(DriverErr::Io(_)) => {
            // Simulate power loss & reboot with explicit monotonic clock recovery.
            let prev_tick = net.nodes[idx].tick_now();
            let prev_committed = net.max_committed[idx];
            let rebooted_log = net.nodes[idx].log().reboot();
            let recovered =
              WitnessDriver::open(cfg_for(members[idx], &members), rebooted_log, prev_tick + 1)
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
    // Reboot any victim whose crash wasn't triggered yet so the cluster finishes cleanly.
    for &v in &victims {
      let prev_tick = net.nodes[v].tick_now();
      let prev_committed = net.max_committed[v];
      let rebooted_log = net.nodes[v].log().reboot();
      let recovered =
        WitnessDriver::open(cfg_for(members[v], &members), rebooted_log, prev_tick).unwrap();
      assert_eq!(recovered.member_li(), members.as_slice());
      assert!(recovered.next_commit_slot().0 >= prev_committed);
      net.nodes[v] = recovered;
    }
    assert!(
      net.drive_until(target, 80),
      "failed to commit through {target} after WAL crash point {pt:?} ({node_cnt} nodes)"
    );
  }

  // Test snapshot switch crash points on every node followed by full recovery + catch-up.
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
      let res = net.nodes[idx].compact_through(snap_slot, format!("snap-{idx}").into_bytes());
      assert!(matches!(res, Err(DriverErr::Io(_))));
      let rebooted_log = net.nodes[idx].log().reboot();
      let recovered =
        WitnessDriver::open(cfg_for(members[idx], &members), rebooted_log, prev_tick + 5).unwrap();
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

  // Final clean compaction on node 0 and one more committed slot to confirm healthy quorum.
  let (snap, out) = net.nodes[0]
    .compact_through(snap_slot, b"final-snap".to_vec())
    .unwrap();
  net.record_out(0, out);
  assert_eq!(net.nodes[0].log().wal_len(), 0);
  assert!(snap.verify());

  let final_target = net.nodes[0].next_commit_slot().0 + 1;
  let prop_out = net.nodes[0].propose(b"after-snap".to_vec()).unwrap();
  net.record_out(0, prop_out);
  assert!(
    net.drive_until(final_target, 80),
    "cluster failed to advance after snapshot compaction ({node_cnt} nodes)"
  );
}

#[test]
fn power_loss_at_every_reply_and_snapshot_switch_5_nodes() {
  run_crash_scenario(5);
}

#[test]
fn power_loss_at_every_reply_and_snapshot_switch_9_nodes() {
  run_crash_scenario(9);
}

#[test]
fn fs_durable_log_recovery_snapshot_truncation_and_torn_tail() {
  let dir = make_tmp_dir("fs_recovery");
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log1 = FsDurableLog::open(dir.clone()).unwrap();
  let wal_path = log1.wal_path();
  let ckpt_path = log1.checkpoint_path();

  let n1 = WitnessDriver::open(cfg_for(NodeId(1), &members), log1, 0).unwrap();
  let n2 = WitnessDriver::open(cfg_for(NodeId(2), &members), CrashableMemLog::new(), 0).unwrap();
  let n3 = WitnessDriver::open(cfg_for(NodeId(3), &members), CrashableMemLog::new(), 0).unwrap();

  let mut queue: VecDeque<Envelope> = VecDeque::new();
  let mut others = [n2, n3];
  let mut n1 = n1;

  for slot_idx in 0..6u64 {
    let out = n1.propose(format!("fs-{slot_idx}").into_bytes()).unwrap();
    queue.extend(out.outbound);
    for _ in 0..40 {
      while let Some(env) = queue.pop_front() {
        let out = match env.to.0 {
          1 => n1.deliver(env).unwrap(),
          2 => others[0].deliver(env).unwrap(),
          _ => others[1].deliver(env).unwrap(),
        };
        queue.extend(out.outbound);
      }
      if n1.next_commit_slot().0 > slot_idx {
        break;
      }
      queue.extend(n1.tick().unwrap().outbound);
      queue.extend(others[0].tick().unwrap().outbound);
      queue.extend(others[1].tick().unwrap().outbound);
    }
    assert!(n1.next_commit_slot().0 > slot_idx);
  }

  let (snap, _) = n1.compact_through(Slot(3), b"state-through-3".to_vec()).unwrap();
  assert!(ckpt_path.exists());
  assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);
  let committed_before = n1.next_commit_slot();
  let tick_before = n1.tick_now();
  drop(n1);

  // Append a torn partial WAL frame tail simulating power loss mid-write.
  fs::write(&wal_path, b"QPXW\x01\x00\x00\x00").unwrap();
  let reopened_log = FsDurableLog::open(dir.clone()).unwrap();
  let reopened = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log, tick_before + 10)
    .unwrap();
  assert_eq!(reopened.member_li(), &members);
  assert_eq!(reopened.tick_now(), tick_before + 10);
  assert!(reopened.next_commit_slot() >= committed_before);
  assert_eq!(reopened.replica().snap_through(), Some(Slot(3)));
  assert_eq!(reopened.last_snapshot(), Some(&snap));
  assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn corrupt_snapshot_and_member_mismatch_rejected() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut driver = WitnessDriver::open(cfg_for(NodeId(1), &members), log, 5).unwrap();

  let mut bad_snap = Snapshot::new(Slot(0), b"good".to_vec());
  bad_snap.state_byte[0] ^= 0xFF;
  assert!(!bad_snap.verify());
  assert!(matches!(
    driver.install_snapshot(bad_snap.clone()),
    Err(DriverErr::CorruptSnapshot)
  ));
  assert!(matches!(
    driver
      .log_mut()
      .replace_checkpoint(&[PersistRecord::Snapshot(bad_snap)]),
    Err(DriverErr::CorruptSnapshot)
  ));
  assert!(!driver.log().has_checkpoint());
  assert_eq!(driver.next_commit_slot(), Slot(0));

  // Write a valid checkpoint meta for members [1, 2, 3], then try reopening with [1, 2, 4].
  let meta = driver.replica().export_checkpoint(None);
  driver.log_mut().replace_checkpoint(&meta).unwrap();
  let wrong_members = [NodeId(1), NodeId(2), NodeId(4)];
  let res = WitnessDriver::open(
    cfg_for(NodeId(1), &wrong_members),
    driver.log().reboot(),
    10,
  );
  assert!(matches!(
    res,
    Err(DriverErr::Consensus(ConsensusErr::MemberMismatch))
  ));
}
