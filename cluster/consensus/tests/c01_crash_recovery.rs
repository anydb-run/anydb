//! C01 crash-recovery, async `HioFsDurableLog` fault-injection, and Drop-cancellation fences.

#[path = "support/sim_net.rs"]
mod sim_net;
mod support;

use std::{collections::VecDeque, fs, rc::Rc};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, HioFsDurableLog, WitnessDriver, encode_wal_frame,
};
use anydb_mock_cluster::{CrashPoint, CrashableMemLog};
use hio::{select, spawn_local};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Envelope, PersistRecord, Slot, Snapshot};
use sim_net::{SimNet, cfg_for};
use support::{FaultFsDriver, make_tmp_dir};

/// Encodes a WAL frame carrying the default unbound zero identity at chain root.
fn encode_frame(epoch: u64, records: &[PersistRecord]) -> Result<Vec<u8>, DriverErr> {
  encode_wal_frame(
    FrameSpec {
      epoch,
      ..FrameSpec::default()
    },
    records,
  )
  .map(|(bytes, _)| bytes)
}

struct CrashScenarioOutcome {
  node_cnt: usize,
  final_snap_slot: Slot,
  final_next_commit: Slot,
  decided_cnt: usize,
  wal_len: usize,
  post_snap_commits: usize,
}

async fn run_crash_scenario(node_cnt: usize) -> CrashScenarioOutcome {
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
  let mut net = SimNet::new(members.clone(), nodes);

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
  let wal_len = net.nodes[0].log().wal_len();
  assert_eq!(wal_len, 0);
  assert!(snap.verify());

  let final_target = net.nodes[0].next_commit_slot().0 + 1;
  let (_, prop_out) = net.nodes[0].propose(b"after-snap".to_vec()).await.unwrap();
  net.record_out(0, prop_out).await;
  assert!(
    net.drive_until(final_target, 80).await,
    "cluster failed to advance after snapshot compaction ({node_cnt} nodes)"
  );
  let post_snap_commits = net.take_node0_commits().len();
  assert!(post_snap_commits > 0);
  CrashScenarioOutcome {
    node_cnt,
    final_snap_slot,
    final_next_commit: net.nodes[0].next_commit_slot(),
    decided_cnt: net.decided.len(),
    wal_len,
    post_snap_commits,
  }
}

#[hio::test]
async fn power_loss_at_every_reply_and_snapshot_switch_5_nodes() {
  let out = run_crash_scenario(5).await;
  assert_eq!(out.node_cnt, 5);
  assert_eq!(out.wal_len, 0);
  assert!(out.final_next_commit.0 > out.final_snap_slot.0);
  assert!(out.decided_cnt >= 10);
  assert!(out.post_snap_commits >= 1);
}

#[hio::test]
async fn power_loss_at_every_reply_and_snapshot_switch_9_nodes() {
  let out = run_crash_scenario(9).await;
  assert_eq!(out.node_cnt, 9);
  assert_eq!(out.wal_len, 0);
  assert!(out.final_next_commit.0 > out.final_snap_slot.0);
  assert!(out.decided_cnt >= 10);
  assert!(out.post_snap_commits >= 1);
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

  fs::write(&wal_path, b"QPXW\x04\x00\x00\xa0").unwrap();
  let mut truncate_check = FsDurableLog::open_current(dir.clone()).await.unwrap();
  truncate_check.load().await.unwrap();
  truncate_check.close().await.unwrap();
  assert_eq!(fs::metadata(&wal_path).unwrap().len(), 0);
  let reopened_log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let reopened = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log, tick_before + 10)
    .await
    .unwrap();
  assert_eq!(reopened.member_li(), &members);
  assert_eq!(reopened.tick_now(), tick_before + 10);
  assert!(reopened.next_commit_slot() >= committed_before);
  assert_eq!(reopened.replica().snap_through(), Some(Slot(3)));
  assert_eq!(reopened.last_snapshot(), Some(&snap));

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
  let dir1 = make_tmp_dir("fault_sync_dir");
  let fault_drv1 = Rc::new(FaultFsDriver::new(hio::current_driver()));
  fault_drv1.update(|h| h.fail_sync_dir = true);
  let res1 = HioFsDurableLog::open(Rc::clone(&fault_drv1), dir1.clone()).await;
  assert!(matches!(res1, Err(DriverErr::Io(_))));
  let _ = fs::remove_dir_all(&dir1);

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
  fault_drv2.update(|h| h.fail_write = true);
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

  fault_drv3.update(|h| h.fail_sync_after_rename = true);
  let ckpt_err = drv3.compact_through(Slot(0), b"snap-0".to_vec()).await;
  assert!(matches!(ckpt_err, Err(DriverErr::Io(_))));
  assert!(drv3.is_fenced());
  assert!(drv3.log().is_fenced());
  assert!(!fault_drv3.hook.borrow().fail_sync_after_rename);
  assert!(matches!(
    drv3.propose(b"after-fence".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(drv3);

  let reopened_log3 = FsDurableLog::open_current(dir3.clone()).await.unwrap();
  let reopened_drv3 = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log3, 1)
    .await
    .unwrap();
  assert_eq!(reopened_drv3.replica().snap_through(), Some(Slot(0)));
  assert_eq!(reopened_drv3.committed_slot(), Some(Slot(0)));
  assert_eq!(reopened_drv3.log().epoch(), 1);
  let _ = fs::remove_dir_all(&dir3);

  let dir4 = make_tmp_dir("corrupt_frames");
  let wal4 = dir4.join("wal.log");
  fs::write(&wal4, b"BADM\x01\x00\x00\x00\x00\x00\x00\x00").unwrap();
  let mut bad_magic_log = FsDurableLog::open_current(dir4.clone()).await.unwrap();
  assert!(matches!(
    bad_magic_log.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  drop(bad_magic_log);

  let valid_frame = encode_frame(0, &[PersistRecord::Seq { next_seq: 7 }]).unwrap();
  let mut bad_crc = valid_frame;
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

#[hio::test]
async fn cs2_01_replace_checkpoint_drop_after_rename_fences_log_and_driver() {
  let dir = make_tmp_dir("cs2_01_drop_rename");
  let fault = Rc::new(FaultFsDriver::new(hio::current_driver()));
  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let members = [NodeId(1)];
  let mut drv = WitnessDriver::open(cfg_for(NodeId(1), &members), log, 0)
    .await
    .unwrap();
  let (_, out0) = drv.propose(b"slot-0".to_vec()).await.unwrap();
  assert_eq!(out0.commits.len(), 1);

  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let cancel = Rc::new(Notify::new());
  fault.update(|h| h.pause_sync = Some((true, Rc::clone(&entered), Rc::clone(&release))));

  let cancel_task = Rc::clone(&cancel);
  let job = spawn_local(async move {
    let _ = select(
      drv.compact_through(Slot(0), b"snap-drop".to_vec()),
      cancel_task.notified(),
    )
    .await;
    drv
  });

  entered.notified().await;
  cancel.notify_one();
  let mut drv = job.await.unwrap();
  release.notify_one();

  assert!(drv.is_fenced(), "driver Drop fence must engage on cancel");
  assert!(
    drv.log().is_fenced(),
    "log Drop fence must engage on cancel"
  );
  assert_eq!(drv.log().epoch(), 0, "in-memory epoch must not advance");
  assert!(matches!(
    drv.propose(b"after-drop".to_vec()).await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(drv);

  let reopened_log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let reopened = WitnessDriver::open(cfg_for(NodeId(1), &members), reopened_log, 1)
    .await
    .unwrap();
  assert_eq!(reopened.log().epoch(), 1);
  assert_eq!(reopened.replica().snap_through(), Some(Slot(0)));
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn cs2_01_append_batch_drop_before_sync_and_unloaded_append_guard() {
  let dir = make_tmp_dir("cs2_01_drop_wal");
  let fault = Rc::new(FaultFsDriver::new(hio::current_driver()));
  let mut log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let unloaded_res = log
    .append_batch(&[PersistRecord::Seq { next_seq: 1 }])
    .await;
  assert!(matches!(unloaded_res, Err(DriverErr::InvalidState(_))));

  assert_eq!(log.load().await.unwrap(), Vec::new());
  log
    .append_batch(&[PersistRecord::Seq { next_seq: 5 }])
    .await
    .unwrap();

  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let cancel = Rc::new(Notify::new());
  fault.update(|h| h.pause_sync = Some((false, Rc::clone(&entered), Rc::clone(&release))));

  let cancel_task = Rc::clone(&cancel);
  let job = spawn_local(async move {
    let _ = select(
      log.append_batch(&[PersistRecord::Seq { next_seq: 99 }]),
      cancel_task.notified(),
    )
    .await;
    log
  });

  entered.notified().await;
  cancel.notify_one();
  let mut log = job.await.unwrap();
  release.notify_one();

  assert!(log.is_fenced());
  assert!(matches!(
    log
      .append_batch(&[PersistRecord::Seq { next_seq: 100 }])
      .await,
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  drop(log);

  let mut reopened = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let recs = reopened.load().await.unwrap();
  assert!(recs.contains(&PersistRecord::Seq { next_seq: 5 }));
  let _ = fs::remove_dir_all(&dir);
}
