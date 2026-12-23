//! C01 crash-recovery, async `HioFsDurableLog` fault-injection, and safety tests.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  env, fs,
  future::Future,
  io::Error as StdIoError,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  ConsensusCfg, ConsensusErr, CrashPoint, CrashableMemLog, DriverErr, DurableLog, Envelope,
  FsDurableLog, HioFsDurableLog, PersistRecord, Slot, Snapshot, StepOut, ValueKey, WitnessDriver,
};
use hio::PlatDriver;
use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver, IoResult, OpenOpt,
  PathView, SyncMode,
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
            let recovered = WitnessDriver::open(
              cfg_for(members[idx], &members),
              rebooted_log,
              prev_tick + 1,
            )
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
      let recovered =
        WitnessDriver::open(cfg_for(members[v], &members), rebooted_log, prev_tick)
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
      let recovered = WitnessDriver::open(
        cfg_for(members[idx], &members),
        rebooted_log,
        prev_tick + 5,
      )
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

  let (snap, out) = net.nodes[0]
    .compact_through(snap_slot, b"final-snap".to_vec())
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum FsFault {
  SyncDirOnCreateWal,
  WriteWal,
  SyncWalAfterRename,
}

struct FaultFsDriver {
  inner: Rc<PlatDriver>,
  fault: RefCell<Option<FsFault>>,
  renamed_ckpt: Cell<bool>,
}

impl FaultFsDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      fault: RefCell::new(None),
      renamed_ckpt: Cell::new(false),
    }
  }

  fn arm(&self, fault: FsFault) {
    *self.fault.borrow_mut() = Some(fault);
  }
}

impl IoDriver for FaultFsDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  const CAP: hio_trait::Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> hio_trait::Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for FaultFsDriver {
  type File = <PlatDriver as FsDriver>::File;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    self.inner.file_open(path, opt)
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_read_at(file, buf, off)
  }

  async fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if *self.fault.borrow() == Some(FsFault::WriteWal) {
      *self.fault.borrow_mut() = None;
      return (
        Err(StdIoError::other("injected write error").into()),
        buf,
      );
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync<'a>(&'a self, file: &'a Self::File, mode: SyncMode) -> IoResult<()> {
    if *self.fault.borrow() == Some(FsFault::SyncWalAfterRename) && self.renamed_ckpt.get() {
      *self.fault.borrow_mut() = None;
      return Err(StdIoError::other("injected post-rename wal sync error").into());
    }
    self.inner.file_sync(file, mode).await
  }

  fn file_set_len<'a>(&'a self, file: &'a Self::File, len: u64) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_set_len(file, len)
  }

  fn file_alloc<'a>(&'a self, file: &'a Self::File, off: u64, len: u64) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_alloc(file, off, len)
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_advise(file, off, len, mode)
  }

  fn file_stat<'a>(&'a self, file: &'a Self::File) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    self.inner.file_stat(file)
  }

  fn file_close<'a>(&'a self, file: Self::File) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_close(file)
  }

  fn file_drop(&self, file: Self::File) {
    self.inner.file_drop(file);
  }

  fn fs_stat<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    self.inner.fs_stat(path)
  }

  fn fs_mkdir<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir(path)
  }

  fn fs_mkdir_all<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir_all(path)
  }

  fn fs_unlink<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_unlink(path)
  }

  fn fs_rmdir<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_rmdir(path)
  }

  async fn fs_rename<'a, 'b, 'c>(&'a self, src: PathView<'b>, dst: PathView<'c>) -> IoResult<()> {
    let res = self.inner.fs_rename(src, dst).await;
    if res.is_ok() {
      self.renamed_ckpt.set(true);
    }
    res
  }

  async fn fs_sync_dir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if *self.fault.borrow() == Some(FsFault::SyncDirOnCreateWal) {
      *self.fault.borrow_mut() = None;
      return Err(StdIoError::other("injected sync_dir error").into());
    }
    self.inner.fs_sync_dir(path).await
  }

  fn fs_read_dir<'a, 'b>(&'a self, path: PathView<'b>) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    self.inner.fs_read_dir(path)
  }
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
  log2.append_batch(&[PersistRecord::Seq { next_seq: 10 }]).await.unwrap();
  fault_drv2.arm(FsFault::WriteWal);
  let wr_err = log2
    .append_batch(&[PersistRecord::Seq { next_seq: 20 }])
    .await;
  assert!(matches!(wr_err, Err(DriverErr::Io(_))));
  assert!(log2.is_fenced());
  assert!(matches!(
    log2.append_batch(&[PersistRecord::Seq { next_seq: 30 }]).await,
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

  let valid_frame = anydb_cluster_consensus::encode_frame(0, &[PersistRecord::Seq { next_seq: 7 }])
    .unwrap();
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
