//! Regression tests for consensus error-surfacing paths:
//! 1. `prune_snapshots` errors increment `WitnessNetStats::snap_prune_err`.
//! 2. Tick loop halts cleanly when the replica transitions to `Fenced`.
//! 3. `FsSnapSpoolReader::finish` and `replace_checkpoint_spooled` count `file_close` errors cleanly.
//! 4. `WitnessLeaseHost::maybe_compact` aborts on transient drain errors and records
//!    `compact_through` failures and timeouts in host diagnostics.
//! 5. `WitnessServer::Set` drains and shuts down cleanly with active peers.

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;
mod support;

use std::{
  cell::{Cell, RefCell},
  fs,
  future::Future,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, DurableLog, HioFsDurableLog, SnapPayloadStore, SnapSpoolReader,
  SnapSpoolStore, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, encode_cmd,
    host::{TAG_LEASE, WireJointSnapshot, WitnessLeaseHost},
    rpc::WireLeaseErr,
  },
};
use anydb_mock_cluster::{CrashPoint, CrashableMemLog, MemSnapReader, MemSnapSpoolStore};
use fixture::{new_mock_runtime, start_single_witness};
use hio::{
  PlatDriver, current_driver, current_net_core,
  time::{sleep, timeout},
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode};
use hio_sync::AbortSource;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver,
  IoError, IoResult, OpenOpt, PathView, SyncMode,
};
use memento_hash::NodeId;
use noop_sink::NoopTopoSink;
use quepaxa_io::{ConsensusCfg, ConsensusErr, PersistRecord, Slot};
use support::{FaultFsDriver, make_tmp_dir};

#[derive(Clone)]
struct FailPruneSnapStore(CrashableMemLog);

impl SnapPayloadStore for FailPruneSnapStore {
  type Reader = MemSnapReader;

  async fn open_reader(&self, epoch: u64) -> DriverResult<Self::Reader> {
    self.0.snap_store().open_reader(epoch).await
  }

  async fn prune_snapshots(
    &self,
    _keep_epoch: Option<u64>,
    _pinned_epochs: &[u64],
  ) -> DriverResult<()> {
    Err(DriverErr::Io("injected prune_snapshots failure".into()))
  }
}

#[derive(Clone)]
struct FailPruneLog(CrashableMemLog);

impl DurableLog for FailPruneLog {
  type Spool = MemSnapSpoolStore;
  type SnapStore = FailPruneSnapStore;

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    self.0.load().await
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self.0.append_batch(records).await
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self.0.replace_checkpoint(records).await
  }

  async fn replace_checkpoint_spooled(
    &mut self,
    records: &[PersistRecord],
    reader: <Self::Spool as SnapSpoolStore>::Reader,
    cleanup_errs: &Cell<u64>,
  ) -> DriverResult<()> {
    self
      .0
      .replace_checkpoint_spooled(records, reader, cleanup_errs)
      .await
  }

  fn snap_spool(&self) -> Self::Spool {
    MemSnapSpoolStore
  }

  fn snap_store(&self) -> Self::SnapStore {
    FailPruneSnapStore(self.0.clone())
  }

  fn epoch(&self) -> u64 {
    self.0.epoch()
  }

  fn identity(&self) -> WalIdentity {
    self.0.identity()
  }
}

struct CloseFailFsDriver {
  inner: Rc<PlatDriver>,
  fail_close: Cell<bool>,
  fail_unlink: Cell<bool>,
}

impl CloseFailFsDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      fail_close: Cell::new(false),
      fail_unlink: Cell::new(false),
    }
  }
}

impl IoDriver for CloseFailFsDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;
  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle()
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for CloseFailFsDriver {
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

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_write_at(file, buf, off)
  }

  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_sync(file, mode)
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_set_len(file, len)
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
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

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    self.inner.file_stat(file)
  }

  async fn file_close(&self, file: Self::File) -> IoResult<()> {
    if self.fail_close.get() {
      self.inner.file_drop(file);
      return Err(IoError::new(ErrorKind::Other));
    }
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: Self::File) {
    self.inner.file_drop(file);
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    self.inner.fs_stat(path)
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir(path)
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir_all(path)
  }

  async fn fs_unlink<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if self.fail_unlink.get() {
      return Err(IoError::new(ErrorKind::PermissionDenied));
    }
    self.inner.fs_unlink(path).await
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_rmdir(path)
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    self.inner.fs_rename(src, dst)
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_sync_dir(path)
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    self.inner.fs_read_dir(path)
  }
}

fn solo_cfg(id: NodeId) -> ConsensusCfg {
  ConsensusCfg {
    self_id: id,
    member_li: vec![id],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

fn cluster_cfg(id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  }
}

async fn propose_and_commit_batch<F: FsDriver + 'static>(
  leader: &WitnessNode<PlatDriver, HioFsDurableLog<F>>,
  quorum_peer: &WitnessNode<PlatDriver, HioFsDurableLog<F>>,
  payload: &[u8],
  count: u64,
  start_slot: u64,
) {
  let dl = Instant::now() + Duration::from_secs(10);
  for offset in 0..count {
    leader.propose(payload.to_vec()).await.unwrap();
    if offset % 16 == 15 || offset + 1 == count {
      let target = Slot(start_slot + offset);
      while leader.committed_slot() < Some(target) || quorum_peer.committed_slot() < Some(target) {
        assert!(Instant::now() < dl, "commit timed out at {target:?}");
        sleep(Duration::from_millis(5)).await;
      }
    }
  }
}

fn start_fs_cluster_node<F: FsDriver + 'static>(
  drv: WitnessDriver<HioFsDurableLog<F>>,
  net_cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, HioFsDurableLog<F>> {
  let route = DcidRoute::new(0, (drv.replica().self_id().0 & 0xFF) as u8);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  WitnessNode::<PlatDriver, HioFsDurableLog<F>>::start(
    drv,
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(net_cfg.connect_timeout),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(net_cfg.connect_timeout),
    )
    .unwrap(),
    net_cfg,
  )
  .unwrap()
}

#[hio::test]
async fn prune_snapshots_error_is_counted_in_stats() {
  let log = FailPruneLog(CrashableMemLog::new());
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let route = DcidRoute::new(0, 1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let node = WitnessNode::start(
    drv,
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    WitnessNetCfg::default(),
  )
  .unwrap();

  node.propose(b"slot-0".to_vec()).await.unwrap();
  node
    .compact_through(Slot(0), b"snap-0".to_vec())
    .await
    .unwrap();
  sleep(Duration::from_millis(30)).await;
  assert!(
    node.stats().snap_prune_err >= 1,
    "expected snap_prune_err >= 1, got {}",
    node.stats().snap_prune_err
  );
  node.shutdown().await;
}

#[hio::test]
async fn fenced_node_halts_tick_loop_without_spinning() {
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), CrashableMemLog::new(), 1)
    .await
    .unwrap();
  let route = DcidRoute::new(0, 1);
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(5),
    ..WitnessNetCfg::default()
  };
  let node = WitnessNode::start(
    drv,
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      addr,
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    cfg,
  )
  .unwrap();

  node.fence();
  assert!(matches!(
    node.tick_once(),
    Err(DriverErr::Consensus(ConsensusErr::Fenced))
  ));
  let tick_before = node.tick_now();
  sleep(Duration::from_millis(40)).await;
  assert_eq!(node.tick_now(), tick_before);
  node.shutdown().await;
}

#[hio::test]
async fn spool_reader_finish_and_replace_count_close_errors() {
  let dir = make_tmp_dir("regress_spool_close");
  let drv = Rc::new(CloseFailFsDriver::new(current_driver()));
  let mut log = HioFsDurableLog::open(Rc::clone(&drv), dir.clone())
    .await
    .unwrap();
  assert!(log.load().await.unwrap().is_empty());

  let spool = log.snap_spool();
  let mut file = spool.create_spool(16).await.unwrap();
  spool
    .write_chunk(&mut file, vec![0x33_u8; 16])
    .await
    .unwrap();
  let reader = spool.open_reader(file).unwrap();

  drv.fail_close.set(true);
  drv.fail_unlink.set(true);
  let errs = Cell::new(0_u64);
  let finish_res = reader.finish(&errs).await;
  assert!(matches!(finish_res, Err(DriverErr::Io(_))));
  assert_eq!(errs.get(), 2, "must count both close and unlink failures");

  // Early-error path in replace_checkpoint_spooled must record close failure without double-counting.
  drv.fail_unlink.set(false);
  let mut file2 = spool.create_spool(16).await.unwrap();
  spool
    .write_chunk(&mut file2, vec![0x44_u8; 16])
    .await
    .unwrap();
  let reader2 = spool.open_reader(file2).unwrap();
  let errs2 = Cell::new(0_u64);
  let bad_meta = PersistRecord::Seq { next_seq: 1 };
  let rep_res = log
    .replace_checkpoint_spooled(&[bad_meta], reader2, &errs2)
    .await;
  assert!(matches!(rep_res, Err(DriverErr::InvalidState(_))));
  assert_eq!(errs2.get(), 1, "must record close error exactly once");

  drv.fail_close.set(false);
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn maybe_compact_aborts_on_transient_drain_err_and_recovers() {
  let dirs = [
    make_tmp_dir("regress_compact_n1"),
    make_tmp_dir("regress_compact_n2"),
    make_tmp_dir("regress_compact_n3"),
  ];
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let net_cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(400),
    connect_timeout: Duration::from_millis(400),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout: Duration::from_secs(10),
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes: 32 * 1024,
    max_snap_total_bytes: 2 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let fault2 = Rc::new(FaultFsDriver::new(current_driver()));
  let n1 = start_fs_cluster_node(
    WitnessDriver::open(
      cluster_cfg(NodeId(1), &members),
      HioFsDurableLog::open(
        Rc::new(FaultFsDriver::new(current_driver())),
        dirs[0].clone(),
      )
      .await
      .unwrap(),
      0,
    )
    .await
    .unwrap(),
    net_cfg.clone(),
  );
  let n2 = Rc::new(start_fs_cluster_node(
    WitnessDriver::open(
      cluster_cfg(NodeId(2), &members),
      HioFsDurableLog::open(Rc::clone(&fault2), dirs[1].clone())
        .await
        .unwrap(),
      0,
    )
    .await
    .unwrap(),
    net_cfg.clone(),
  ));
  let n3 = start_fs_cluster_node(
    WitnessDriver::open(
      cluster_cfg(NodeId(3), &members),
      HioFsDurableLog::open(
        Rc::new(FaultFsDriver::new(current_driver())),
        dirs[2].clone(),
      )
      .await
      .unwrap(),
      0,
    )
    .await
    .unwrap(),
    net_cfg,
  );
  let peers = [&n1, n2.as_ref(), &n3];
  for (i, a) in peers.iter().enumerate() {
    for (j, b) in peers.iter().enumerate() {
      if i != j {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  // Commit 64 barrier slots and drain them into `host2` so `compact_target_slot` is ready.
  let mut barrier = vec![TAG_LEASE];
  barrier.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
  propose_and_commit_batch(&n1, &n3, &barrier, 64, 0).await;
  let dl0 = Instant::now() + Duration::from_secs(5);
  while n2.committed_slot() < Some(Slot(63)) {
    assert!(Instant::now() < dl0, "initial 64 slots timed out");
    sleep(Duration::from_millis(10)).await;
  }
  let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
    Rc::clone(&n2),
    NoopTopoSink,
  )));
  WitnessLeaseHost::drain_events_async(&host2).await;

  // Isolate n2, commit slot 64 on n1+n3, and install a 128 KiB external snapshot.
  n1.set_peer_blocked(NodeId(2), true);
  n3.set_peer_blocked(NodeId(2), true);
  n2.set_peer_blocked(NodeId(1), true);
  n2.set_peer_blocked(NodeId(3), true);
  n1.propose(barrier.clone()).await.unwrap();
  let dl1 = Instant::now() + Duration::from_secs(5);
  while n1.committed_slot() < Some(Slot(64)) || n3.committed_slot() < Some(Slot(64)) {
    assert!(Instant::now() < dl1, "slot 64 timed out");
    sleep(Duration::from_millis(10)).await;
  }
  let lease_bytes = LeaseStateMachine::new().try_export_snapshot().unwrap();
  // Use incompressible pattern so `icode::encode` stays > `max_snap_queue_bytes` (`32 KiB`).
  let topo_bytes: Vec<u8> = (0usize..128 * 1024)
    .map(|i| ((i.wrapping_mul(73) ^ (i >> 7).wrapping_mul(37)) & 0xFF) as u8)
    .collect();
  let joint = icode::encode(&WireJointSnapshot {
    lease_bytes: lease_bytes.as_slice(),
    topo_bytes: topo_bytes.as_slice(),
  });
  assert!(
    joint.len() > 32 * 1024,
    "encoded joint snapshot ({} B) must exceed inline budget to force spooling",
    joint.len()
  );
  n1.compact_through(Slot(64), joint.clone()).await.unwrap();
  n3.compact_through(Slot(64), joint).await.unwrap();

  // Reconnect n2 so `ExternalSnapshot(Slot(64))` is queued while `host2` still sees slot 63.
  n1.set_peer_blocked(NodeId(2), false);
  n3.set_peer_blocked(NodeId(2), false);
  n2.set_peer_blocked(NodeId(1), false);
  n2.set_peer_blocked(NodeId(3), false);
  let dl_snap = Instant::now() + Duration::from_secs(8);
  while n2
    .last_snapshot_meta()
    .is_none_or(|m| m.through_slot < Slot(64))
  {
    assert!(Instant::now() < dl_snap, "n2 external snapshot timed out");
    sleep(Duration::from_millis(10)).await;
  }

  let abort = AbortSource::new();
  let tok = abort.token();
  let topo_called = Rc::new(Cell::new(false));
  let topo_flag = Rc::clone(&topo_called);

  // Trigger `maybe_compact` while `fail_read = true`: must abort before `get_topo_snap` / `compact_through`.
  fault2.update(|h| h.fail_read = true);
  WitnessLeaseHost::maybe_compact(&host2, &tok, true, move || {
    topo_flag.set(true);
    Vec::new()
  });
  timeout(
    Duration::from_secs(15),
    WitnessLeaseHost::wait_compact_idle(&host2),
  )
  .await
  .expect("transient drain abort timed out");
  assert!(!topo_called.get());
  assert_eq!(host2.borrow().host_stats().transient_drain_errs, 1);
  assert_eq!(host2.borrow().host_stats().compact_errs, 1);
  assert!(matches!(
    host2.borrow().last_transient_drain_err(),
    Some(WireLeaseErr::Io(_))
  ));
  assert!(matches!(
    host2.borrow().last_compact_err(),
    Some(WireLeaseErr::Io(_))
  ));
  assert!(!n2.is_fenced());
  assert_eq!(n2.last_snapshot_meta().unwrap().through_slot, Slot(64));

  // Clear fault, recover drain, advance 64 slots, and confirm subsequent `maybe_compact` succeeds.
  fault2.update(|h| h.fail_read = false);
  WitnessLeaseHost::drain_events_async(&host2).await;
  propose_and_commit_batch(&n1, &n3, &barrier, 64, 65).await;
  let dl2 = Instant::now() + Duration::from_secs(5);
  while n2.committed_slot() < Some(Slot(128)) {
    assert!(Instant::now() < dl2, "slot 128 timed out");
    sleep(Duration::from_millis(10)).await;
  }
  WitnessLeaseHost::drain_events_async(&host2).await;
  let topo_flag2 = Rc::clone(&topo_called);
  WitnessLeaseHost::maybe_compact(&host2, &tok, true, move || {
    topo_flag2.set(true);
    Vec::new()
  });
  timeout(
    Duration::from_secs(15),
    WitnessLeaseHost::wait_compact_idle(&host2),
  )
  .await
  .expect("recovered compaction timed out");
  assert!(
    n2.last_snapshot_meta()
      .is_some_and(|m| m.through_slot >= Slot(128))
  );
  assert!(topo_called.get());
  assert_eq!(host2.borrow().host_stats().compact_errs, 1);

  drop(host2);
  n1.shutdown().await;
  Rc::try_unwrap(n2).ok().unwrap().shutdown().await;
  n3.shutdown().await;
  for d in dirs {
    let _ = fs::remove_dir_all(&d);
  }
}

#[test]
fn maybe_compact_records_failure_and_timeout_in_host_stats() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));

    // 1. Injected checkpoint crash during compact_through surfaces compact_errs.
    let log_fail = CrashableMemLog::new();
    let w_fail = start_single_witness(log_fail.clone(), core.clone()).await;
    let host_fail = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w_fail),
      NoopTopoSink,
    )));
    let mut barrier = vec![TAG_LEASE];
    barrier.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
    for _ in 0..64 {
      w_fail.propose(barrier.clone()).await.unwrap();
    }
    WitnessLeaseHost::drain_events_async(&host_fail).await;
    log_fail.arm_crash(CrashPoint::BeforeSnapRename);

    let abort_fail = AbortSource::new();
    let tok_fail = abort_fail.token();
    WitnessLeaseHost::maybe_compact(&host_fail, &tok_fail, true, Vec::new);
    sleep(Duration::from_millis(40)).await;
    assert_eq!(host_fail.borrow().host_stats().compact_errs, 1);
    assert_eq!(host_fail.borrow().host_stats().compact_timeouts, 0);
    assert!(matches!(
      host_fail.borrow().last_compact_err(),
      Some(WireLeaseErr::Io(_))
    ));
    drop(host_fail);
    Rc::try_unwrap(w_fail).ok().unwrap().shutdown().await;

    // 2. Paused persist exceeding COMPACT_TIMEOUT surfaces compact_timeouts + compact_errs.
    let log_to = CrashableMemLog::new();
    let w_to = start_single_witness(log_to.clone(), core).await;
    let host_to = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w_to),
      NoopTopoSink,
    )));
    for _ in 0..64 {
      w_to.propose(barrier.clone()).await.unwrap();
    }
    WitnessLeaseHost::drain_events_async(&host_to).await;
    log_to.pause_persist();

    let abort_to = AbortSource::new();
    let tok_to = abort_to.token();
    WitnessLeaseHost::maybe_compact(&host_to, &tok_to, true, Vec::new);
    sleep(Duration::from_millis(3_500)).await;
    assert_eq!(host_to.borrow().host_stats().compact_timeouts, 1);
    assert_eq!(host_to.borrow().host_stats().compact_errs, 1);
    assert!(matches!(
      host_to.borrow().last_compact_err(),
      Some(WireLeaseErr::NoQuorum)
    ));
    log_to.resume_persist();
    drop(host_to);
    Rc::try_unwrap(w_to).ok().unwrap().shutdown().await;
  }));
}

#[hio::test]
async fn witness_server_set_shutdown_drains_cleanly() {
  let core = current_net_core();
  let route = DcidRoute::new(0, 7);
  let plain_cfg = PlainCfg::new(route).with_mode(PlainMode::Crc32c);
  let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0);
  let server_set = PlainEndpointSet::bind_all(core.clone(), &[v4, v6], plain_cfg).unwrap();
  let cli_v4 = PlainEndpoint::bind(core.clone(), v4, plain_cfg).unwrap();
  let cli_v6 = PlainEndpoint::bind(core, v6, plain_cfg).unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), CrashableMemLog::new(), 1)
    .await
    .unwrap();
  let node = WitnessNode::start_multipath(
    drv,
    server_set,
    cli_v4,
    Some(cli_v6),
    WitnessNetCfg::default(),
  )
  .unwrap();
  node.propose(b"set-slot-0".to_vec()).await.unwrap();
  node.shutdown().await;
  assert_eq!(node.stats().live_shutdown_waiters, 0);
  assert_eq!(node.stats().active_peer_tasks, 0);
}
