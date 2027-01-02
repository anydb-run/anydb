//! Regression tests for `GV1_12` (event-driven tick/outbox/retire) and `GV1_13`
//! (checkpoint flag validation, 64 KiB WAL reads, and bounded snapshot spooling).

#[path = "support/mem_node_base.rs"]
mod mem_node;
#[path = "support/tmp.rs"]
mod tmp;

use std::{
  cell::Cell,
  fs,
  future::Future,
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, FrameSpec, FsDurableLog, HioFsDurableLog, SnapSpoolReader, SnapSpoolStore,
  WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode, decode_checkpoint_with,
  decode_wal_stream_with, encode_wal_frame,
};
use anydb_mock_cluster::CrashableMemLog;
use crc32c_simd::{Crc32cHasher, crc32c};
use hio::{PlatDriver, current_driver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver, IoResult,
  OpenOpt, PathView, SyncMode,
};
use mem_node::{cluster_cfg, loopback, net_cfg, start_mem_node_with_driver};
use memento_hash::NodeId;
use quepaxa_io::{PersistRecord, Proposal, Slot, ValueKey};
use tmp::make_tmp_dir;

fn sample_record(slot: u64, payload_len: usize) -> PersistRecord {
  PersistRecord::Decided {
    slot: Slot(slot),
    proposal: Proposal {
      priority: 1,
      key: ValueKey {
        origin: NodeId(1),
        incarnation: 1,
        seq: slot + 1,
      },
      payload: (0..payload_len)
        .map(|i| ((i * 131 + (slot as usize) * 17 + (i >> 3) + 7) & 0xFF) as u8)
        .collect(),
    },
  }
}

#[test]
fn gv1_13_rejects_mismatched_checkpoint_flag_and_wal_flag() {
  let records = vec![sample_record(0, 64)];

  // Valid WAL frame (epoch=1, seq=0, parent_crc=0, is_checkpoint=false) must be rejected as checkpoint.
  let (wal_bytes, _) = encode_wal_frame(
    FrameSpec {
      epoch: 1,
      frame_seq: 0,
      parent_crc: 0,
      is_checkpoint: false,
      ..FrameSpec::default()
    },
    &records,
  )
  .unwrap();
  assert!(matches!(
    decode_checkpoint_with(&wal_bytes, WalIdentity::default()),
    Err(DriverErr::CorruptRecord(_))
  ));

  // Valid checkpoint frame (is_checkpoint=true) must be rejected by WAL stream decoder.
  let (ckpt_bytes, _) = encode_wal_frame(
    FrameSpec {
      epoch: 1,
      frame_seq: 0,
      parent_crc: 0,
      is_checkpoint: true,
      ..FrameSpec::default()
    },
    &records,
  )
  .unwrap();
  assert!(matches!(
    decode_wal_stream_with(&ckpt_bytes, 0, WalIdentity::default()),
    Err(DriverErr::CorruptRecord(_))
  ));
}

#[hio::test]
async fn gv1_13_fs_load_rejects_wal_frame_in_checkpoint_and_recovers_large_stream() {
  // 1. Writing a non-checkpoint WAL frame into checkpoint.bin must fail load().
  let bad_dir = make_tmp_dir("gv1_13_bad_ckpt");
  let bad_log = FsDurableLog::open_current(bad_dir.clone()).await.unwrap();
  let ckpt_path = bad_log.checkpoint_path();
  bad_log.close().await.unwrap();

  let (wal_bytes, _) = encode_wal_frame(
    FrameSpec {
      epoch: 1,
      frame_seq: 0,
      parent_crc: 0,
      is_checkpoint: false,
      ..FrameSpec::default()
    },
    &[sample_record(0, 32)],
  )
  .unwrap();
  fs::write(&ckpt_path, &wal_bytes).unwrap();

  let mut reopen_bad = FsDurableLog::open_current(bad_dir.clone()).await.unwrap();
  assert!(matches!(
    reopen_bad.load().await,
    Err(DriverErr::CorruptRecord(_))
  ));
  reopen_bad.close().await.unwrap();
  let _ = fs::remove_dir_all(&bad_dir);

  // 2. Multi-64 KiB stream writes and reads must recover all records intact.
  let large_dir = make_tmp_dir("gv1_13_large_wal");
  let mut log = FsDurableLog::open_current(large_dir.clone()).await.unwrap();
  assert!(log.load().await.unwrap().is_empty());

  let batch_cnt = 40_u64;
  for slot in 0..batch_cnt {
    log
      .append_batch(&[sample_record(slot, 4096)])
      .await
      .unwrap();
  }
  let wal_size = fs::metadata(log.wal_path()).unwrap().len();
  assert!(
    wal_size > 128 * 1024,
    "expected > 128 KiB WAL spanning multiple 64 KiB read windows, got {wal_size}"
  );
  log.close().await.unwrap();

  let mut reloaded = FsDurableLog::open_current(large_dir.clone()).await.unwrap();
  let recovered = reloaded.load().await.unwrap();
  assert_eq!(recovered.len(), batch_cnt as usize);
  for (idx, rec) in recovered.iter().enumerate() {
    assert_eq!(*rec, sample_record(idx as u64, 4096));
  }
  reloaded.close().await.unwrap();
  let _ = fs::remove_dir_all(&large_dir);
}

#[hio::test]
async fn gv1_13_snap_spool_bounds_pending_unlinks_and_reads_yieldingly() {
  let dir = make_tmp_dir("gv1_13_spool");
  let log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let spool = log.snap_spool();
  let cleanup_errs = Cell::new(0);

  // Verify large multi-chunk streaming roundtrip across multiple 64 KiB spool read windows.
  let mut file = spool.create_spool(256 * 1024).await.unwrap();
  let mut expected_hasher = Crc32cHasher::new();
  for idx in 0..8_u8 {
    let chunk = vec![idx.wrapping_mul(29).wrapping_add(11); 32 * 1024];
    expected_hasher.update(&chunk);
    spool.write_chunk(&mut file, chunk).await.unwrap();
  }
  let expected_crc = expected_hasher.finalize();

  let mut reader = spool.open_reader(file).unwrap();
  let mut got_hasher = Crc32cHasher::new();
  let mut total_read = 0_usize;
  let mut read_chunks = 0_usize;
  loop {
    let chunk = reader.next_chunk().await.unwrap();
    if chunk.is_empty() {
      break;
    }
    assert!(
      chunk.len() <= 64 * 1024,
      "spool reader must emit <= 64 KiB chunks, got {}",
      chunk.len()
    );
    got_hasher.update(chunk);
    total_read += chunk.len();
    read_chunks += 1;
  }
  reader.finish(&cleanup_errs).await.unwrap();
  assert_eq!(cleanup_errs.get(), 0);
  assert_eq!(total_read, 256 * 1024);
  assert!(
    read_chunks >= 4,
    "expected >= 4 streaming chunks for 256 KiB spool, got {read_chunks}"
  );
  assert_eq!(got_hasher.finalize(), expected_crc);

  // Drop 270 unopened/aborted spool files; pending_unlinks must stay capped at 256,
  // and draining must count the 14 overflow drops and sweep the expired tmp files.
  for _ in 0..270 {
    let f = spool.create_spool(0).await.unwrap();
    drop(f);
  }
  let tmp_dir = dir.join("snap_tmp");
  let before = fs::read_dir(&tmp_dir).unwrap().count();
  assert_eq!(before, 270);
  assert_eq!(spool.pending_unlink_len(), 256);

  spool.drain_pending_unlinks(&cleanup_errs).await;
  assert_eq!(cleanup_errs.get(), 14);
  let after = fs::read_dir(&tmp_dir).unwrap().count();
  assert_eq!(
    after, 0,
    "expected overflow sweep to clean remaining expired tmp files, got {after}"
  );

  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn gv1_12_idle_witness_has_zero_periodic_ticks_and_wakes_on_propose() {
  let fast_cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(20),
    ..net_cfg()
  };

  // 1. Freshly started 1-node node must park immediately with 0 periodic ticks.
  let solo = start_mem_node_with_cfg(
    NodeId(1),
    &[NodeId(1)],
    CrashableMemLog::new(),
    fast_cfg.clone(),
  )
  .await;
  sleep(Duration::from_millis(100)).await;
  assert_eq!(solo.tick_now(), 0, "fresh idle node must not spin ticks");
  assert_eq!(solo.stats().live_shutdown_waiters, 1);

  solo.propose(b"solo-wake".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(2);
  while solo.committed_slot() != Some(Slot(0)) {
    assert!(Instant::now() < dl, "solo proposal commit timed out");
    sleep(Duration::from_millis(5)).await;
  }
  // Wait through quiesce tail, then verify ticks freeze in steady state.
  sleep(Duration::from_millis(280)).await;
  let solo_t1 = solo.tick_now();
  sleep(Duration::from_millis(120)).await;
  assert_eq!(solo.tick_now(), solo_t1, "idle solo node must freeze ticks");
  solo.shutdown().await;
  assert_eq!(solo.stats().live_shutdown_waiters, 0);
  assert_eq!(solo.server_metrics().active_conn_tasks, 0);

  // 2. 3-node cluster commits, quiesces to 0 periodic wakeups, and wakes cleanly for slot 1.
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let n1 = start_mem_node_with_cfg(
    NodeId(1),
    &members,
    CrashableMemLog::new(),
    fast_cfg.clone(),
  )
  .await;
  let n2 = start_mem_node_with_cfg(
    NodeId(2),
    &members,
    CrashableMemLog::new(),
    fast_cfg.clone(),
  )
  .await;
  let n3 = start_mem_node_with_cfg(NodeId(3), &members, CrashableMemLog::new(), fast_cfg).await;
  let nodes = [&n1, &n2, &n3];
  for a in &nodes {
    for b in &nodes {
      if a.self_id() != b.self_id() {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  n1.propose(b"slot-0".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(3);
  while nodes.iter().any(|n| n.committed_slot() != Some(Slot(0))) {
    assert!(Instant::now() < dl, "cluster commit slot 0 timed out");
    sleep(Duration::from_millis(5)).await;
  }

  // Wait past quiesce window; steady-state idle nodes must have zero periodic wakeups.
  sleep(Duration::from_millis(320)).await;
  let snap1 = [n1.tick_now(), n2.tick_now(), n3.tick_now()];
  sleep(Duration::from_millis(120)).await;
  let snap2 = [n1.tick_now(), n2.tick_now(), n3.tick_now()];
  assert_eq!(
    snap1, snap2,
    "steady-state 3-node cluster must not wake periodically: {snap1:?} vs {snap2:?}"
  );

  // Proposing a new command must wake ticks and commit slot 1 immediately.
  n1.propose(b"slot-1".to_vec()).await.unwrap();
  let dl2 = Instant::now() + Duration::from_secs(3);
  while nodes.iter().any(|n| n.committed_slot() != Some(Slot(1))) {
    assert!(Instant::now() < dl2, "cluster commit slot 1 timed out");
    sleep(Duration::from_millis(5)).await;
  }

  for n in nodes {
    n.shutdown().await;
    assert_eq!(n.stats().live_shutdown_waiters, 0);
    assert_eq!(n.server_metrics().active_conn_tasks, 0);
  }
}

async fn start_mem_node_with_cfg(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_mem_node_with_driver(id, members, log, cfg, current_net_core()).await
}

#[hio::test]
async fn gv1_12_burst_retransmit_coalesces_and_shuts_down_without_polling() {
  let cfg = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    connect_timeout: Duration::from_millis(10),
    reconnect_backoff: Duration::from_millis(20),
    max_peer_queue_bytes: 16 * 1024,
    ..net_cfg()
  };
  let members = [NodeId(1), NodeId(2)];
  let node = start_mem_node_with_cfg(NodeId(1), &members, CrashableMemLog::new(), cfg).await;
  let dead_addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
  node.try_set_peer_addr(NodeId(2), dead_addr).unwrap();

  for i in 0..8_u32 {
    node.propose(vec![i as u8; 64]).await.unwrap();
  }
  sleep(Duration::from_millis(120)).await;
  assert!(
    node.stats().cur_outbox_bytes <= 16 * 1024,
    "outbox queue must remain bounded under bursts"
  );
  node.shutdown().await;
  assert_eq!(node.stats().live_shutdown_waiters, 0);
  assert_eq!(node.server_metrics().active_conn_tasks, 0);
}

struct BoundedIoProbeDriver {
  inner: Rc<PlatDriver>,
  max_read_cap: Cell<usize>,
  max_write_len: Cell<usize>,
  read_call_cnt: Cell<usize>,
}

impl BoundedIoProbeDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      max_read_cap: Cell::new(0),
      max_write_len: Cell::new(0),
      read_call_cnt: Cell::new(0),
    }
  }

  fn reset_counters(&self) {
    self.max_read_cap.set(0);
    self.max_write_len.set(0);
    self.read_call_cnt.set(0);
  }
}

impl IoDriver for BoundedIoProbeDriver {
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

impl FsDriver for BoundedIoProbeDriver {
  type File = <PlatDriver as FsDriver>::File;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    self.inner.file_open(path, opt)
  }

  async fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let cap = buf.buf_cap();
    if cap > self.max_read_cap.get() {
      self.max_read_cap.set(cap);
    }
    self
      .read_call_cnt
      .set(self.read_call_cnt.get().saturating_add(1));
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let len = buf.buf_len();
    if len > self.max_write_len.get() {
      self.max_write_len.set(len);
    }
    self.inner.file_write_at(file, buf, off).await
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

  fn file_close<'a>(&'a self, file: Self::File) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_close(file)
  }

  fn file_drop(&self, file: Self::File) {
    self.inner.file_drop(file)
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

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_unlink(path)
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

async fn start_fs_node_with<F: FsDriver + 'static>(
  id: NodeId,
  members: &[NodeId],
  log: HioFsDurableLog<F>,
  net: WitnessNetCfg,
) -> WitnessNode<PlatDriver, HioFsDurableLog<F>> {
  let drv = WitnessDriver::open(cluster_cfg(id, members), log, 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let core = current_net_core();
  WitnessNode::start(
    drv,
    PlainEndpoint::bind(
      core.clone(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(net.connect_timeout),
    )
    .unwrap(),
    PlainEndpoint::bind(
      core,
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(net.connect_timeout),
    )
    .unwrap(),
    net,
  )
  .unwrap()
}

#[hio::test]
async fn gv1_13_large_snapshot_streams_through_spool_install_recovery_and_serve_without_full_heap_read()
 {
  let dir1 = make_tmp_dir("gv1_13_snap_n1");
  let dir2 = make_tmp_dir("gv1_13_snap_n2");
  let dir3 = make_tmp_dir("gv1_13_snap_n3");
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout: Duration::from_secs(10),
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes: 32 * 1024,
    max_snap_total_bytes: 4 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };

  let log1 = FsDurableLog::open_current(dir1.clone()).await.unwrap();
  let n1 = start_fs_node_with(NodeId(1), &members, log1, cfg_net.clone()).await;
  let n3_seed =
    start_mem_node_with_cfg(NodeId(3), &members, CrashableMemLog::new(), cfg_net.clone()).await;
  n1.try_set_peer_addr(NodeId(3), n3_seed.local_addr())
    .unwrap();
  n3_seed
    .try_set_peer_addr(NodeId(1), n1.local_addr())
    .unwrap();

  for s in 0..=2_u64 {
    n1.propose(format!("gv1-13-{s}").into_bytes())
      .await
      .unwrap();
  }
  let dl_commit = Instant::now() + Duration::from_secs(4);
  while n1.committed_slot() < Some(Slot(2)) {
    assert!(Instant::now() < dl_commit, "seed quorum commit timed out");
    sleep(Duration::from_millis(10)).await;
  }

  let payload_len = 512 * 1024 + 317;
  let payload_512k: Vec<u8> = (0..payload_len)
    .map(|i| ((i * 31 + (i >> 7) + 7) & 0xFF) as u8)
    .collect();
  let expected_crc = crc32c(&payload_512k);
  n1.compact_through(Slot(2), payload_512k.clone())
    .await
    .unwrap();
  n3_seed.shutdown().await;

  // 1. Node 2 pulls the non-chunk-aligned 512 KiB + 317 B snapshot via spool in <= 64 KiB chunks.
  let probe_pull = Rc::new(BoundedIoProbeDriver::new(current_driver()));
  let log2 = HioFsDurableLog::open(Rc::clone(&probe_pull), dir2.clone())
    .await
    .unwrap();
  probe_pull.reset_counters();
  let n2 = start_fs_node_with(NodeId(2), &members, log2, cfg_net.clone()).await;
  n1.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
  n2.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();

  let dl_pull = Instant::now() + Duration::from_secs(8);
  while n2.last_snapshot_meta().is_none() {
    assert!(
      Instant::now() < dl_pull,
      "512 KiB + 317 B snapshot pull timed out"
    );
    sleep(Duration::from_millis(10)).await;
  }
  let meta2 = n2.last_snapshot_meta().unwrap();
  assert_eq!(meta2.through_slot, Slot(2));
  assert_eq!(meta2.total_bytes, payload_512k.len() as u64);
  assert_eq!(meta2.crc32, expected_crc);
  assert_eq!(n2.stats().snap_installed, 1);
  assert!(n2.stats().peak_snap_queue_bytes <= 32 * 1024);
  assert!(
    probe_pull.max_read_cap.get() <= 64 * 1024,
    "spool/recovery read buffer exceeded 64 KiB: {}",
    probe_pull.max_read_cap.get()
  );
  assert!(
    probe_pull.max_write_len.get() <= 64 * 1024,
    "spool/snapshot write buffer exceeded 64 KiB: {}",
    probe_pull.max_write_len.get()
  );
  assert!(
    probe_pull.read_call_cnt.get() >= 9,
    "expected >= 9 chunked reads across 512 KiB + 317 B spool, got {}",
    probe_pull.read_call_cnt.get()
  );
  let ckpt_len = fs::metadata(dir2.join("checkpoint.bin")).unwrap().len();
  assert!(
    ckpt_len < 4096,
    "checkpoint.bin must hold compact SnapshotMeta instead of full inline payload, got {ckpt_len}"
  );
  let snap_tmp2 = dir2.join("snap_tmp");
  if snap_tmp2.exists() {
    assert_eq!(fs::read_dir(&snap_tmp2).unwrap().count(), 0);
  }

  n2.shutdown().await;
  n1.shutdown().await;

  // 2. Cold restart node 2: recovery must stream-verify external snapshot in <= 64 KiB chunks.
  let probe_reboot = Rc::new(BoundedIoProbeDriver::new(current_driver()));
  let log2_reboot = HioFsDurableLog::open(Rc::clone(&probe_reboot), dir2.clone())
    .await
    .unwrap();
  let n2_reboot = start_fs_node_with(NodeId(2), &members, log2_reboot, cfg_net.clone()).await;
  let meta2_reboot = n2_reboot.last_snapshot_meta().unwrap();
  assert_eq!(meta2_reboot.through_slot, Slot(2));
  assert_eq!(meta2_reboot.total_bytes, payload_512k.len() as u64);
  assert_eq!(meta2_reboot.crc32, expected_crc);
  assert!(
    probe_reboot.max_read_cap.get() <= 64 * 1024,
    "crash recovery read buffer exceeded 64 KiB: {}",
    probe_reboot.max_read_cap.get()
  );
  assert!(
    probe_reboot.read_call_cnt.get() >= 9,
    "crash recovery must stream-verify 512 KiB + 317 B snapshot in >= 9 chunks, got {}",
    probe_reboot.read_call_cnt.get()
  );

  // 3. Rebooted node 2 serves the non-aligned 512 KiB + 317 B snapshot to node 3 via bounded chunk reads.
  probe_reboot.reset_counters();
  let log3 = FsDurableLog::open_current(dir3.clone()).await.unwrap();
  let n3 = start_fs_node_with(NodeId(3), &members, log3, cfg_net).await;
  n2_reboot
    .try_set_peer_addr(NodeId(3), n3.local_addr())
    .unwrap();
  n3.try_set_peer_addr(NodeId(2), n2_reboot.local_addr())
    .unwrap();

  let dl_serve = Instant::now() + Duration::from_secs(8);
  while n3.last_snapshot_meta().is_none() {
    assert!(
      Instant::now() < dl_serve,
      "serving 512 KiB + 317 B snapshot from rebooted node 2 timed out"
    );
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    probe_reboot.max_read_cap.get() <= 64 * 1024,
    "serve_snap_stream read buffer exceeded 64 KiB: {}",
    probe_reboot.max_read_cap.get()
  );
  assert!(n2_reboot.stats().snap_sent_chunks >= 65);
  let installed3 = n3.last_snapshot_async().await.unwrap().unwrap();
  assert_eq!(installed3.crc32, expected_crc);
  assert_eq!(installed3.state_byte, payload_512k);

  n3.shutdown().await;
  n2_reboot.shutdown().await;
  for d in [dir1, dir2, dir3] {
    let _ = fs::remove_dir_all(d);
  }
}
