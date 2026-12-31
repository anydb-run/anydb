//! GV2_11 regression tests: non-blocking bounded streaming for >32 MiB external
//! snapshots via `SnapPayloadStore::open_reader`, and explicit error propagation
//! when external snapshot reads fail.

mod support;

use std::{
  cell::Cell,
  fs,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, HioFsDurableLog, SnapPayloadReader, SnapPayloadStore, SnapSpoolStore,
  WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use crc32c_simd::Crc32cHasher;
use hio::{PlatDriver, current_driver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver, IoResult,
  OpenOpt, PathView, SyncMode,
};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Replica, Slot, Snapshot};
use support::{FaultFsDriver, make_tmp_dir};

const STREAM_CHUNK_CAP: usize = 64 * 1024;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

struct ReadProbeDriver<F: FsDriver> {
  inner: Rc<F>,
  max_read_cap: Cell<usize>,
  read_call_cnt: Cell<u64>,
}

impl<F: FsDriver> ReadProbeDriver<F> {
  fn new(inner: Rc<F>) -> Self {
    Self {
      inner,
      max_read_cap: Cell::new(0),
      read_call_cnt: Cell::new(0),
    }
  }

  fn reset_reads(&self) {
    self.max_read_cap.set(0);
    self.read_call_cnt.set(0);
  }
}

impl<F: FsDriver> IoDriver for ReadProbeDriver<F> {
  type Wake = F::Wake;

  const CAP: Cap = F::CAP;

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

impl<F: FsDriver> FsDriver for ReadProbeDriver<F> {
  type File = F::File;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b, F> {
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

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, F, B> {
    self.inner.file_write_at(file, buf, off)
  }

  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a, F> {
    self.inner.file_sync(file, mode)
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, F> {
    self.inner.file_set_len(file, len)
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, F> {
    self.inner.file_alloc(file, off, len)
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a, F> {
    self.inner.file_advise(file, off, len, mode)
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, F> {
    self.inner.file_stat(file)
  }

  fn file_close<'a>(&'a self, file: Self::File) -> impl Future<Output = IoResult<()>> + use<'a, F> {
    self.inner.file_close(file)
  }

  fn file_drop(&self, file: Self::File) {
    self.inner.file_drop(file)
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b, F> {
    self.inner.fs_stat(path)
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, F> {
    self.inner.fs_mkdir(path)
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, F> {
    self.inner.fs_mkdir_all(path)
  }

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, F> {
    self.inner.fs_unlink(path)
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, F> {
    self.inner.fs_rmdir(path)
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, F> {
    self.inner.fs_rename(src, dst)
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, F> {
    self.inner.fs_sync_dir(path)
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b, F> {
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

async fn seed_external_snapshot<F: FsDriver + 'static>(
  driver: Rc<F>,
  dir: PathBuf,
  total_bytes: usize,
) -> (u32, quepaxa_io::SnapshotMeta) {
  let mut log = HioFsDurableLog::open(driver, dir).await.unwrap();
  let _ = log.load().await.unwrap();

  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  let _ = rep.propose(b"seed-slot-0".to_vec()).unwrap();
  let mut meta_records = rep.export_checkpoint(Some(Snapshot::new(Slot(0), Vec::new())));

  let spool = log.snap_spool();
  let mut spool_file = spool.create_spool(total_bytes).await.unwrap();
  let mut hasher = Crc32cHasher::new();
  let mut off = 0_usize;
  let mut chunk_buf = vec![0_u8; STREAM_CHUNK_CAP];
  while off < total_bytes {
    let take = (total_bytes - off).min(STREAM_CHUNK_CAP);
    for (idx, b) in chunk_buf[..take].iter_mut().enumerate() {
      *b = (((off + idx).wrapping_mul(17) ^ ((off + idx) >> 9)) & 0xFF) as u8;
    }
    hasher.update(&chunk_buf[..take]);
    spool
      .write_chunk(&mut spool_file, chunk_buf[..take].to_vec())
      .await
      .unwrap();
    off += take;
  }
  let crc = hasher.finalize();

  let mut built_meta = None;
  for rec in &mut meta_records {
    if let PersistRecord::Snapshot(snap) = rec {
      let mut meta = snap.meta();
      meta.total_bytes = total_bytes as u64;
      meta.crc32 = crc;
      built_meta = Some(meta.clone());
      *rec = PersistRecord::SnapshotMeta(meta);
    }
  }
  let meta = built_meta.expect("exported snapshot meta");

  let reader = spool.open_reader(spool_file).unwrap();
  let cleanup_errs = Cell::new(0_u64);
  log
    .replace_checkpoint_spooled(&meta_records, reader, &cleanup_errs)
    .await
    .unwrap();
  assert_eq!(cleanup_errs.get(), 0);
  log.close().await.unwrap();
  (crc, meta)
}

fn start_node<F: FsDriver + 'static>(
  drv: WitnessDriver<HioFsDurableLog<F>>,
) -> WitnessNode<PlatDriver, HioFsDurableLog<F>> {
  let route = DcidRoute::new(0, 1);
  let net_cfg = WitnessNetCfg::default();
  WitnessNode::<PlatDriver, HioFsDurableLog<F>>::start(
    drv,
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    net_cfg,
  )
  .unwrap()
}

#[hio::test]
async fn gv2_11_large_33mib_external_snapshot_streams_without_sync_block() {
  let dir = make_tmp_dir("gv2_11_33mib");
  let total_bytes = 33 * 1024 * 1024 + 513;
  let probe = Rc::new(ReadProbeDriver::new(Rc::new(FaultFsDriver::new(
    current_driver(),
  ))));

  let (expected_crc, expected_meta) =
    seed_external_snapshot(Rc::clone(&probe), dir.clone(), total_bytes).await;

  probe.reset_reads();
  let log = HioFsDurableLog::open(Rc::clone(&probe), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = start_node(drv);

  // Sync drain_events must perform zero synchronous std::fs reads and must not
  // silently drop the pending external snapshot event.
  probe.reset_reads();
  let t0 = Instant::now();
  assert!(node.drain_events().is_empty());
  assert!(t0.elapsed() < Duration::from_millis(50));
  assert_eq!(probe.read_call_cnt.get(), 0);
  assert!(matches!(
    node.try_drain_events(),
    Err(DriverErr::InvalidState(_))
  ));
  assert!(node.last_snapshot().is_none());

  let (ready, ext_metas) = node.drain_events_meta();
  assert!(ready.is_empty());
  assert_eq!(ext_metas.len(), 1);
  assert_eq!(ext_metas[0].1.total_bytes, total_bytes as u64);
  assert_eq!(ext_metas[0].1.crc32, expected_crc);
  assert_eq!(probe.read_call_cnt.get(), 0);

  // Stream the 33 MiB payload in <= 64 KiB chunks without materializing it in RAM.
  let (epoch, meta) = ext_metas.into_iter().next().unwrap();
  let mut streamed_len = 0_usize;
  let mut max_chunk_len = 0_usize;
  let mut hasher = Crc32cHasher::new();
  node
    .stream_external_snapshot(epoch, &meta, |chunk| {
      max_chunk_len = max_chunk_len.max(chunk.len());
      streamed_len = streamed_len.saturating_add(chunk.len());
      hasher.update(chunk);
      Ok(())
    })
    .await
    .unwrap();
  assert_eq!(streamed_len, total_bytes);
  assert_eq!(hasher.finalize(), expected_crc);
  assert_eq!(meta.through_slot, expected_meta.through_slot);
  assert!(max_chunk_len <= STREAM_CHUNK_CAP);
  assert!(probe.max_read_cap.get() <= STREAM_CHUNK_CAP);
  assert!(probe.read_call_cnt.get() >= 528);

  node.shutdown().await;
  let log_ro = HioFsDurableLog::open(Rc::clone(&probe), dir.clone())
    .await
    .unwrap();
  let mut reader = log_ro.snap_store().open_reader(epoch).await.unwrap();
  let (first_len, _) = reader.read_chunk_at(0, 64, Vec::new()).await.unwrap();
  assert!(first_len > 0);
  reader.close().await;
  log_ro.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn gv2_11_external_snapshot_read_error_is_explicit_and_non_lossy() {
  let dir = make_tmp_dir("gv2_11_err");
  let total_bytes = 256 * 1024 + 97;
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let (expected_crc, expected_meta) =
    seed_external_snapshot(Rc::clone(&fault), dir.clone(), total_bytes).await;

  // 1. WitnessDriver propagates read failures explicitly without losing recovery marker.
  let log_drv = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let mut drv = WitnessDriver::open(solo_cfg(NodeId(1)), log_drv, 1)
    .await
    .unwrap();
  fault.update(|h| h.fail_read = true);
  assert!(matches!(
    drv.try_drain_recovered(),
    Err(DriverErr::InvalidState(_))
  ));
  assert!(matches!(
    drv.drain_recovered_async().await,
    Err(DriverErr::Io(_))
  ));
  assert!(matches!(
    drv.last_snapshot_async().await,
    Err(DriverErr::Io(_))
  ));
  assert!(matches!(
    drv.stream_last_snapshot(|_| Ok(())).await,
    Err(DriverErr::Io(_))
  ));
  fault.update(|h| h.fail_read = false);
  let recovered_evs = drv.drain_events_async().await.unwrap();
  assert_eq!(recovered_evs.len(), 1);
  assert!(matches!(
    &recovered_evs[0],
    ConsensusEvent::Snapshot {
      through: SpiSlot(0),
      state_byte,
    } if state_byte.len() == total_bytes
  ));
  drop(drv);

  // 2. WitnessNode propagates read failures explicitly and preserves event on retry.
  let log_node = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv_node = WitnessDriver::open(solo_cfg(NodeId(1)), log_node, 1)
    .await
    .unwrap();
  let node = start_node(drv_node);
  fault.update(|h| h.fail_read = true);
  assert!(matches!(
    node.drain_events_async().await,
    Err(DriverErr::Io(_))
  ));
  assert_eq!(node.stats().snap_install_err, 1);
  assert!(matches!(
    node
      .stream_external_snapshot(1, &expected_meta, |_| Ok(()))
      .await,
    Err(DriverErr::Io(_))
  ));
  assert_eq!(node.stats().snap_install_err, 2);

  fault.update(|h| h.fail_read = false);
  let drained = node.drain_events_async().await.unwrap();
  assert_eq!(drained.len(), 1);
  match &drained[0] {
    ConsensusEvent::Snapshot {
      through,
      state_byte,
    } => {
      assert_eq!(*through, SpiSlot(0));
      assert_eq!(state_byte.len(), total_bytes);
      assert_eq!(crc32c_simd::crc32c(state_byte), expected_crc);
    }
    other => panic!("expected Snapshot event, got {other:?}"),
  }

  node.shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}
