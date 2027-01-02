//! LR2_13 regression tests: deferred snapshot pruning, active reader epoch pinning,
//! `NotFound` -> `CorruptSnapshot` mapping, and superseded external snapshot folding.

mod support;

use std::{
  cell::Cell,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, HioFsDurableLog, SnapPayloadStore, SnapSpoolStore, WitnessDriver,
  WitnessNetCfg, WitnessNode,
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use crc32c_simd::crc32c;
use hio::{
  PlatDriver, current_driver, current_net_core, spawn_local,
  time::{sleep, timeout},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::Notify;
use hio_trait::FsDriver;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Replica, Slot, Snapshot};
use support::{FaultFsDriver, make_tmp_dir};

const STREAM_CHUNK_CAP: usize = 64 * 1024;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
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

fn start_solo_node<F: FsDriver + 'static>(
  drv: WitnessDriver<HioFsDurableLog<F>>,
) -> WitnessNode<PlatDriver, HioFsDurableLog<F>> {
  let route = DcidRoute::new(0, 1);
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
    WitnessNetCfg::default(),
  )
  .unwrap()
}

async fn write_external_epoch<F: FsDriver + 'static>(
  log: &mut HioFsDurableLog<F>,
  slot: u64,
  body: &[u8],
) -> quepaxa_io::SnapshotMeta {
  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  for i in 0..=slot {
    let _ = rep.propose(format!("seed-{i}").into_bytes()).unwrap();
  }
  let mut meta_records = rep.export_checkpoint(Some(Snapshot::new(Slot(slot), Vec::new())));

  let spool = log.snap_spool();
  let mut spool_file = spool.create_spool(body.len()).await.unwrap();
  let mut off = 0_usize;
  while off < body.len() {
    let end = (off + STREAM_CHUNK_CAP).min(body.len());
    spool
      .write_chunk(&mut spool_file, body[off..end].to_vec())
      .await
      .unwrap();
    off = end;
  }
  let crc = crc32c(body);
  let mut out_meta = None;
  for rec in &mut meta_records {
    if let PersistRecord::Snapshot(snap) = rec {
      let mut meta = snap.meta();
      meta.total_bytes = body.len() as u64;
      meta.crc32 = crc;
      out_meta = Some(meta.clone());
      *rec = PersistRecord::SnapshotMeta(meta);
    }
  }
  let reader = spool.open_reader(spool_file).unwrap();
  let cleanup_errs = Cell::new(0_u64);
  log
    .replace_checkpoint_spooled(&meta_records, reader, &cleanup_errs)
    .await
    .unwrap();
  out_meta.unwrap()
}

fn snap_path(dir: &Path, epoch: u64) -> PathBuf {
  dir.join(format!("snapshot_{epoch:016x}.bin"))
}

#[hio::test]
async fn lr2_13_open_reader_maps_not_found_to_corrupt_and_replace_defers_cleanup() {
  let dir = make_tmp_dir("lr2_13_store");
  let driver = current_driver();
  let mut log = HioFsDurableLog::open(driver, dir.clone()).await.unwrap();
  let _ = log.load().await.unwrap();

  let missing = log.snap_store().open_reader(99).await;
  assert!(
    matches!(missing, Err(DriverErr::CorruptSnapshot)),
    "missing snapshot file must map to CorruptSnapshot"
  );

  let _ = write_external_epoch(&mut log, 0, &vec![0x11_u8; 80 * 1024]).await;
  assert!(snap_path(&dir, 1).exists());
  let _ = write_external_epoch(&mut log, 1, &vec![0x22_u8; 80 * 1024]).await;
  // Immediate cleanup was removed from replace_checkpoint_spooled.
  assert!(snap_path(&dir, 1).exists());
  assert!(snap_path(&dir, 2).exists());
  log.close().await.unwrap();

  // Recovery load() still prunes obsolete epoch 1 while preserving epoch 2.
  let mut reloaded = HioFsDurableLog::open(current_driver(), dir.clone())
    .await
    .unwrap();
  let _ = reloaded.load().await.unwrap();
  assert!(!snap_path(&dir, 1).exists());
  assert!(snap_path(&dir, 2).exists());
  reloaded.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_13_pinned_reader_prevents_prune_until_dropped() {
  let dir = make_tmp_dir("lr2_13_pin");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let payload = vec![0x5A_u8; 96 * 1024 + 3];

  let mut seed_log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let _ = seed_log.load().await.unwrap();
  let meta1 = write_external_epoch(&mut seed_log, 0, &payload).await;
  seed_log.close().await.unwrap();
  assert!(snap_path(&dir, 1).exists());

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  // Drain the startup recovered SnapshotMetaInstalled event so epoch 1's lifetime
  // depends solely on SnapEpochPin once epoch 2 replaces it.
  let _ = node.drain_events_async().await.unwrap();

  // Pause open_reader for epoch 1 while holding its SnapEpochPin.
  let open_entered = Rc::new(Notify::new());
  let open_release = Rc::new(Notify::new());
  fault.update(|h| {
    h.pause_open = Some((Rc::clone(&open_entered), Rc::clone(&open_release)));
  });
  let n_read = Rc::clone(&node);
  let meta_copy = meta1.clone();
  let read_task = spawn_local(async move { n_read.read_external_snapshot(1, &meta_copy).await });
  open_entered.notified().await;

  // Advance commit and replace checkpoint with inline snapshot (epoch 2).
  node.propose(b"slot-1".to_vec()).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(3);
  while node.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl, "slot 1 commit timed out");
    sleep(Duration::from_millis(5)).await;
  }
  node
    .compact_through(Slot(1), b"inline-snap-2".to_vec())
    .await
    .unwrap();
  for _ in 0..10 {
    sleep(Duration::from_millis(5)).await;
  }
  // Epoch 1 must remain on disk because the paused reader still pins it.
  assert!(
    snap_path(&dir, 1).exists(),
    "pinned snapshot file must not be pruned while reader is opening it"
  );

  // Release the reader; it reads intact bytes, then drop triggers pruning of epoch 1.
  open_release.notify_one();
  let snap = timeout(Duration::from_secs(3), read_task)
    .await
    .expect("reader must complete")
    .unwrap()
    .unwrap();
  assert_eq!(snap.state_byte, payload);

  let prune_dl = Instant::now() + Duration::from_secs(3);
  while snap_path(&dir, 1).exists() {
    assert!(
      Instant::now() < prune_dl,
      "unpinned obsolete snapshot epoch 1 must be pruned"
    );
    sleep(Duration::from_millis(5)).await;
  }

  // Draining events still succeeds cleanly.
  let _ = node.drain_events_async().await.unwrap();
  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_13_single_external_snapshot_drain_preserves_through_slot() {
  let dir = make_tmp_dir("lr2_13_fold");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let payload = vec![0x77_u8; 80 * 1024];

  let mut seed_log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let _ = seed_log.load().await.unwrap();
  let _ = write_external_epoch(&mut seed_log, 0, &payload).await;
  seed_log.close().await.unwrap();

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let evs = node.drain_events_async().await.unwrap();
  assert!(matches!(
    evs.as_slice(),
    [ConsensusEvent::Snapshot {
      through: SpiSlot(0),
      state_byte,
    }] if *state_byte == payload
  ));

  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn fd2_16_external_snapshot_anyframe_rejects_corrupt_header_and_trailing_bytes() {
  let payload = vec![0x3C_u8; 72 * 1024 + 5];
  for case in ["magic", "hdr_crc", "incompat", "truncated", "trailing"] {
    let dir = make_tmp_dir(&format!("fd2_16_ext_snap_{case}"));
    let mut log = HioFsDurableLog::open(current_driver(), dir.clone())
      .await
      .unwrap();
    let _ = log.load().await.unwrap();
    let meta = write_external_epoch(&mut log, 0, &payload).await;
    let epoch = log.epoch();
    log.close().await.unwrap();

    let sp = snap_path(&dir, epoch);
    let mut raw = fs::read(&sp).unwrap();
    assert_eq!(&raw[..4], b"QPXS");
    match case {
      "magic" => raw[0] = b'X',
      "hdr_crc" => raw[20] ^= 0xFF,
      "incompat" => raw[11] |= 0x80,
      "truncated" => raw.truncate(16),
      "trailing" => raw.push(0xAB),
      _ => unreachable!(),
    }
    fs::write(&sp, &raw).unwrap();

    let reopened = HioFsDurableLog::open(current_driver(), dir.clone())
      .await
      .unwrap();
    assert!(
      matches!(
        reopened.snap_store().open_reader(epoch).await,
        Err(DriverErr::CorruptSnapshot)
      ),
      "open_reader must reject {case} external snapshot frame"
    );
    assert!(
      matches!(
        reopened
          .snap_store()
          .read_snapshot_async(epoch, &meta)
          .await,
        Err(DriverErr::CorruptSnapshot)
      ),
      "read_snapshot_async must reject {case} external snapshot frame"
    );
    let mut load_log = reopened;
    assert!(
      matches!(load_log.load().await, Err(DriverErr::CorruptSnapshot)),
      "load() must fail closed on {case} external snapshot frame"
    );
    load_log.close().await.unwrap();
    let _ = fs::remove_dir_all(&dir);
  }
}
