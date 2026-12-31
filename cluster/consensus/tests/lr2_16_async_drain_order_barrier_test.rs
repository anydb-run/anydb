//! LR2_16 regression tests: async external snapshot drain serializes concurrent
//! callers and blocks sync drains so FIFO event ordering is never inverted.

mod support;

use std::{
  cell::{Cell, RefCell},
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, HioFsDurableLog, SnapSpoolStore, WitnessDriver, WitnessNetCfg,
  WitnessNode,
  lease_sm::{
    LeaseStateMachine,
    host::{TAG_LEASE, WireJointSnapshot, WitnessLeaseHost, WitnessTopoSink},
  },
};
use anydb_spi_cluster::{
  ConsensusEvent, DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey,
};
use crc32c_simd::crc32c;
use hio::{
  PlatDriver, current_driver, current_net_core, spawn_local,
  time::{sleep, timeout},
  yield_now,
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

#[derive(Default)]
struct CountingSink {
  snapshots: Rc<Cell<u64>>,
  commits: Rc<Cell<u64>>,
}

impl WitnessTopoSink for CountingSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    self.snapshots.set(self.snapshots.get().saturating_add(1));
    Ok(())
  }

  fn on_config_changed(&self, _slot: SpiSlot) {}

  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    self.commits.set(self.commits.get().saturating_add(1));
    Ok(())
  }

  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}

  fn on_proposal_dropped(&self, _key: ValueKey, _reason: DropReason) {}
}

async fn seed_external_joint_snapshot<F: FsDriver + 'static>(driver: Rc<F>, dir: PathBuf) {
  let lease_bytes = LeaseStateMachine::new().try_export_snapshot().unwrap();
  let topo_bytes = vec![0x33_u8; 96 * 1024];
  let payload = icode::encode(&WireJointSnapshot {
    lease_bytes: lease_bytes.as_slice(),
    topo_bytes: topo_bytes.as_slice(),
  });
  let mut log = HioFsDurableLog::open(driver, dir).await.unwrap();
  let _ = log.load().await.unwrap();

  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  let _ = rep.propose(b"seed-lr2-16".to_vec()).unwrap();
  let mut meta_records = rep.export_checkpoint(Some(Snapshot::new(Slot(0), Vec::new())));

  let spool = log.snap_spool();
  let mut spool_file = spool.create_spool(payload.len()).await.unwrap();
  let mut off = 0_usize;
  while off < payload.len() {
    let end = (off + STREAM_CHUNK_CAP).min(payload.len());
    spool
      .write_chunk(&mut spool_file, payload[off..end].to_vec())
      .await
      .unwrap();
    off = end;
  }
  let crc = crc32c(&payload);
  for rec in &mut meta_records {
    if let PersistRecord::Snapshot(snap) = rec {
      let mut meta = snap.meta();
      meta.total_bytes = payload.len() as u64;
      meta.crc32 = crc;
      *rec = PersistRecord::SnapshotMeta(meta);
    }
  }
  let reader = spool.open_reader(spool_file).unwrap();
  let cleanup_errs = Cell::new(0_u64);
  log
    .replace_checkpoint_spooled(&meta_records, reader, &cleanup_errs)
    .await
    .unwrap();
  log.close().await.unwrap();
}

#[hio::test]
async fn lr2_16_sync_and_concurrent_drains_preserve_order_across_paused_external_snap() {
  let dir = make_tmp_dir("lr2_16_order");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  seed_external_joint_snapshot(Rc::clone(&fault), dir.clone()).await;

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let sink = CountingSink::default();
  let snap_cnt = Rc::clone(&sink.snapshots);
  let commit_cnt = Rc::clone(&sink.commits);
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(Rc::clone(&node), sink)));

  // Pause the external snapshot read inside drain_events_async #1.
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  fault.update(|h| {
    h.pause_read = Some((Rc::clone(&entered), Rc::clone(&release)));
  });
  let n1 = Rc::clone(&node);
  let drain1 = spawn_local(async move { n1.drain_events_async().await });
  entered.notified().await;

  // Commit slot 1 while drain_events_async #1 owns the front of the event queue.
  node.propose(vec![TAG_LEASE, 0x00]).await.unwrap();
  let dl = Instant::now() + Duration::from_secs(3);
  while node.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl, "slot 1 commit timed out");
    sleep(Duration::from_millis(5)).await;
  }

  // While async drain #1 is in flight, no sync or host drain may bypass Snapshot(0) to read Commit(1).
  assert!(node.drain_events().is_empty());
  assert_eq!(node.drain_events_meta(), (Vec::new(), Vec::new()));
  assert!(matches!(
    node.try_drain_events(),
    Err(DriverErr::InvalidState(_))
  ));
  host.borrow_mut().drain_events();
  assert!(!node.is_fenced());
  assert_eq!(snap_cnt.get(), 0);
  assert_eq!(commit_cnt.get(), 0);

  // Start a second concurrent async drain; it must wait until drain #1 completes.
  let n2 = Rc::clone(&node);
  let drain2 = spawn_local(async move { n2.drain_events_async().await });
  for _ in 0..4 {
    yield_now().await;
  }
  release.notify_one();

  let evs1 = drain1.await.unwrap().unwrap();
  let evs2 = drain2.await.unwrap().unwrap();
  let mut all = evs1;
  all.extend(evs2);
  assert_eq!(all.len(), 2, "expected Snapshot(0) then Commit(1): {all:?}");
  assert!(matches!(
    &all[0],
    ConsensusEvent::Snapshot {
      through: SpiSlot(0),
      ..
    }
  ));
  assert!(matches!(
    &all[1],
    ConsensusEvent::Commit(entry) if entry.slot == SpiSlot(1)
  ));

  drop(host);
  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_16_cancel_clears_drain_in_flight_and_restores_events_for_retry() {
  let dir = make_tmp_dir("lr2_16_cancel");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  seed_external_joint_snapshot(Rc::clone(&fault), dir.clone()).await;

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  fault.update(|h| {
    h.pause_read = Some((Rc::clone(&entered), Rc::clone(&release)));
  });
  let cancelled = timeout(Duration::from_millis(20), node.drain_events_async()).await;
  assert!(cancelled.is_err(), "expected mid-read timeout cancellation");
  release.notify_one();

  // Subsequent async drain must succeed immediately without hanging on drain_in_flight.
  let evs = timeout(Duration::from_secs(2), node.drain_events_async())
    .await
    .expect("drain_in_flight must be cleared by DrainRestoreGuard::drop")
    .unwrap();
  assert_eq!(evs.len(), 1);
  assert!(matches!(
    &evs[0],
    ConsensusEvent::Snapshot {
      through: SpiSlot(0),
      ..
    }
  ));

  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}
