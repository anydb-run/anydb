//! LR1_10 regression tests: deterministic host errors fence the witness node and
//! clear queued events, while transient snapshot I/O errors remain retryable.

mod support;

use std::{
  cell::{Cell, RefCell},
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  DurableLog, HioFsDurableLog, SnapSpoolStore, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseStateMachine,
    host::{TAG_LEASE, WireJointSnapshot, WitnessLeaseHost, WitnessTopoSink},
    rpc::LeaseRpcResp,
  },
};
use anydb_spi_cluster::{DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey};
use anydb_spi_type::ShardId;
use crc32c_simd::crc32c;
use hio::{PlatDriver, current_driver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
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
struct RecordingSink {
  snapshots: Rc<Cell<u64>>,
  fenced_states: Rc<Cell<u64>>,
}

impl WitnessTopoSink for RecordingSink {
  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _lease_sm: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    Ok(())
  }

  fn on_snapshot(&self, _through: SpiSlot, _payload: Vec<u8>) -> SpiDriverResult<()> {
    self.snapshots.set(self.snapshots.get().saturating_add(1));
    Ok(())
  }

  fn on_config_changed(&self, _slot: SpiSlot) {}

  fn on_state(&self, _committed_slot: Option<SpiSlot>, fenced: bool) {
    if fenced {
      self
        .fenced_states
        .set(self.fenced_states.get().saturating_add(1));
    }
  }

  fn on_proposal_dropped(&self, _key: ValueKey, _reason: DropReason) {}
}

async fn seed_external_joint_snapshot<F: FsDriver + 'static>(driver: Rc<F>, dir: PathBuf) {
  let lease_bytes = LeaseStateMachine::new().try_export_snapshot().unwrap();
  let topo_bytes = vec![0x5A_u8; 96 * 1024];
  let payload = icode::encode(&WireJointSnapshot {
    lease_bytes: lease_bytes.as_slice(),
    topo_bytes: topo_bytes.as_slice(),
  });
  let mut log = HioFsDurableLog::open(driver, dir).await.unwrap();
  let _ = log.load().await.unwrap();

  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  let _ = rep.propose(b"seed-lr1-10".to_vec()).unwrap();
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
async fn lr1_10_corrupt_lease_command_fences_node_and_clears_queue() {
  let dir = make_tmp_dir("lr1_10_corrupt");
  let log = HioFsDurableLog::open(current_driver(), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let sink = RecordingSink::default();
  let fenced_cnt = Rc::clone(&sink.fenced_states);
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(Rc::clone(&node), sink)));

  // Inject an undecodable committed lease command payload.
  let _ = node
    .propose(vec![TAG_LEASE, 0xFF, 0xFF, 0xFF])
    .await
    .unwrap();
  for _ in 0..50 {
    if node.committed_slot().is_some() {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(node.committed_slot().is_some());

  host.borrow_mut().drain_events();
  assert!(node.is_fenced());
  assert!(fenced_cnt.get() >= 1);
  assert!(node.drain_events().is_empty());
  assert!(matches!(
    host.borrow().view_resp(ShardId(7)),
    LeaseRpcResp::Err(_)
  ));

  // Further proposals must fail closed and never enqueue events.
  assert!(node.propose(vec![TAG_LEASE, 0x01]).await.is_err());
  assert!(node.drain_events().is_empty());

  node.shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr1_10_transient_external_snapshot_io_error_does_not_latch() {
  let dir = make_tmp_dir("lr1_10_transient_io");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  seed_external_joint_snapshot(Rc::clone(&fault), dir.clone()).await;

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let sink = RecordingSink::default();
  let snap_cnt = Rc::clone(&sink.snapshots);
  let fenced_cnt = Rc::clone(&sink.fenced_states);
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(Rc::clone(&node), sink)));

  // First async drain hits a transient read I/O failure and must keep events queued.
  fault.update(|h| h.fail_read = true);
  WitnessLeaseHost::drain_events_async(&host).await;
  assert!(!node.is_fenced());
  assert_eq!(fenced_cnt.get(), 0);
  assert_eq!(snap_cnt.get(), 0);
  assert!(matches!(
    host.borrow().view_resp(ShardId(7)),
    LeaseRpcResp::View(_)
  ));

  // Clearing the fault lets the retried drain recover the external snapshot cleanly.
  fault.update(|h| h.fail_read = false);
  WitnessLeaseHost::drain_events_async(&host).await;
  assert!(!node.is_fenced());
  assert_eq!(snap_cnt.get(), 1);

  node.shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}
