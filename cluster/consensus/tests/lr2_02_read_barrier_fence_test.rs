//! LR2_02 regression tests: linearizable read barriers fail closed on transient
//! external snapshot I/O errors and fenced witness nodes.

mod support;

use std::{
  cell::{Cell, RefCell},
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  rc::Rc,
};

use anydb_cluster_consensus::{
  DurableLog, HioFsDurableLog, SnapSpoolStore, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseStateMachine,
    host::{WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_spi_cluster::{DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey};
use crc32c_simd::crc32c;
use hio::{PlatDriver, current_driver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::AbortSource;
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
struct NoopSink;

impl WitnessTopoSink for NoopSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    Ok(())
  }

  fn on_config_changed(&self, _slot: SpiSlot) {}

  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    Ok(())
  }

  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}

  fn on_proposal_dropped(&self, _key: ValueKey, _reason: DropReason) {}
}

async fn seed_external_joint_snapshot<F: FsDriver + 'static>(
  driver: Rc<F>,
  dir: PathBuf,
  lease_bytes: &[u8],
) {
  let topo_bytes = vec![0x42_u8; 96 * 1024];
  let payload = icode::encode(&WireJointSnapshot {
    lease_bytes,
    topo_bytes: topo_bytes.as_slice(),
  });
  let mut log = HioFsDurableLog::open(driver, dir).await.unwrap();
  let _ = log.load().await.unwrap();

  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  let _ = rep.propose(b"seed-lr2-02".to_vec()).unwrap();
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
async fn lr2_02_transient_snap_io_propagates_to_sync_view_and_verify() {
  let dir = make_tmp_dir("lr2_02_transient");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let empty_lease = LeaseStateMachine::new().try_export_snapshot().unwrap();
  seed_external_joint_snapshot(Rc::clone(&fault), dir.clone(), &empty_lease).await;

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
    Rc::clone(&node),
    NoopSink,
  )));
  let abort = AbortSource::new();
  let stop_tok = abort.token();

  // While external snapshot reads hit transient I/O errors, linearizable reads must fail closed.
  fault.update(|h| h.fail_read = true);
  let view_err = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::View {
      shard: 7,
      sync: true,
    },
    &stop_tok,
  )
  .await;
  assert!(
    matches!(view_err, LeaseRpcResp::Err(WireLeaseErr::Io(_))),
    "expected transient Io error on sync View, got {view_err:?}"
  );

  let verify_err = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::Verify {
      shard: 7,
      owner: 1,
      epoch: 1,
      expected_gen: 1,
    },
    &stop_tok,
  )
  .await;
  assert!(
    matches!(verify_err, LeaseRpcResp::Err(WireLeaseErr::Io(_))),
    "expected transient Io error on Verify, got {verify_err:?}"
  );
  assert!(!node.is_fenced());

  // Clearing the fault lets the next sync View recover and succeed without latching.
  fault.update(|h| h.fail_read = false);
  let view_ok = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::View {
      shard: 7,
      sync: true,
    },
    &stop_tok,
  )
  .await;
  assert!(matches!(view_ok, LeaseRpcResp::View(None)));

  drop(host);
  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_02_empty_high_water_zero_and_fenced_verify_fail_closed() {
  let dir = make_tmp_dir("lr2_02_fence");
  let log = HioFsDurableLog::open(current_driver(), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
    Rc::clone(&node),
    NoopSink,
  )));
  let abort = AbortSource::new();
  let stop_tok = abort.token();

  // Empty log (high_water == 0) must allow sync View cleanly.
  let empty_view = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::View {
      shard: 1,
      sync: true,
    },
    &stop_tok,
  )
  .await;
  assert!(matches!(empty_view, LeaseRpcResp::View(None)));

  // Publish a valid lease, then fence the witness node directly.
  assert!(matches!(
    WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff { shard: 1, owner: 1 },
      &stop_tok,
    )
    .await,
    LeaseRpcResp::Grant { epoch: 1, .. }
  ));
  assert!(matches!(
    WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Publish {
        shard: 1,
        owner: 1,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &stop_tok,
    )
    .await,
    LeaseRpcResp::Grant { seq: 1, .. }
  ));

  node.fence();
  let verify_fenced = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::Verify {
      shard: 1,
      owner: 1,
      epoch: 1,
      expected_gen: 1,
    },
    &stop_tok,
  )
  .await;
  assert_eq!(verify_fenced, LeaseRpcResp::Err(WireLeaseErr::Fenced));

  let view_fenced = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::View {
      shard: 1,
      sync: true,
    },
    &stop_tok,
  )
  .await;
  assert_eq!(view_fenced, LeaseRpcResp::Err(WireLeaseErr::Fenced));

  // Verify clean shutdown completes promptly.
  drop(host);
  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}
