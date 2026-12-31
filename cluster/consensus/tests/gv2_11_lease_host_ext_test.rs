//! GV2_11 Gate 2 regression tests: `WitnessLeaseHost` async external snapshot
//! recovery with forward commit progress, and `WitnessNode::drain_events_async`
//! zero-loss restoration on read error and mid-await cancellation.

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
    host::{WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_spi_cluster::{
  ConsensusEvent, DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot,
  ValueKey as SpiValueKey,
};
use anydb_spi_type::ShardId;
use crc32c_simd::crc32c;
use hio::{
  PlatDriver, current_driver, current_net_core,
  time::{sleep, timeout},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::{AbortSource, Notify};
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
struct RecordingLeaseTopoSink {
  snapshots: Rc<Cell<u64>>,
  commits: Rc<Cell<u64>>,
  configs: Rc<Cell<u64>>,
  fenced_states: Rc<Cell<u64>>,
}

impl WitnessTopoSink for RecordingLeaseTopoSink {
  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _lease_sm: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    self.commits.set(self.commits.get().saturating_add(1));
    Ok(())
  }

  fn on_snapshot(&self, _through: SpiSlot, _payload: Vec<u8>) -> SpiDriverResult<()> {
    self.snapshots.set(self.snapshots.get().saturating_add(1));
    Ok(())
  }

  fn on_config_changed(&self, _slot: SpiSlot) {
    self.configs.set(self.configs.get().saturating_add(1));
  }

  fn on_state(&self, _committed_slot: Option<SpiSlot>, fenced: bool) {
    if fenced {
      self
        .fenced_states
        .set(self.fenced_states.get().saturating_add(1));
    }
  }

  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

async fn seed_external_joint_snapshot<F: FsDriver + 'static>(
  driver: Rc<F>,
  dir: PathBuf,
  topo_pad_bytes: usize,
) {
  let lease_bytes = LeaseStateMachine::new().try_export_snapshot().unwrap();
  let topo_bytes = vec![0xA5_u8; topo_pad_bytes];
  let payload = icode::encode(&WireJointSnapshot {
    lease_bytes: lease_bytes.as_slice(),
    topo_bytes: topo_bytes.as_slice(),
  });
  let mut log = HioFsDurableLog::open(driver, dir).await.unwrap();
  let _ = log.load().await.unwrap();

  let mut rep = Replica::new(solo_cfg(NodeId(1))).unwrap();
  let _ = rep.propose(b"seed-joint".to_vec()).unwrap();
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
async fn gv2_11_lease_host_recovers_external_snapshot_and_advances_commits() {
  let dir = make_tmp_dir("gv2_11_host_ext");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  seed_external_joint_snapshot(Rc::clone(&fault), dir.clone(), 128 * 1024).await;

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let drv = WitnessDriver::open(solo_cfg(NodeId(1)), log, 1)
    .await
    .unwrap();
  let node = Rc::new(start_solo_node(drv));

  let sink = RecordingLeaseTopoSink::default();
  let snap_cnt = Rc::clone(&sink.snapshots);
  let commit_cnt = Rc::clone(&sink.commits);
  let cfg_cnt = Rc::clone(&sink.configs);
  let fenced_cnt = Rc::clone(&sink.fenced_states);
  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(Rc::clone(&node), sink)));

  // Async drain recovers the external snapshot and unlocks subsequent lease commits.
  WitnessLeaseHost::drain_events_async(&host).await;
  assert_eq!(snap_cnt.get(), 1);
  assert_eq!(commit_cnt.get(), 0);
  assert_eq!(cfg_cnt.get(), 0);
  assert_eq!(fenced_cnt.get(), 0);

  let abort = AbortSource::new();
  let stop_tok = abort.token();
  let resp = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::BeginHandoff { shard: 7, owner: 1 },
    &stop_tok,
  )
  .await;
  assert!(
    matches!(resp, LeaseRpcResp::Grant { owner: 1, .. }),
    "expected lease handoff commit to succeed after external snapshot recovery, got {resp:?}"
  );

  let view = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::View {
      shard: 7,
      sync: true,
    },
    &stop_tok,
  )
  .await;
  assert!(matches!(view, LeaseRpcResp::View(_)));

  // Verify sync drain_events exposes explicit error when an external snapshot is pending.
  let dir_sync = make_tmp_dir("gv2_11_host_sync_err");
  seed_external_joint_snapshot(Rc::clone(&fault), dir_sync.clone(), 96 * 1024).await;
  let log_sync = HioFsDurableLog::open(Rc::clone(&fault), dir_sync.clone())
    .await
    .unwrap();
  let drv_sync = WitnessDriver::open(solo_cfg(NodeId(1)), log_sync, 1)
    .await
    .unwrap();
  let node_sync = Rc::new(start_solo_node(drv_sync));
  let mut host_sync =
    WitnessLeaseHost::new(Rc::clone(&node_sync), RecordingLeaseTopoSink::default());
  host_sync.drain_events();
  assert!(matches!(
    host_sync.view_resp(ShardId(1)),
    LeaseRpcResp::Err(WireLeaseErr::Internal(_))
  ));

  drop(host);
  Rc::try_unwrap(node).ok().unwrap().shutdown().await;
  drop(host_sync);
  Rc::try_unwrap(node_sync).ok().unwrap().shutdown().await;
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&dir_sync);
}

#[hio::test]
async fn gv2_11_drain_events_async_preserves_ready_events_on_err_and_cancel() {
  let dirs = [
    make_tmp_dir("gv2_11_keep_n1"),
    make_tmp_dir("gv2_11_keep_n2"),
    make_tmp_dir("gv2_11_keep_n3"),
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
  let make_c_cfg = |id: NodeId| ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  };
  let start_ep = |id: NodeId, drv_log: WitnessDriver<_>| {
    let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
    WitnessNode::start(
      drv_log,
      PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(net_cfg.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(net_cfg.connect_timeout),
      )
      .unwrap(),
      net_cfg.clone(),
    )
    .unwrap()
  };

  let n1 = start_ep(
    NodeId(1),
    WitnessDriver::open(
      make_c_cfg(NodeId(1)),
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
  );
  let n2 = start_ep(
    NodeId(2),
    WitnessDriver::open(
      make_c_cfg(NodeId(2)),
      HioFsDurableLog::open(Rc::clone(&fault2), dirs[1].clone())
        .await
        .unwrap(),
      0,
    )
    .await
    .unwrap(),
  );
  let n3 = start_ep(
    NodeId(3),
    WitnessDriver::open(
      make_c_cfg(NodeId(3)),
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
  );

  let nodes = [&n1, &n2, &n3];
  for (i, a) in nodes.iter().enumerate() {
    for (j, b) in nodes.iter().enumerate() {
      if i != j {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  // Commit slot 0 across all 3 nodes so `n2` holds `Ready(Commit(0))` un-drained.
  n1.propose(b"before-ext-snap".to_vec()).await.unwrap();
  let dl0 = Instant::now() + Duration::from_secs(5);
  while n2.committed_slot() < Some(Slot(0)) || n3.committed_slot() < Some(Slot(0)) {
    assert!(Instant::now() < dl0, "slot 0 commit timed out");
    sleep(Duration::from_millis(10)).await;
  }

  // Isolate n2, advance slot 1 + compact 128 KiB external snapshot on n1+n3.
  n1.set_peer_blocked(NodeId(2), true);
  n3.set_peer_blocked(NodeId(2), true);
  n2.set_peer_blocked(NodeId(1), true);
  n2.set_peer_blocked(NodeId(3), true);

  n1.propose(b"slot-1-covered".to_vec()).await.unwrap();
  let dl1 = Instant::now() + Duration::from_secs(5);
  while n1.committed_slot() < Some(Slot(1)) || n3.committed_slot() < Some(Slot(1)) {
    assert!(Instant::now() < dl1, "slot 1 commit timed out");
    sleep(Duration::from_millis(10)).await;
  }
  let snap_payload = vec![0x5C_u8; 128 * 1024 + 17];
  n1.compact_through(Slot(1), snap_payload.clone())
    .await
    .unwrap();
  n3.compact_through(Slot(1), snap_payload.clone())
    .await
    .unwrap();

  // Reconnect n2 so it installs ExternalSnapshot(Slot(1)) AFTER Ready(Commit(0)).
  n1.set_peer_blocked(NodeId(2), false);
  n3.set_peer_blocked(NodeId(2), false);
  n2.set_peer_blocked(NodeId(1), false);
  n2.set_peer_blocked(NodeId(3), false);
  let dl_snap = Instant::now() + Duration::from_secs(8);
  while n2.last_snapshot_meta().is_none() {
    assert!(Instant::now() < dl_snap, "n2 external snapshot timed out");
    sleep(Duration::from_millis(10)).await;
  }

  // 0. Sync try_drain_events must reject atomically without popping preceding Ready(Commit(0)).
  assert!(matches!(
    n2.try_drain_events(),
    Err(DriverErr::InvalidState(_))
  ));

  // 1. Inject Err on ExternalSnapshot read: preceding Ready(Commit(0)) must NOT be lost.
  fault2.update(|h| h.fail_read = true);
  assert!(matches!(
    n2.drain_events_async().await,
    Err(DriverErr::Io(_))
  ));
  fault2.update(|h| h.fail_read = false);

  // 2. Cancel drain_events_async mid-await while reading ExternalSnapshot: zero event loss.
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  fault2.update(|h| {
    h.pause_read = Some((Rc::clone(&entered), Rc::clone(&release)));
  });
  let cancel_res = timeout(Duration::from_millis(20), n2.drain_events_async()).await;
  assert!(
    cancel_res.is_err(),
    "expected pause_read to force timeout cancel"
  );
  release.notify_one();

  // 3. Retry drain_events_async: both Ready(Commit(0)) and Snapshot(Slot(1)) arrive in order.
  let events = n2.drain_events_async().await.unwrap();
  assert_eq!(
    events.len(),
    2,
    "expected Commit(0) + Snapshot(1), got {events:?}"
  );
  assert!(matches!(
    &events[0],
    ConsensusEvent::Commit(entry) if entry.slot == SpiSlot(0) && entry.payload == b"before-ext-snap"
  ));
  assert!(matches!(
    &events[1],
    ConsensusEvent::Snapshot {
      through: SpiSlot(1),
      state_byte,
    } if *state_byte == snap_payload
  ));

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  for d in dirs {
    let _ = fs::remove_dir_all(d);
  }
}
