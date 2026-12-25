//! Shared test fixture for `WitnessLeaseHost` and `LeaseStateMachine` integration tests.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode, lease_sm::host::WitnessTopoSink,
};
use anydb_spi_cluster::{DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
use hio::{MockRuntime, mock::MockDriver};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId;
use quepaxa_io::ConsensusCfg;

pub struct NoopTopoSink;

impl WitnessTopoSink for NoopTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) {}
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(&self, _slot: SpiSlot, _payload: Vec<u8>) {}
  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub async fn start_single_witness(
  log: CrashableMemLog,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(10),
    max_pending_persist_batches: 1024,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, 1);
  Rc::new(
    WitnessNode::start(
      driver,
      PlainEndpoint::bind(
        net_core.clone(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        net_core,
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      cfg_net,
    )
    .unwrap(),
  )
}

pub fn new_mock_runtime() -> MockRuntime {
  MockRuntime::new().unwrap()
}
