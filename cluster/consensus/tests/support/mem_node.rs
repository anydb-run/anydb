//! Shared in-memory `WitnessNode` constructors and network config helpers for tests.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_cluster_consensus::{CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode};
use hio::PlatDriver;
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::ConsensusCfg;

pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(25),
    ..WitnessNetCfg::default()
  }
}

pub fn cluster_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

pub async fn start_mem_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_mem_node_with_driver(id, members, log, net_cfg(), hio::current_net_core()).await
}

pub async fn start_mem_node_with_driver<D: UdpDriver + 'static>(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
  net_core: NetCore<D>,
) -> WitnessNode<D, CrashableMemLog> {
  let driver = WitnessDriver::open(cluster_cfg(id, members), log, 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  WitnessNode::start(
    driver,
    PlainEndpoint::bind(
      net_core.clone(),
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg.connect_timeout),
    )
    .unwrap(),
    PlainEndpoint::bind(
      net_core,
      loopback(),
      PlainCfg::new(route)
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(cfg.connect_timeout),
    )
    .unwrap(),
    cfg,
  )
  .unwrap()
}
