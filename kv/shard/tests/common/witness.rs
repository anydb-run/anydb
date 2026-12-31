//! Witness cluster startup, networking, and partition simulation helpers.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{WitnessDriver, WitnessNetCfg, WitnessNode};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_type::NodeId;
use hio::{PlatDriver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::ConsensusCfg;

pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(25),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(25),
    ..WitnessNetCfg::default()
  }
}

pub struct SharedWitnessDriver(pub Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitnessDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(ProposalTicket {
      key: ValueKey {
        origin: NodeId(key.origin.0),
        incarnation: key.incarnation,
        seq: key.seq,
      },
      slot: Slot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.0.committed_slot().map(|s| Slot(s.0))
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    let _ = self
      .0
      .compact_through(quepaxa_io::Slot(through.0), state_byte.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(())
  }

  fn fence(&mut self) {
    self.0.fence();
  }

  fn is_fenced(&self) -> bool {
    self.0.is_fenced()
  }
}

pub async fn start_standalone_witness(
  id: RingNodeId,
  members: &[RingNodeId],
  log: CrashableMemLog,
  is_learner: bool,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let cfg_net = net_cfg();
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = if is_learner {
    WitnessDriver::open_learner(c_cfg, log, 0).await.unwrap()
  } else {
    WitnessDriver::open(c_cfg, log, 0).await.unwrap()
  };
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, cfg_net).unwrap()
}

pub async fn start_witness(
  id: RingNodeId,
  members: &[RingNodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  start_standalone_witness(id, members, log, false).await
}

pub fn wire_witnesses(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  members: &[RingNodeId],
) {
  let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.local_addr()).collect();
  for (i, n) in nodes.iter().enumerate() {
    for (j, &id) in members.iter().enumerate() {
      if i != j {
        n.try_set_peer_addr(id, addrs[j]).unwrap();
      }
    }
  }
}

pub fn set_isolated(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  members: &[RingNodeId],
  target: RingNodeId,
  isolated: bool,
) {
  for n in nodes {
    if n.self_id() == target {
      for &p in members {
        if p != target {
          n.set_peer_blocked(p, isolated);
        }
      }
    } else {
      n.set_peer_blocked(target, isolated);
    }
  }
}
