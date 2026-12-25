//! Shared lightweight `c02` node harness and timeout polling helpers.

use std::{
  cell::Cell,
  env::temp_dir,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{FsDurableLog, WitnessDriver, WitnessNetCfg, WitnessNode};
use hio::{PlatDriver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Slot};

const SNAP_QUEUE_BUDGET: usize = 32 * 1024;
const SNAP_CHUNK_BYTE: usize = 8 * 1024;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub fn make_temp_dir(tag: &str, node_id: u64) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_nanos();
  let dir = temp_dir().join(format!("anydb_c02_{tag}_n{node_id}_{nanos}_{seq}"));
  fs::create_dir_all(&dir).unwrap();
  dir
}

pub struct TempDirGuard(pub Vec<PathBuf>);

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    for dir in &self.0 {
      let _ = fs::remove_dir_all(dir);
    }
  }
}

pub fn test_net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(25),
    rpc_timeout: Duration::from_millis(400),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(30),
    snap_timeout: Duration::from_secs(5),
    snap_chunk_byte: SNAP_CHUNK_BYTE,
    max_snap_queue_bytes: SNAP_QUEUE_BUDGET,
    max_snap_total_bytes: 4 * 1024 * 1024,
    max_catchup_batch_bytes: 16 * 1024,
    max_peer_queue_bytes: 512 * 1024,
    ..WitnessNetCfg::default()
  }
}

pub fn make_cfg(self_id: NodeId, members: &[NodeId]) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  }
}

pub async fn start_node(
  id: NodeId,
  members: &[NodeId],
  dir: PathBuf,
  net_cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, FsDurableLog> {
  let log = FsDurableLog::open_current(dir).await.unwrap();
  let driver = WitnessDriver::open(make_cfg(id, members), log, 0)
    .await
    .unwrap();
  start_node_driver(id, driver, net_cfg)
}

pub fn start_node_driver(
  id: NodeId,
  driver: WitnessDriver<FsDurableLog>,
  net_cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, FsDurableLog> {
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net_cfg.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net_cfg.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, net_cfg).unwrap()
}

pub fn wire_all_addrs(nodes: &[WitnessNode<PlatDriver, FsDurableLog>]) {
  let addrs: Vec<(NodeId, SocketAddr)> = nodes
    .iter()
    .map(|n| (n.self_id(), n.local_addr()))
    .collect();
  for node in nodes {
    for &(peer_id, addr) in &addrs {
      if peer_id != node.self_id() {
        node.try_set_peer_addr(peer_id, addr).unwrap();
      }
    }
  }
}

pub async fn wait_until_committed(
  nodes: &[WitnessNode<PlatDriver, FsDurableLog>],
  indices: &[usize],
  target: Slot,
  timeout: Duration,
) {
  let deadline = Instant::now() + timeout;
  loop {
    let all_done = indices
      .iter()
      .all(|&idx| nodes[idx].committed_slot().is_some_and(|s| s >= target));
    if all_done {
      return;
    }
    if Instant::now() >= deadline {
      let state: Vec<(u64, Option<Slot>)> = indices
        .iter()
        .map(|&idx| (nodes[idx].self_id().0, nodes[idx].committed_slot()))
        .collect();
      panic!("timed out waiting for {target:?}, observed: {state:?}");
    }
    sleep(Duration::from_millis(20)).await;
  }
}
