//! Multi-node witness and shard lease test harness.

use core::cell::Cell;
use std::{fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_consensus::WitnessNode;
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::NodeId;
use hio::PlatDriver;
use memento_hash::NodeId as RingNodeId;

use super::{
  mgr::make_mgr,
  witness::{SharedWitnessDriver, set_isolated, start_witness, wire_witnesses},
};

pub struct ClusterLeaseHarness {
  pub members: Vec<NodeId>,
  pub ring_members: Vec<RingNodeId>,
  logs: Vec<CrashableMemLog>,
  pub nodes: Vec<Rc<WitnessNode<PlatDriver, CrashableMemLog>>>,
  pub clock_ms: Rc<Cell<u64>>,
  dirs: Vec<PathBuf>,
}

impl ClusterLeaseHarness {
  pub async fn start(node_cnt: u64) -> Self {
    let members: Vec<NodeId> = (1..=node_cnt).map(NodeId).collect();
    let ring_members: Vec<RingNodeId> = (1..=node_cnt).map(RingNodeId).collect();
    let mut logs = Vec::with_capacity(members.len());
    let mut nodes = Vec::with_capacity(members.len());
    for &id in &ring_members {
      let log = CrashableMemLog::new();
      logs.push(log.clone());
      nodes.push(Rc::new(start_witness(id, &ring_members, log).await));
    }
    wire_witnesses(&nodes, &ring_members);
    Self {
      members,
      ring_members,
      logs,
      nodes,
      clock_ms: Rc::new(Cell::new(1_000)),
      dirs: Vec::new(),
    }
  }

  pub async fn restart_node(&mut self, node_idx: usize) {
    let old = self.nodes[node_idx].clone();
    old.shutdown().await;
    drop(old);
    let restarted = Rc::new(
      start_witness(
        self.ring_members[node_idx],
        &self.ring_members,
        self.logs[node_idx].clone(),
      )
      .await,
    );
    self.nodes[node_idx] = restarted;
    wire_witnesses(&self.nodes, &self.ring_members);
  }

  pub async fn make_client<O: ObjStore + Clone + 'static>(
    &mut self,
    tag: &str,
    node_idx: usize,
    obj: O,
    ttl_ms: u64,
    quorum_timeout: Duration,
  ) -> ShardLeaseClient<O, PlatDriver, HybridCache<PlatDriver>, SharedWitnessDriver> {
    let (dir, mgr) = make_mgr(
      tag,
      self.members[node_idx],
      ttl_ms,
      obj,
      Rc::clone(&self.clock_ms),
    )
    .await;
    self.dirs.push(dir);
    ShardLeaseClient::new(mgr, SharedWitnessDriver(Rc::clone(&self.nodes[node_idx])))
      .with_event_notify(self.nodes[node_idx].event_notify())
      .with_quorum_timeout(quorum_timeout)
  }

  pub fn set_isolated(&self, node: NodeId, isolated: bool) {
    set_isolated(
      &self.nodes,
      &self.ring_members,
      RingNodeId(node.0),
      isolated,
    );
  }

  pub async fn shutdown(self) {
    for n in self.nodes {
      n.shutdown().await;
    }
    for d in self.dirs {
      let _ = fs::remove_dir_all(&d);
    }
  }
}
