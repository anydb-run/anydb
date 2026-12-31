use std::{
  fs,
  net::SocketAddr,
  path::PathBuf,
  result::Result as StdResult,
  thread::{Builder as ThreadBuilder, JoinHandle},
};

use anydb_srv::{
  config::DaemonCfg, error::Error as SrvError, role::NodeRole,
  server::run_generic_topology_until_unpinned,
};
use hio_chan::{CloseHandle, mpmc};

use super::{
  DataNodeSpec, NodeRoleSpec, WitnessSpec, data_cfg, unique_dir, wait_witness_ready, witness_cfg,
};

/// Handle to a node running [`anydb_srv::server::run_generic_topology_until_unpinned`] on a thread.
pub(crate) struct RunningNode {
  stop: CloseHandle<mpmc::Null>,
  handle: JoinHandle<StdResult<(), SrvError>>,
}

impl RunningNode {
  /// Closes the stop channel and waits for the node thread to finish.
  pub(crate) fn shutdown(self) {
    drop(self.stop);
    self.handle.join().expect("join node").expect("node run");
  }
}

pub(crate) fn spawn_8m<F, T>(f: F) -> JoinHandle<T>
where
  F: FnOnce() -> T + Send + 'static,
  T: Send + 'static,
{
  ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(f)
    .expect("spawn 8m thread")
}

pub(crate) fn spawn_node(cfg: DaemonCfg) -> RunningNode {
  let (stop, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn node");
  RunningNode { stop, handle }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ShutdownTier {
  /// Data/client nodes and consensus learners, which rely on voting witnesses during drain probes.
  DataOrLearner,
  /// Co-located data + consensus voters that host local witnesses while serving data roles.
  ColocatedVoter,
  /// Pure consensus witnesses that must outlive data nodes so drain probes succeed.
  PureWitnessVoter,
}

impl ShutdownTier {
  fn from_cfg(cfg: &DaemonCfg) -> Self {
    let has_consensus = cfg.node.enabled_role_li.contains(&NodeRole::Consensus);
    if !has_consensus || cfg.node.consensus_learner {
      Self::DataOrLearner
    } else if cfg.node.enabled_role_li.len() == 1 {
      Self::PureWitnessVoter
    } else {
      Self::ColocatedVoter
    }
  }
}

/// Owns the nodes and temporary directories of one in-process test cluster.
pub(crate) struct TestCluster {
  nodes: Vec<(ShutdownTier, RunningNode)>,
  dirs: Vec<PathBuf>,
}

impl TestCluster {
  pub(crate) fn new() -> Self {
    Self {
      nodes: Vec::new(),
      dirs: Vec::new(),
    }
  }

  pub(crate) fn add(&mut self, cfg: DaemonCfg, dir: PathBuf) {
    let tier = ShutdownTier::from_cfg(&cfg);
    self.nodes.push((tier, spawn_node(cfg)));
    self.dirs.push(dir);
  }

  pub(crate) fn add_witness(
    &mut self,
    id: u32,
    tag: &str,
    peer_base: SocketAddr,
    spec: WitnessSpec,
  ) {
    let dir = unique_dir(tag);
    let sock = dir.join("admin.sock");
    let cfg = witness_cfg(
      id,
      &dir,
      peer_base,
      spec.peers,
      spec.learner,
      spec.shard_count,
    );
    self.add(cfg, dir);
    wait_witness_ready(&sock);
  }

  pub(crate) fn add_data(&mut self, tag: &str, id: u32, peer_base: SocketAddr, spec: DataNodeSpec) {
    let dir = unique_dir(tag);
    self.add(data_cfg(id, &dir, peer_base, spec), dir);
  }

  /// Spawns a node built from `spec` and returns its admin listen address.
  pub(crate) fn add_roles(
    &mut self,
    tag: &str,
    spec: &NodeRoleSpec,
    id: u32,
    peer_base: SocketAddr,
    node: DataNodeSpec,
  ) -> SocketAddr {
    let dir = unique_dir(tag);
    let cfg = spec.build(id, &dir, peer_base, node);
    let admin = cfg.admin_listen;
    self.add(cfg, dir);
    admin
  }

  /// Stops data/learner nodes before co-located voters and pure consensus witnesses
  /// so `cluster drain probe` always reaches a live witness before quorum teardown.
  pub(crate) fn shutdown(self) {
    let mut data_or_learner = Vec::new();
    let mut colocated_voter = Vec::new();
    let mut pure_witness_voter = Vec::new();
    for (tier, node) in self.nodes {
      match tier {
        ShutdownTier::DataOrLearner => data_or_learner.push(node),
        ShutdownTier::ColocatedVoter => colocated_voter.push(node),
        ShutdownTier::PureWitnessVoter => pure_witness_voter.push(node),
      }
    }
    for tier_nodes in [data_or_learner, colocated_voter, pure_witness_voter] {
      let mut handle_li = Vec::with_capacity(tier_nodes.len());
      for RunningNode { stop, handle } in tier_nodes {
        drop(stop);
        handle_li.push(handle);
      }
      for h in handle_li {
        h.join().expect("join node").expect("node run");
      }
    }
    for d in self.dirs {
      let _ = fs::remove_dir_all(d);
    }
  }
}
