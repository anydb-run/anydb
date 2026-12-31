//! Shared harness helpers for `c02_reconfig_lifecycle` integration tests.

use hio_rpc::MsgKind;
mod common;

use std::{
  cell::Cell,
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  EnvelopeAck, FsDurableLog, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, WitnessDriver, WitnessNetCfg,
  WitnessNode,
};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot, ValueKey as SpiValueKey};
pub use common::{
  TempDirGuard, loopback, make_temp_dir, start_node, test_net_cfg, wait_until_committed,
  wire_all_addrs,
};
use common::{make_cfg, start_node_driver};
use hio::{PlatDriver, time::sleep};
use hio_quic_plain::PlainStream;
use hio_rpc::{CallCtx, RpcFrame, RpcHandler, RpcResult};
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{Slot, VoterConfig, VoterPhase};

const SNAP_QUEUE_BUDGET: usize = 32 * 1024;

pub async fn start_learner_node(
  id: NodeId,
  genesis_members: &[NodeId],
  dir: PathBuf,
  net_cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, FsDurableLog> {
  let log = FsDurableLog::open_current(dir).await.unwrap();
  let driver = WitnessDriver::open_learner(make_cfg(id, genesis_members), log, 0)
    .await
    .unwrap();
  start_node_driver(id, driver, net_cfg)
}

pub fn set_partition(
  nodes: &[WitnessNode<PlatDriver, FsDurableLog>],
  majority_cnt: usize,
  blocked: bool,
) {
  for (i, a) in nodes.iter().enumerate() {
    for (j, b) in nodes.iter().enumerate() {
      let a_maj = i < majority_cnt;
      let b_maj = j < majority_cnt;
      if a_maj != b_maj {
        a.set_peer_blocked(b.self_id(), blocked);
      }
    }
  }
}

pub async fn wait_single_cfg(
  node: &WitnessNode<PlatDriver, FsDurableLog>,
  expected_voters: &[NodeId],
  timeout: Duration,
) -> VoterConfig {
  let mut want = expected_voters.to_vec();
  want.sort_by_key(|id| id.0);
  let deadline = Instant::now() + timeout;
  loop {
    let cfg = node.committed_cfg();
    if let VoterPhase::Single { ref voter_li } = cfg.phase
      && voter_li == &want
    {
      return cfg;
    }
    assert!(
      Instant::now() < deadline,
      "timed out waiting for {want:?} on {:?}, committed={:?}, peers={:?}, current: {:?}, stats={:?}",
      node.self_id(),
      node.committed_slot(),
      node.comm_peer_li(),
      cfg,
      node.stats()
    );
    sleep(Duration::from_millis(20)).await;
  }
}

pub async fn wait_peer_tasks(
  node: &WitnessNode<PlatDriver, FsDurableLog>,
  expected: usize,
  timeout: Duration,
) {
  let deadline = Instant::now() + timeout;
  loop {
    let st = node.stats();
    if st.active_peer_count == expected && st.active_peer_tasks == expected {
      return;
    }
    assert!(
      Instant::now() < deadline,
      "timed out waiting peer tasks == {expected} on {:?}: count={}, tasks={}",
      node.self_id(),
      st.active_peer_count,
      st.active_peer_tasks
    );
    sleep(Duration::from_millis(20)).await;
  }
}

pub async fn wait_outbox_zero(node: &WitnessNode<PlatDriver, FsDurableLog>, timeout: Duration) {
  let deadline = Instant::now() + timeout;
  loop {
    let st = node.stats();
    if st.cur_outbox_bytes == 0 {
      return;
    }
    assert!(
      Instant::now() < deadline,
      "timed out waiting outbox == 0 on {:?}: cur_outbox_bytes={}",
      node.self_id(),
      st.cur_outbox_bytes
    );
    sleep(Duration::from_millis(5)).await;
  }
}

#[derive(Clone)]
pub struct StallSnapHandler {
  pub snap_started: Rc<Cell<bool>>,
}

impl RpcHandler<PlatDriver> for StallSnapHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id == M_SNAP_STREAM {
      self.snap_started.set(true);
      sleep(Duration::from_secs(10)).await;
      return Ok(());
    }
    let ack = hio_rpc::encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    hio_rpc::write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}

fn deterministic_state(len: usize, seed: u8) -> Vec<u8> {
  (0..len)
    .map(|i| {
      seed
        .wrapping_add((i as u8).wrapping_mul(31))
        .wrapping_add((i >> 8) as u8)
    })
    .collect()
}

pub async fn run_cluster_partition_restart_scenario(
  tag: &str,
  total: usize,
  majority_cnt: usize,
  snap_bytes: usize,
) {
  let members: Vec<NodeId> = (1..=total as u64).map(NodeId).collect();
  let dirs: Vec<PathBuf> = members.iter().map(|id| make_temp_dir(tag, id.0)).collect();
  let _guard = TempDirGuard(dirs.clone());
  let net_cfg = test_net_cfg();

  let mut nodes = Vec::with_capacity(total);
  for (&id, dir) in members.iter().zip(dirs.iter()) {
    nodes.push(start_node(id, &members, dir.clone(), net_cfg.clone()).await);
  }
  wire_all_addrs(&nodes);

  let all_idx: Vec<usize> = (0..total).collect();
  let maj_idx: Vec<usize> = (0..majority_cnt).collect();
  let min_idx: Vec<usize> = (majority_cnt..total).collect();

  for s in 0..=2_u64 {
    nodes[0]
      .propose(format!("{tag}-init-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &all_idx, Slot(2), Duration::from_secs(10)).await;
  type CommitMap = HashMap<u64, (SpiValueKey, Vec<u8>)>;
  let mut commits_by_node: Vec<CommitMap> = (0..total).map(|_| HashMap::new()).collect();
  let drain_commits =
    |node: &WitnessNode<PlatDriver, FsDurableLog>, out: &mut CommitMap| -> Vec<ConsensusEvent> {
      let events = node.drain_events();
      for ev in &events {
        if let ConsensusEvent::Commit(c) = ev {
          out.insert(c.slot.0, (c.key, c.payload.clone()));
        }
      }
      events
    };
  for &idx in &all_idx {
    let _ = drain_commits(&nodes[idx], &mut commits_by_node[idx]);
  }
  for s in 0..=2_u64 {
    let expected = commits_by_node[0].get(&s).cloned().unwrap();
    for &idx in &all_idx[1..] {
      assert_eq!(commits_by_node[idx].get(&s).cloned().unwrap(), expected);
    }
  }

  set_partition(&nodes, majority_cnt, true);
  let minority_before = nodes[majority_cnt].committed_slot();
  nodes[majority_cnt]
    .propose(format!("{tag}-minority-blocked").into_bytes())
    .await
    .unwrap();
  sleep(Duration::from_millis(260)).await;
  for &idx in &min_idx {
    assert_eq!(
      nodes[idx].committed_slot(),
      minority_before,
      "minority node {} must not commit while partitioned",
      nodes[idx].self_id().0
    );
  }

  for s in 3..=8_u64 {
    nodes[0]
      .propose(format!("{tag}-maj-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &maj_idx, Slot(8), Duration::from_secs(10)).await;

  let snap_payload = deterministic_state(snap_bytes, total as u8);
  for &idx in &maj_idx {
    let snap = nodes[idx]
      .compact_through(Slot(6), snap_payload.clone())
      .await
      .unwrap();
    assert!(snap.verify());
    assert_eq!(snap.through_slot, Slot(6));
  }

  for s in 9..=11_u64 {
    nodes[0]
      .propose(format!("{tag}-post-{s}").into_bytes())
      .await
      .unwrap();
  }
  wait_until_committed(&nodes, &maj_idx, Slot(11), Duration::from_secs(10)).await;

  let restart_idx = total - 1;
  let restart_id = nodes[restart_idx].self_id();
  nodes[restart_idx].shutdown().await;
  let restarted = start_node(
    restart_id,
    &members,
    dirs[restart_idx].clone(),
    net_cfg.clone(),
  )
  .await;
  nodes[restart_idx] = restarted;
  wire_all_addrs(&nodes);

  set_partition(&nodes, majority_cnt, false);
  wait_until_committed(&nodes, &all_idx, Slot(11), Duration::from_secs(12)).await;

  for &idx in &maj_idx {
    let _ = drain_commits(&nodes[idx], &mut commits_by_node[idx]);
  }
  for &idx in &min_idx {
    let snap = nodes[idx]
      .last_snapshot_async()
      .await
      .unwrap()
      .expect("rejoined minority node must install snapshot");
    assert!(snap.verify());
    assert_eq!(snap.through_slot, Slot(6));
    assert_eq!(snap.state_byte, snap_payload);
    let events = nodes[idx].drain_events_async().await.unwrap();
    for ev in &events {
      if let ConsensusEvent::Commit(c) = ev {
        commits_by_node[idx].insert(c.slot.0, (c.key, c.payload.clone()));
      }
    }
    assert!(
      events.iter().any(|ev| matches!(
        ev,
        ConsensusEvent::Snapshot {
          through: SpiSlot(6),
          state_byte,
        } if state_byte == &snap_payload
      )),
      "node {} did not deliver snapshot state_byte to upper state machine",
      nodes[idx].self_id().0
    );
  }

  for s in 7..=11_u64 {
    let expected = commits_by_node[0].get(&s).cloned().unwrap();
    for &idx in &all_idx[1..] {
      assert_eq!(
        commits_by_node[idx].get(&s).cloned().unwrap(),
        expected,
        "slot {s} mismatch on node {}",
        nodes[idx].self_id().0
      );
    }
  }

  for node in &nodes {
    let stats = node.stats();
    assert!(
      stats.peak_snap_queue_bytes <= SNAP_QUEUE_BUDGET,
      "node {} peak_snap_queue_bytes {} exceeded budget {}",
      node.self_id().0,
      stats.peak_snap_queue_bytes,
      SNAP_QUEUE_BUDGET
    );
    assert_eq!(
      stats.cur_snap_queue_bytes,
      0,
      "node {} leaked {} snapshot budget bytes",
      node.self_id().0,
      stats.cur_snap_queue_bytes
    );
  }

  for node in &nodes {
    node.shutdown().await;
  }
}
