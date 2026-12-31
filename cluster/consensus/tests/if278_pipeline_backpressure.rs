//! Regression tests (`IF278`) for uncommitted pipeline wakeups and pipeline-full backpressure.

#[path = "support/mem_node.rs"]
pub mod mem_node;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  WitnessDriver, WitnessNode,
  lease_sm::{
    LeaseCmd, encode_cmd,
    host::{TAG_LEASE, WitnessLeaseHost, WitnessLeaseOp},
    rpc::LeaseRpcResp,
  },
};
use anydb_mock_cluster::CrashableMemLog;
use hio::{PlatDriver, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::AbortSource;
use mem_node::{loopback, net_cfg};
use memento_hash::NodeId;
use noop_sink::NoopTopoSink;
use quepaxa_io::{ConsensusCfg, Slot};

const PIPELINE_SLOTS: u64 = 64;
const HEARTBEAT_MS: u64 = 2_000;
const TICK_MS: u64 = 5;
const LARGE_HEARTBEAT_TICK: u64 = HEARTBEAT_MS / TICK_MS;
const IDLE_QUIESCE_TICKS: u64 = 16;
const N1_RETRANSMIT_TICK: u64 = 20;

async fn start_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  heartbeat_tick: u64,
  retransmit_tick: u64,
  tick_interval: Duration,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let mut net = net_cfg();
  net.tick_interval = tick_interval;
  let cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick,
    heartbeat_tick,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(cfg, log, 0).await.unwrap();
  let net_core = hio::current_net_core();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let client_ep = PlainEndpoint::bind(
    net_core.clone(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net.connect_timeout),
  )
  .unwrap();
  let server_ep = PlainEndpoint::bind(
    net_core,
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(net.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, server_ep, client_ep, net).unwrap()
}

fn lease_barrier_payload() -> Vec<u8> {
  let mut payload = vec![TAG_LEASE];
  payload.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
  payload
}

fn connect_all(members: &[NodeId], nodes: &[&WitnessNode<PlatDriver, CrashableMemLog>]) {
  for (i, &_a) in members.iter().enumerate() {
    for (j, &b) in members.iter().enumerate() {
      if i != j {
        nodes[i]
          .try_set_peer_addr(b, nodes[j].local_addr())
          .unwrap();
      }
    }
  }
}

fn isolate(
  nodes: &[&WitnessNode<PlatDriver, CrashableMemLog>],
  members: &[NodeId],
  isolated_idx: usize,
) {
  for j in 0..members.len() {
    if j != isolated_idx {
      nodes[isolated_idx].set_peer_blocked(members[j], true);
      nodes[j].set_peer_blocked(members[isolated_idx], true);
    }
  }
}

fn heal(
  nodes: &[&WitnessNode<PlatDriver, CrashableMemLog>],
  members: &[NodeId],
  isolated_idx: usize,
) {
  for j in 0..members.len() {
    if j != isolated_idx {
      nodes[isolated_idx].set_peer_blocked(members[j], false);
      nodes[j].set_peer_blocked(members[isolated_idx], false);
    }
  }
}

#[hio::test]
async fn if278_reboot_with_64_uncommitted_slots_keeps_tick_task_awake() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let tick_interval = Duration::from_millis(TICK_MS);
  let log1 = CrashableMemLog::new();
  let n2 = start_node(
    NodeId(2),
    &members,
    CrashableMemLog::new(),
    2,
    2,
    tick_interval,
  )
  .await;
  let n3 = start_node(
    NodeId(3),
    &members,
    CrashableMemLog::new(),
    2,
    2,
    tick_interval,
  )
  .await;
  let n1 = start_node(
    NodeId(1),
    &members,
    log1.clone(),
    LARGE_HEARTBEAT_TICK,
    N1_RETRANSMIT_TICK,
    tick_interval,
  )
  .await;
  connect_all(&members, &[&n1, &n2, &n3]);
  isolate(&[&n1, &n2, &n3], &members, 0);

  for i in 0..PIPELINE_SLOTS {
    n1.propose(format!("if278-uncommitted-{i}").into_bytes())
      .await
      .unwrap();
  }
  assert_eq!(n1.committed_slot(), None);
  n1.shutdown().await;
  drop(n1);

  // Reboot with a retransmit period above IDLE_QUIESCE_TICKS so only uncommitted
  // pipeline state keeps the tick task from quiescing.
  let n1 = start_node(
    NodeId(1),
    &members,
    log1.reboot(),
    LARGE_HEARTBEAT_TICK,
    N1_RETRANSMIT_TICK,
    tick_interval,
  )
  .await;
  let base_tick = n1.tick_now();
  let deadline = Instant::now() + Duration::from_secs(15);
  // Do not touch peer state yet: connecting or healing would call wake_tick()
  // and mask a tick task that slept before reaching the quiesce limit.
  while n1.tick_now() <= base_tick + IDLE_QUIESCE_TICKS {
    assert!(
      Instant::now() < deadline,
      "tick task slept while recovered pipeline had uncommitted slots"
    );
    sleep(Duration::from_millis(1)).await;
  }
  connect_all(&members, &[&n1, &n2, &n3]);
  heal(&[&n1, &n2, &n3], &members, 0);
  while n1.committed_slot() < Some(Slot(PIPELINE_SLOTS - 1)) {
    assert!(
      Instant::now() < deadline,
      "uncommitted recovered pipeline did not converge, next_commit={:?}",
      n1.next_commit_slot()
    );
    sleep(Duration::from_millis(5)).await;
  }

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
}

#[hio::test]
async fn if278_pipeline_full_backpressure_retries_and_converges() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let tick_interval = Duration::from_millis(TICK_MS);
  let n1 = Rc::new(
    start_node(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      2,
      2,
      tick_interval,
    )
    .await,
  );
  let n2 = Rc::new(
    start_node(
      NodeId(2),
      &members,
      CrashableMemLog::new(),
      2,
      2,
      tick_interval,
    )
    .await,
  );
  let n3 = Rc::new(
    start_node(
      NodeId(3),
      &members,
      CrashableMemLog::new(),
      2,
      2,
      tick_interval,
    )
    .await,
  );
  connect_all(&members, &[n1.as_ref(), n2.as_ref(), n3.as_ref()]);
  isolate(&[n1.as_ref(), n2.as_ref(), n3.as_ref()], &members, 0);

  let filler = lease_barrier_payload();
  for _ in 0..PIPELINE_SLOTS {
    n1.propose(filler.clone()).await.unwrap();
  }
  assert_eq!(n1.committed_slot(), None);

  let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
    Rc::clone(&n1),
    NoopTopoSink,
  )));
  let abort = AbortSource::new();
  let tok = abort.token();
  let heal_members = members;
  let (h1, h2, h3) = (Rc::clone(&n1), Rc::clone(&n2), Rc::clone(&n3));
  let heal_task = spawn_local(async move {
    sleep(Duration::from_millis(150)).await;
    heal(&[h1.as_ref(), h2.as_ref(), h3.as_ref()], &heal_members, 0);
  });

  // A single request submitted through WitnessLeaseHost must absorb the
  // pipeline-full backpressure with internal retries and converge on its own.
  let resp = WitnessLeaseHost::execute_op(
    &host,
    WitnessLeaseOp::BeginHandoff {
      shard: 7,
      owner: 11,
    },
    &tok,
  )
  .await;
  assert!(
    matches!(
      resp,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 0,
        ttl_ms: 0
      }
    ),
    "pipeline-full request did not back off and converge: {resp:?}"
  );
  let _ = heal_task.await;
  assert_eq!(
    n1.committed_slot(),
    Some(Slot(PIPELINE_SLOTS)),
    "backpressured request did not commit at the slot after the full pipeline"
  );

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
}
