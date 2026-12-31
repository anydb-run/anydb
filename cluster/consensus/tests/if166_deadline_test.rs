//! Deadline, pre-admission cancellation, and post-admission settlement tests for `WitnessNode` (`IF166`).

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{ProposeOutcome, WitnessDriver, WitnessNetCfg, WitnessNode};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::ConsensusEvent;
use hio::{
  MockRuntime,
  mock::MockDriver,
  spawn_local,
  time::{Deadline, sleep, try_now_ns},
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Slot};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_node(
  id: NodeId,
  log: CrashableMemLog,
  max_pending_persist_batches: usize,
  net_core: NetCore<MockDriver>,
) -> WitnessNode<MockDriver, CrashableMemLog> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(20),
    max_pending_persist_batches,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: vec![id],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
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
  .unwrap()
}

#[test]
fn if166_permit_exhaustion_and_post_admission_persist_hang_respect_100ms_deadline() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));

    // 1. Permit exhaustion: 1 permit consumed by paused inflight job; second proposal with 100ms
    //    deadline times out BEFORE replica admission and leaves zero leaked permits/waiters.
    let log1 = CrashableMemLog::new();
    let n1 = Rc::new(start_mock_node(NodeId(1), log1.clone(), 1, mock_core.clone()).await);
    log1.pause_persist();

    let n1_hold = Rc::clone(&n1);
    let hold_task = spawn_local(async move { n1_hold.propose(b"hold-permit".to_vec()).await });
    log1.wait_persist_paused().await;
    assert_eq!(n1.stats().leased_persist_permits, 1);

    let start_ns = try_now_ns().unwrap();
    let dl1 = Deadline::Ns(start_ns + 100_000_000);
    let res_exhaust = n1
      .propose_with_deadline(b"blocked-by-permit".to_vec(), dl1)
      .await;
    assert_eq!(res_exhaust, Ok(ProposeOutcome::AdmissionTimedOut));
    assert!(try_now_ns().unwrap() >= start_ns + 100_000_000);

    log1.resume_persist();
    let (hold_key, hold_slot) = hold_task.await.unwrap().unwrap();
    assert_eq!(hold_slot, Slot(0));
    while n1.committed_slot().is_none() {
      sleep(Duration::from_millis(5)).await;
    }
    // Only the first proposal entered replica; the rejected one was never admitted.
    let ev1 = n1.drain_events();
    assert_eq!(ev1.len(), 1);
    assert!(matches!(
      &ev1[0],
      ConsensusEvent::Commit(c) if c.key.seq == hold_key.seq && c.payload == b"hold-permit"
    ));
    let st1 = n1.stats();
    assert_eq!(st1.leased_persist_permits, 0);
    assert_eq!(st1.pending_persist_waiters, 0);
    assert_eq!(st1.pending_persist_jobs, 0);
    n1.shutdown().await;

    // 2. Post-admission persist hang: proposal enters Replica, hits 100ms deadline on PersistWaiter,
    //    then resumes and commits once by its original ticket with zero leaked permits/waiters.
    let log2 = CrashableMemLog::new();
    let n2 = Rc::new(start_mock_node(NodeId(1), log2.clone(), 4, mock_core).await);
    log2.pause_persist();

    let start2_ns = try_now_ns().unwrap();
    let dl2 = Deadline::Ns(start2_ns + 100_000_000);
    let res_hang = n2
      .propose_with_deadline(b"admitted-then-hang".to_vec(), dl2)
      .await;
    let (adm_key, adm_slot) = match res_hang {
      Ok(ProposeOutcome::PersistTimedOut { key, slot }) => (key, slot),
      other => panic!("expected PersistTimedOut with assigned key/slot, got {other:?}"),
    };
    assert_eq!(adm_slot, Slot(0));
    assert!(try_now_ns().unwrap() >= start2_ns + 100_000_000);

    log2.resume_persist();
    while n2.committed_slot().is_none() {
      sleep(Duration::from_millis(5)).await;
    }
    let ev2 = n2.drain_events();
    assert_eq!(ev2.len(), 1);
    assert!(matches!(
      &ev2[0],
      ConsensusEvent::Commit(c)
        if c.slot.0 == 0 && c.key.seq == adm_key.seq && c.payload == b"admitted-then-hang"
    ));
    let st2 = n2.stats();
    assert_eq!(st2.leased_persist_permits, 0);
    assert_eq!(st2.pending_persist_waiters, 0);
    assert_eq!(st2.pending_persist_jobs, 0);
    n2.shutdown().await;
  }));
}
