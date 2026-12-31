//! CS2_02 end-to-end regression tests for concurrent `Decided` fsync barriers and
//! reconfiguration-period liveness traffic under saturated persist permits.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{EnvelopeAck, M_ENVELOPE, SVC_WITNESS};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use hio::{current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient};
use memento_hash::NodeId;
use quepaxa_io::{Envelope, Msg, Slot};

use super::{
  c02_helpers::{loopback, test_net_cfg},
  decided_env_wire, start_mem_witness,
};

#[hio::test]
async fn cs2_02_concurrent_decided_waits_for_fsync_before_dedup_ack() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  cfg.max_pending_persist_batches = 2;
  let n1 = Rc::new(start_mem_witness(NodeId(1), &members, log.clone(), cfg).await);

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 71)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = ep.connect(n1.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());

  let wire = decided_env_wire(0, 1, b"concurrent-decided");
  log.pause_persist();
  let done_a = Rc::new(Cell::new(false));
  let done_a_task = Rc::clone(&done_a);
  let cli_a = cli.clone();
  let wire_a = wire.clone();
  let task_a = spawn_local(async move {
    let res = cli_a
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &wire_a,
        CallOpts::default()
          .with_timeout(Duration::from_secs(2))
          .with_idem_key(201),
      )
      .await;
    done_a_task.set(true);
    res
  });
  log.wait_persist_paused().await;

  let done_b = Rc::new(Cell::new(false));
  let done_b_task = Rc::clone(&done_b);
  let cli_b = cli.clone();
  let wire_b = wire.clone();
  let task_b = spawn_local(async move {
    let res = cli_b
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &wire_b,
        CallOpts::default()
          .with_timeout(Duration::from_secs(2))
          .with_idem_key(202),
      )
      .await;
    done_b_task.set(true);
    res
  });
  let dl = Instant::now() + Duration::from_secs(1);
  while n1.stats().persist_queue_len < 1 || n1.stats().pending_persist_waiters < 2 {
    assert!(!done_a.get() && !done_b.get());
    assert!(Instant::now() < dl, "timed out waiting for task_b enqueue");
    sleep(Duration::from_millis(1)).await;
  }
  assert!(!done_a.get() && !done_b.get());
  assert_eq!(n1.stats().semantic_dedup_hits, 0);

  log.resume_persist();
  let ack_a = task_a.await.unwrap().unwrap();
  let ack_b = task_b.await.unwrap().unwrap();
  assert!(ack_a.ok && !ack_a.deduplicated);
  assert!(ack_b.ok && !ack_b.deduplicated);

  let ack_c: EnvelopeAck = cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &wire,
      CallOpts::default()
        .with_timeout(Duration::from_secs(1))
        .with_idem_key(203),
    )
    .await
    .unwrap();
  assert!(ack_c.ok && ack_c.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 1);

  conn.close().await;
  Rc::try_unwrap(n1).ok().unwrap().shutdown().await;
}

#[hio::test]
async fn cs2_02_reconfig_period_saturated_sem_allows_heartbeat_and_catchup() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let log = CrashableMemLog::new();
  let mut cfg = test_net_cfg();
  cfg.max_pending_persist_batches = 1;
  cfg.tick_interval = Duration::from_secs(60);
  let n1 = Rc::new(start_mem_witness(NodeId(1), &members, log.clone(), cfg).await);

  n1.add_candidate(NodeId(4), loopback()).unwrap();
  n1.begin_reconfig(vec![NodeId(1), NodeId(2), NodeId(4)], vec![])
    .await
    .unwrap();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 72)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = ep.connect(n1.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());

  log.pause_persist();
  let decided_wire = decided_env_wire(0, 1, b"saturated-decided");
  let cli_decided = cli.clone();
  let decided_task = spawn_local(async move {
    cli_decided
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &decided_wire,
        CallOpts::default()
          .with_timeout(Duration::from_secs(2))
          .with_idem_key(301),
      )
      .await
  });
  log.wait_persist_paused().await;

  let hb = envelope_to_wire(&Envelope {
    from: NodeId(4),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(4),
      committed_slot: None,
    },
  });
  let catchup = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReq { from_slot: Slot(0) },
  });
  let started = Instant::now();
  for raw in [hb, catchup] {
    let ack: EnvelopeAck = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &raw,
        CallOpts::default().with_timeout(Duration::from_millis(80)),
      )
      .await
      .unwrap();
    assert!(ack.ok);
  }
  assert!(started.elapsed() < Duration::from_millis(60));
  assert!(!n1.is_fenced());

  log.resume_persist();
  let ack = decided_task.await.unwrap().unwrap();
  assert!(ack.ok && !ack.deduplicated);

  conn.close().await;
  Rc::try_unwrap(n1).ok().unwrap().shutdown().await;
}
