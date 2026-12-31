//! Regression tests for `GV1_11` slotless single-voter and coalesced multi-voter read barriers in `WitnessLeaseHost`.

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use core::cell::RefCell;
use std::{
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr as ConsensusDriverErr, DurableLog, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    host::{WitnessLeaseHost, WitnessLeaseOp},
    rpc::{LeaseRpcResp, WireLeaseErr, WireLeaseView},
  },
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::DriverErr;
use fixture::{loopback, new_mock_runtime, start_single_witness};
use hio::{
  Either,
  mock::MockDriver,
  select, spawn_local,
  time::{Deadline, sleep, timeout},
  yield_now,
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::AbortSource;
use memento_hash::NodeId;
use noop_sink::NoopTopoSink;
use quepaxa_io::{ConsensusCfg, ConsensusErr, PersistRecord, Slot};

async fn start_quorum_witness_with_log(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  mock_core: NetCore<MockDriver>,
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
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, id.0 as u8);
  Rc::new(
    WitnessNode::start(
      driver,
      PlainEndpoint::bind(
        mock_core.clone(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        mock_core,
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

async fn start_quorum_witness(
  id: NodeId,
  members: &[NodeId],
  mock_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  start_quorum_witness_with_log(id, members, CrashableMemLog::new(), mock_core).await
}

#[test]
fn gv1_11_single_voter_settled_verify_and_sync_view_consume_zero_wal_slots() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let witness = start_single_witness(CrashableMemLog::new(), mock_core).await;
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    let h = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 1,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      h,
      LeaseRpcResp::Grant {
        owner: 10,
        epoch: 1,
        ..
      }
    ));

    let p = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      p,
      LeaseRpcResp::Grant {
        owner: 10,
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000
      }
    ));
    assert_eq!(witness.committed_slot(), Some(Slot(1)));
    assert_eq!(witness.next_commit_slot(), Slot(2));

    // Settled single-voter linearizable View(sync=true) and Verify execute slotless read barriers.
    let v = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 1,
        sync: true,
      },
      &tok,
    )
    .await;
    assert_eq!(
      v,
      LeaseRpcResp::View(Some(WireLeaseView {
        fenced_epoch: 1,
        owner: Some(10),
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }))
    );

    let ok_verify = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Verify {
        shard: 1,
        owner: 10,
        epoch: 1,
        expected_gen: 1,
      },
      &tok,
    )
    .await;
    assert_eq!(ok_verify, LeaseRpcResp::Unit);

    let stale_verify = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Verify {
        shard: 1,
        owner: 10,
        epoch: 1,
        expected_gen: 99,
      },
      &tok,
    )
    .await;
    assert_eq!(
      stale_verify,
      LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from(
        "superseded lease grant"
      )))
    );

    assert_eq!(witness.committed_slot(), Some(Slot(1)));
    assert_eq!(witness.next_commit_slot(), Slot(2));
    assert_eq!(host.borrow().read_barrier_stats(), (3, 0));

    witness.shutdown().await;
  }));
}

#[test]
fn gv1_11_multi_voter_concurrent_read_barriers_coalesce_and_survive_driver_abort() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core).await;
    let addr1: SocketAddr = w1.local_addr();
    let addr2: SocketAddr = w2.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(3), true);

    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    let notify = w1.event_notify();
    let pump_host = Rc::clone(&host1);
    let pump_tok = tok.clone();
    let pump = spawn_local(async move {
      loop {
        match select(pump_tok.aborted(), notify.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host.borrow_mut().drain_events(),
        }
      }
    });

    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::BeginHandoff { shard: 9, owner: 4 },
        &tok
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 4,
        epoch: 1,
        ..
      }
    ));
    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::Publish {
          shard: 9,
          owner: 4,
          epoch: 1,
          ttl_ms: 5_000
        },
        &tok
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 4,
        epoch: 1,
        seq: 1,
        ..
      }
    ));
    assert_eq!(w1.committed_slot(), Some(Slot(1)));

    // Fire 6 concurrent linearizable read checks; every barrier uses the slotless quorum protocol.
    let driver_abort = AbortSource::new();
    let driver_tok = driver_abort.token();
    let t_driver = spawn_local({
      let h = Rc::clone(&host1);
      let t = driver_tok.clone();
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Verify {
            shard: 9,
            owner: 4,
            epoch: 1,
            expected_gen: 1,
          },
          &t,
        )
        .await
      }
    });
    let mut waiters = Vec::new();
    for i in 0..5 {
      let h = Rc::clone(&host1);
      let t = tok.clone();
      let op = if i % 2 == 0 {
        WitnessLeaseOp::Verify {
          shard: 9,
          owner: 4,
          epoch: 1,
          expected_gen: 1,
        }
      } else {
        WitnessLeaseOp::View {
          shard: 9,
          sync: true,
        }
      };
      waiters.push(spawn_local(async move {
        WitnessLeaseHost::execute_op(&h, op, &t).await
      }));
    }

    // Cancel the first driver immediately while 5 peer waiters remain active.
    driver_abort.abort();
    let d_resp = t_driver.await.unwrap();
    assert_eq!(
      d_resp,
      LeaseRpcResp::Err(WireLeaseErr::from(&DriverErr::Fenced))
    );

    for (idx, w) in waiters.into_iter().enumerate() {
      let resp = w.await.unwrap();
      if idx % 2 == 0 {
        assert_eq!(resp, LeaseRpcResp::Unit);
      } else {
        assert!(matches!(
          resp,
          LeaseRpcResp::View(Some(WireLeaseView {
            fenced_epoch: 1,
            owner: Some(4),
            epoch: 1,
            seq: 1,
            ttl_ms: 5_000,
          }))
        ));
      }
    }

    let (slotless, wal_slots) = host1.borrow().read_barrier_stats();
    assert_eq!(slotless, 5);
    assert_eq!(
      wal_slots, 0,
      "multi-voter barriers must not allocate WAL slots"
    );
    assert_eq!(w1.committed_slot(), Some(Slot(1)));

    sleep(Duration::from_millis(10)).await;
    abort.abort();
    let _ = pump.await;
    w1.shutdown().await;
    w2.shutdown().await;
  }));
}

#[test]
fn gv1_11_four_task_abort_requeue_leaves_no_hang_and_clears_queued() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let w1 = start_quorum_witness(NodeId(1), &members, mock_core.clone()).await;
    let w2 = start_quorum_witness(NodeId(2), &members, mock_core).await;
    let addr1: SocketAddr = w1.local_addr();
    let addr2: SocketAddr = w2.local_addr();
    w1.try_set_peer_addr(NodeId(2), addr2).unwrap();
    w2.try_set_peer_addr(NodeId(1), addr1).unwrap();
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(3), true);

    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      NoopTopoSink,
    )));
    let pump_abort = AbortSource::new();
    let pump_tok = pump_abort.token();
    let notify = w1.event_notify();
    let pump = spawn_local({
      let h = Rc::clone(&host1);
      let tok = pump_tok.clone();
      async move {
        loop {
          match select(tok.aborted(), notify.notified()).await {
            Either::Left(()) => break,
            Either::Right(()) => h.borrow_mut().drain_events(),
          }
        }
      }
    });

    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::BeginHandoff {
          shard: 11,
          owner: 7
        },
        &pump_tok
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 7,
        epoch: 1,
        ..
      }
    ));
    assert!(matches!(
      WitnessLeaseHost::execute_op(
        &host1,
        WitnessLeaseOp::Publish {
          shard: 11,
          owner: 7,
          epoch: 1,
          ttl_ms: 5_000,
        },
        &pump_tok
      )
      .await,
      LeaseRpcResp::Grant {
        owner: 7,
        epoch: 1,
        seq: 1,
        ..
      }
    ));

    // Every barrier runs independently through the slotless quorum protocol.
    let abort_a = AbortSource::new();
    let abort_b = AbortSource::new();
    let tok_a = abort_a.token();
    let tok_b = abort_b.token();
    let tok_c = pump_tok.clone();
    let tok_d = pump_tok.clone();

    w1.set_peer_blocked(NodeId(2), true);
    let t_a = spawn_local({
      let h = Rc::clone(&host1);
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Verify {
            shard: 11,
            owner: 7,
            epoch: 1,
            expected_gen: 1,
          },
          &tok_a,
        )
        .await
      }
    });
    yield_now().await;

    // Abort A while peer 2 is unreachable so the barrier cannot complete first.
    abort_a.abort();
    assert!(matches!(
      t_a.await,
      Ok(LeaseRpcResp::Err(WireLeaseErr::Fenced))
    ));
    w1.set_peer_blocked(NodeId(2), false);

    let t_b = spawn_local({
      let h = Rc::clone(&host1);
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Verify {
            shard: 11,
            owner: 7,
            epoch: 1,
            expected_gen: 1,
          },
          &tok_b,
        )
        .await
      }
    });
    abort_b.abort();
    assert!(matches!(
      t_b.await,
      Ok(LeaseRpcResp::Err(WireLeaseErr::Fenced))
    ));
    let t_c = spawn_local({
      let h = Rc::clone(&host1);
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::View {
            shard: 11,
            sync: true,
          },
          &tok_c,
        )
        .await
      }
    });
    let t_d = spawn_local({
      let h = Rc::clone(&host1);
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Verify {
            shard: 11,
            owner: 7,
            epoch: 1,
            expected_gen: 1,
          },
          &tok_d,
        )
        .await
      }
    });

    let (resp_c, resp_d) = timeout(Duration::from_secs(2), async {
      (t_c.await.unwrap(), t_d.await.unwrap())
    })
    .await
    .expect("C and D must complete without hanging after A and B abort");
    assert!(matches!(
      resp_c,
      LeaseRpcResp::View(Some(WireLeaseView {
        fenced_epoch: 1,
        owner: Some(7),
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }))
    ));
    assert_eq!(resp_d, LeaseRpcResp::Unit);
    let (slotless, wal_slots) = host1.borrow().read_barrier_stats();
    assert_eq!(slotless, 2);
    assert_eq!(wal_slots, 0);
    assert_eq!(w1.committed_slot(), Some(Slot(1)));

    pump_abort.abort();
    let _ = pump.await;
    w1.shutdown().await;
    w2.shutdown().await;
  }));
}

#[path = "gv1_11_host_read_barrier_test/part2.rs"]
mod part2;
