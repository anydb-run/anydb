//! Integration tests for `WitnessLeaseHost` concurrency, backoff, early outcomes, and snapshots.

use anydb_cluster_consensus::DriverErr as AnydbClusterConsensusDriverErr;
#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use core::cell::{Cell, RefCell};
use std::{net::SocketAddr, rc::Rc, time::Duration};

use anydb_cluster_consensus::{
  EnvelopeAck, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, encode_cmd,
    host::{
      TAG_LEASE, TAG_TOPO, WireJointSnapshot, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink,
    },
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_mock_cluster::{CrashableMemLog, envelope_from_wire, envelope_to_wire};
use anydb_spi_cluster::{
  DriverErr, DriverResult as SpiDriverResult, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey,
};
use anydb_spi_type::ShardId;
use fixture::{loopback, new_mock_runtime, start_single_witness};
use noop_sink::NoopTopoSink;

#[derive(Default)]
struct RecordingTopoSink {
  snapshots: Rc<Cell<u64>>,
  dropped: Rc<Cell<u64>>,
  commits: Rc<Cell<u64>>,
}

impl WitnessTopoSink for RecordingTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) -> SpiDriverResult<()> {
    self.snapshots.set(self.snapshots.get().saturating_add(1));
    Ok(())
  }
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(
    &self,
    _slot: SpiSlot,
    _payload: &[u8],
    _leases: &LeaseStateMachine,
  ) -> SpiDriverResult<()> {
    self.commits.set(self.commits.get().saturating_add(1));
    Ok(())
  }
  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {
    self.dropped.set(self.dropped.get().saturating_add(1));
  }
}
use hio::{Either, mock::MockDriver, select, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, write_frame,
};
use hio_sync::AbortSource;
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, ConsensusErr, Envelope, LEADER_PRIORITY, Msg, Proposal, Slot, ValueKey,
};

#[test]
fn rv5_01_concurrent_over_600_proposals_never_drop_outcomes() {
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

    let count = 680_u64;
    let mut handles = Vec::with_capacity(count as usize);
    for shard in 0..count {
      let h = Rc::clone(&host);
      let t = tok.clone();
      handles.push(spawn_local(async move {
        WitnessLeaseHost::execute_op(&h, WitnessLeaseOp::BeginHandoff { shard, owner: 11 }, &t)
          .await
      }));
    }
    for (shard, handle) in handles.into_iter().enumerate() {
      let resp = handle.await.unwrap();
      assert!(
        matches!(
          resp,
          LeaseRpcResp::Grant {
            owner: 11,
            epoch: 1,
            ..
          }
        ),
        "shard {shard} lost outcome or errored: {resp:?}"
      );
    }

    let mut pub_handles = Vec::with_capacity(count as usize);
    for shard in 0..count {
      let h = Rc::clone(&host);
      let t = tok.clone();
      pub_handles.push(spawn_local(async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Publish {
            shard,
            owner: 11,
            epoch: 1,
            ttl_ms: 5_000,
          },
          &t,
        )
        .await
      }));
    }
    for (shard, handle) in pub_handles.into_iter().enumerate() {
      let resp = handle.await.unwrap();
      assert!(
        matches!(
          resp,
          LeaseRpcResp::Grant {
            owner: 11,
            epoch: 1,
            seq: 1,
            ..
          }
        ),
        "shard {shard} publish failed: {resp:?}"
      );
    }

    witness.shutdown().await;
  }));
}

#[test]
fn rv5_01_host_concurrent_publish_retry_is_idempotent() {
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

    let handoff = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 11,
        owner: 3,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      handoff,
      LeaseRpcResp::Grant {
        owner: 3,
        epoch: 1,
        ..
      }
    ));

    let h1 = spawn_local({
      let h = Rc::clone(&host);
      let t = tok.clone();
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Publish {
            shard: 11,
            owner: 3,
            epoch: 1,
            ttl_ms: 5_000,
          },
          &t,
        )
        .await
      }
    });
    let h2 = spawn_local({
      let h = Rc::clone(&host);
      let t = tok.clone();
      async move {
        WitnessLeaseHost::execute_op(
          &h,
          WitnessLeaseOp::Publish {
            shard: 11,
            owner: 3,
            epoch: 1,
            ttl_ms: 5_000,
          },
          &t,
        )
        .await
      }
    });
    let r1 = h1.await.unwrap();
    let r2 = h2.await.unwrap();
    assert_eq!(
      r1,
      LeaseRpcResp::Grant {
        owner: 3,
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }
    );
    assert_eq!(r2, r1);

    let r3 = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Publish {
        shard: 11,
        owner: 3,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &tok,
    )
    .await;
    assert_eq!(r3, r1);

    witness.shutdown().await;
  }));
}

#[derive(Clone)]
struct PreemptPeerHandler {
  node_id: NodeId,
  peer_id: NodeId,
  peer_addr: SocketAddr,
  client_ep: Rc<PlainEndpoint<MockDriver>>,
  req_cnt: Rc<Cell<u64>>,
}

impl RpcHandler<MockDriver> for PreemptPeerHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    let wire: anydb_cluster_consensus::EnvelopeMsg = decode_msg(&first.payload)?;
    let env = envelope_from_wire(wire);
    let ack = encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await?;

    if let Msg::RecordReq { slot, .. } = env.msg {
      self.req_cnt.set(self.req_cnt.get().saturating_add(1));
      let mut barrier_payload = vec![TAG_LEASE];
      barrier_payload.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
      let decided = envelope_to_wire(&Envelope {
        from: self.node_id,
        to: self.peer_id,
        msg: Msg::Decided {
          slot,
          proposal: Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: self.node_id,
              incarnation: 0,
              seq: slot.0.saturating_add(1),
            },
            payload: barrier_payload,
          },
        },
      });
      let peer_addr = self.peer_addr;
      let ep = Rc::clone(&self.client_ep);
      drop(spawn_local(async move {
        if let Ok(conn) = ep.connect(peer_addr).await {
          let _ = RpcClient::new(conn.clone())
            .unary_with_opts::<_, EnvelopeAck>(
              SVC_WITNESS,
              M_ENVELOPE,
              &decided,
              CallOpts::default().with_timeout(Duration::from_millis(500)),
            )
            .await;
          conn.close().await;
        }
      }));
    }
    Ok(())
  }
}

#[test]
fn rv25_01_propose_preempted_backoff_bounds_retries() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let cfg_net = WitnessNetCfg {
      tick_interval: Duration::from_millis(50),
      rpc_timeout: Duration::from_millis(200),
      connect_timeout: Duration::from_millis(200),
      reconnect_backoff: Duration::from_millis(10),
      ..WitnessNetCfg::default()
    };
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let c_cfg = ConsensusCfg {
      self_id: NodeId(2),
      member_li: members.to_vec(),
      retransmit_tick: 10,
      heartbeat_tick: 10,
      max_payload_byte: 4096,
    };
    let driver = WitnessDriver::open(c_cfg, CrashableMemLog::new(), 0)
      .await
      .unwrap();
    let route2 = DcidRoute::new(0, 2);
    let node2 = Rc::new(
      WitnessNode::start(
        driver,
        PlainEndpoint::bind(
          mock_core.clone(),
          loopback(),
          PlainCfg::new(route2).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        PlainEndpoint::bind(
          mock_core.clone(),
          loopback(),
          PlainCfg::new(route2).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        cfg_net,
      )
      .unwrap(),
    );

    let srv1_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv1_addr = srv1_ep.local_addr().unwrap();
    let cli1_ep = Rc::new(
      PlainEndpoint::bind(
        mock_core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 11)).with_mode(PlainMode::Crc32c),
      )
      .unwrap(),
    );
    let req_cnt = Rc::new(Cell::new(0_u64));
    let h1 = PreemptPeerHandler {
      node_id: NodeId(1),
      peer_id: NodeId(2),
      peer_addr: node2.local_addr(),
      client_ep: cli1_ep,
      req_cnt: Rc::clone(&req_cnt),
    };
    let srv1_task = spawn_local(async move {
      let _ = RpcServer::new(srv1_ep).serve(h1).await;
    });
    node2.try_set_peer_addr(NodeId(1), srv1_addr).unwrap();
    node2.set_peer_blocked(NodeId(3), true);

    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&node2),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    let notify = node2.event_notify();
    let pump_host = Rc::clone(&host);
    let pump_tok = tok.clone();
    let pump_task = spawn_local(async move {
      loop {
        match select(pump_tok.aborted(), notify.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host.borrow_mut().drain_events(),
        }
      }
    });

    let resp = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff { shard: 0, owner: 1 },
      &tok,
    )
    .await;
    assert_eq!(resp, LeaseRpcResp::Err(WireLeaseErr::NoQuorum));
    let attempts = req_cnt.get();
    assert!(
      (2..=55).contains(&attempts),
      "expected bounded exponential backoff attempts in [2, 55] over 3s, got {attempts}"
    );

    abort.abort();
    let _ = pump_task.await;
    srv1_task.cancel();
    let _ = srv1_task.await;
    node2.shutdown().await;
  }));
}

#[test]
fn rv35_04_reconfig_in_progress_maps_to_no_quorum_and_retries_cleanly() {
  assert_eq!(
    DriverErr::from(AnydbClusterConsensusDriverErr::Consensus(
      ConsensusErr::ReconfigInProgress
    )),
    DriverErr::NoQuorum
  );

  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let cfg_net = WitnessNetCfg {
      tick_interval: Duration::from_millis(20),
      rpc_timeout: Duration::from_millis(200),
      connect_timeout: Duration::from_millis(200),
      reconnect_backoff: Duration::from_millis(10),
      ..WitnessNetCfg::default()
    };
    let members = [NodeId(1), NodeId(2)];
    let log1 = CrashableMemLog::new();
    let log2 = CrashableMemLog::new();
    let drv1 = WitnessDriver::open(
      ConsensusCfg {
        self_id: NodeId(1),
        member_li: members.to_vec(),
        retransmit_tick: 4,
        heartbeat_tick: 4,
        max_payload_byte: 4096,
      },
      log1.clone(),
      0,
    )
    .await
    .unwrap();
    let drv2 = WitnessDriver::open(
      ConsensusCfg {
        self_id: NodeId(2),
        member_li: members.to_vec(),
        retransmit_tick: 4,
        heartbeat_tick: 4,
        max_payload_byte: 4096,
      },
      log2,
      0,
    )
    .await
    .unwrap();
    let r1 = DcidRoute::new(0, 1);
    let r2 = DcidRoute::new(0, 2);
    let n1 = Rc::new(
      WitnessNode::start(
        drv1,
        PlainEndpoint::bind(
          mock_core.clone(),
          loopback(),
          PlainCfg::new(r1).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        PlainEndpoint::bind(
          mock_core.clone(),
          loopback(),
          PlainCfg::new(r1).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        cfg_net.clone(),
      )
      .unwrap(),
    );
    let n2 = Rc::new(
      WitnessNode::start(
        drv2,
        PlainEndpoint::bind(
          mock_core.clone(),
          loopback(),
          PlainCfg::new(r2).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        PlainEndpoint::bind(
          mock_core,
          loopback(),
          PlainCfg::new(r2).with_mode(PlainMode::Crc32c),
        )
        .unwrap(),
        cfg_net,
      )
      .unwrap(),
    );
    n1.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
    n2.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();

    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&n1),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();
    let notify = n1.event_notify();
    let pump_host = Rc::clone(&host);
    let pump_tok = tok.clone();
    let pump_task = spawn_local(async move {
      loop {
        match select(pump_tok.aborted(), notify.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host.borrow_mut().drain_events(),
        }
      }
    });

    log1.pause_persist();
    let reconf_node = Rc::clone(&n1);
    let reconf_task = spawn_local(async move { reconf_node.propose_joint(vec![NodeId(1)]).await });
    log1.wait_persist_paused().await;

    let op_host = Rc::clone(&host);
    let op_tok = tok.clone();
    let op_task = spawn_local(async move {
      WitnessLeaseHost::execute_op(
        &op_host,
        WitnessLeaseOp::BeginHandoff {
          shard: 42,
          owner: 1,
        },
        &op_tok,
      )
      .await
    });

    sleep(Duration::from_millis(30)).await;
    log1.resume_persist();

    reconf_task.await.unwrap().unwrap();
    let resp = op_task.await.unwrap();
    assert_eq!(
      resp,
      LeaseRpcResp::Grant {
        owner: 1,
        epoch: 1,
        seq: 0,
        ttl_ms: 0,
      }
    );

    abort.abort();
    let _ = pump_task.await;
    n1.shutdown().await;
    n2.shutdown().await;
  }));
}

#[test]
fn cs3_01_early_outcomes_ring_bounded_while_inflight_remains_active() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let witness = start_single_witness(log.clone(), mock_core).await;
    let sink = RecordingTopoSink::default();
    let commits_cnt = Rc::clone(&sink.commits);
    let dropped_cnt = Rc::clone(&sink.dropped);
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      sink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    // Pin an in-flight proposal task (`in_flight_propose >= 1`) while persistence is paused.
    log.pause_persist();
    let h_pin = Rc::clone(&host);
    let t_pin = tok.clone();
    let pinned = spawn_local(async move {
      WitnessLeaseHost::execute_op(
        &h_pin,
        WitnessLeaseOp::BeginHandoff { shard: 1, owner: 1 },
        &t_pin,
      )
      .await
    });
    log.wait_persist_paused().await;
    log.resume_persist();
    assert!(matches!(
      pinned.await.unwrap(),
      LeaseRpcResp::Grant {
        owner: 1,
        epoch: 1,
        ..
      }
    ));

    // Commit > 300 direct TAG_TOPO + unmatched TAG_LEASE proposals bypassing execute_op tickets.
    for i in 0..320_u64 {
      witness
        .propose(vec![TAG_TOPO, (i & 0xFF) as u8])
        .await
        .unwrap();
      let mut cmd_payload = vec![TAG_LEASE];
      cmd_payload.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
      witness.propose(cmd_payload).await.unwrap();
    }
    host.borrow_mut().drain_events();
    assert_eq!(commits_cnt.get(), 320);
    assert_eq!(dropped_cnt.get(), 0);

    // Host still executes subsequent lease operations crisply without leaked ticket stalls.
    let after = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Publish {
        shard: 1,
        owner: 1,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      after,
      LeaseRpcResp::Grant {
        owner: 1,
        epoch: 1,
        seq: 1,
        ..
      }
    ));

    witness.shutdown().await;
  }));
}

#[test]
fn cs3_02_empty_lease_bytes_snapshot_latches_error_and_blocks_compact() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let w1 = start_single_witness(log.clone(), mock_core.clone()).await;

    // Construct a WireJointSnapshot with empty `lease_bytes`.
    let bad_ws = icode::encode(&WireJointSnapshot {
      lease_bytes: b"".as_slice(),
      topo_bytes: b"topo-only".as_slice(),
    });

    w1.propose(vec![TAG_LEASE, 4]).await.unwrap();
    w1.compact_through(Slot(0), bad_ws.clone()).await.unwrap();
    w1.shutdown().await;

    let w2 = start_single_witness(log, mock_core).await;
    let sink = RecordingTopoSink::default();
    let snap_cnt = Rc::clone(&sink.snapshots);
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(Rc::clone(&w2), sink)));
    host.borrow_mut().drain_events();

    assert_eq!(
      snap_cnt.get(),
      0,
      "corrupt empty-lease snapshot must not be delivered to topo sink"
    );
    let view = host.borrow().view_resp(ShardId(1));
    assert!(
      matches!(view, LeaseRpcResp::Err(WireLeaseErr::Internal(_))),
      "expected latched Internal error on empty lease_bytes snapshot, got {view:?}"
    );
    let abort = AbortSource::new();
    let tok = abort.token();
    let topo_called = Rc::new(Cell::new(false));
    let topo_called_cb = Rc::clone(&topo_called);
    WitnessLeaseHost::maybe_compact(&host, &tok, true, move || {
      topo_called_cb.set(true);
      b"should-not-compact".to_vec()
    });
    sleep(Duration::from_millis(20)).await;
    assert!(
      !topo_called.get(),
      "maybe_compact must refuse compaction after corrupt snapshot error"
    );
    assert_eq!(
      w2.last_snapshot().unwrap().state_byte,
      bad_ws,
      "witness snapshot must not advance past corrupt snapshot"
    );

    w2.shutdown().await;
  }));
}

#[test]
fn cs3_03_host_same_owner_active_handoff_rejected_without_self_fence() {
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
      WitnessLeaseOp::BeginHandoff { shard: 5, owner: 9 },
      &tok,
    )
    .await;
    assert!(matches!(
      h,
      LeaseRpcResp::Grant {
        owner: 9,
        epoch: 1,
        ..
      }
    ));
    let p = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::Publish {
        shard: 5,
        owner: 9,
        epoch: 1,
        ttl_ms: 80,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      p,
      LeaseRpcResp::Grant {
        owner: 9,
        epoch: 1,
        seq: 1,
        ..
      }
    ));

    let self_fence_attempt = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff { shard: 5, owner: 9 },
      &tok,
    )
    .await;
    assert!(matches!(
      self_fence_attempt,
      LeaseRpcResp::Err(WireLeaseErr::LeaseActive)
    ));
    assert!(matches!(
      host.borrow().view_resp(ShardId(5)),
      LeaseRpcResp::View(Some(v)) if v.fenced_epoch == 1 && v.owner == Some(9) && v.epoch == 1 && v.seq == 1
    ));

    sleep(Duration::from_millis(100)).await;
    let after_ttl = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff { shard: 5, owner: 9 },
      &tok,
    )
    .await;
    assert!(matches!(
      after_ttl,
      LeaseRpcResp::Grant {
        owner: 9,
        epoch: 2,
        seq: 0,
        ..
      }
    ));

    witness.shutdown().await;
  }));
}
