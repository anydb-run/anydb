//! Tests for `RV5_01`: lossless concurrent lease proposals, single `hio` clock,
//! strict `JOINT_SNAP_MAGIC` / `TAG_LEASE` framing, and `icode` codec roundtrips.

use core::cell::{Cell, RefCell};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  CrashableMemLog, DriverErr as ConsensusDriverErr, EnvelopeAck, M_ENVELOPE, SVC_WITNESS,
  WitnessDriver, WitnessNetCfg, WitnessNode, envelope_from_wire, envelope_to_wire,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, MAX_LEASE_CMD_BYTES, ShardAuthEntry, ShardLeaseState, decode_cmd,
    decode_snapshot, encode_cmd, encode_cmd_into, encode_snapshot,
    host::{TAG_LEASE, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_spi_cluster::{DriverErr, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId as SpiNodeId, ShardId};
use hio::{MockRuntime, mock::MockDriver, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, write_frame,
};
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, ConsensusErr, Envelope, LEADER_PRIORITY, Msg, Proposal, Slot, ValueKey,
};

struct NoopTopoSink;

impl WitnessTopoSink for NoopTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) {}
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(&self, _slot: SpiSlot, _payload: Vec<u8>) {}
  fn on_state(&self, _committed_slot: Option<SpiSlot>, _fenced: bool) {}
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_single_witness(
  log: CrashableMemLog,
  net_core: NetCore<MockDriver>,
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
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, 1);
  Rc::new(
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
    .unwrap(),
  )
}

#[test]
fn rv5_01_concurrent_over_600_proposals_never_drop_outcomes() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let witness = start_single_witness(log, mock_core).await;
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

    // Also verify immediate follow-up Publish across all 680 shards succeeds.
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
  });
}

#[test]
fn rv5_01_rejects_bare_snapshot_and_untagged_lc_commit() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    // 1. Bare snapshot lacking `JOINT_SNAP_MAGIC` ("WS") must yield TornLog.
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log1 = CrashableMemLog::new();
    let w1 = start_single_witness(log1.clone(), mock_core.clone()).await;
    let mut map = HashMap::new();
    map.insert(
      7_u64,
      ShardAuthEntry {
        fenced_epoch: 1,
        state: ShardLeaseState::Serviceable {
          owner: 1,
          epoch: 1,
          seq: 1,
          ttl_ms: 1000,
        },
      },
    );
    let bare_snap = encode_snapshot(&map);
    w1.propose(vec![b'W', b'X']).await.unwrap();
    w1.compact_through(Slot(0), bare_snap).await.unwrap();
    w1.shutdown().await;

    let w1_reopened = start_single_witness(log1, mock_core.clone()).await;
    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1_reopened),
      NoopTopoSink,
    )));
    host1.borrow_mut().drain_events();
    let view_resp = host1.borrow().view_resp(ShardId(7));
    assert!(
      matches!(view_resp, LeaseRpcResp::Err(WireLeaseErr::TornLog { .. })),
      "expected TornLog on bare snapshot, got {view_resp:?}"
    );
    w1_reopened.shutdown().await;

    // 2. Untagged `b"LC"` commit lacking `TAG_LEASE` must yield TornLog.
    let log2 = CrashableMemLog::new();
    let w2 = start_single_witness(log2, mock_core).await;
    let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w2),
      NoopTopoSink,
    )));
    let untagged_lc = encode_cmd(LeaseCmd::Barrier);
    assert!(untagged_lc.starts_with(b"LSC1"));
    w2.propose(untagged_lc).await.unwrap();
    host2.borrow_mut().drain_events();
    let view_resp2 = host2.borrow().view_resp(ShardId(1));
    assert!(
      matches!(view_resp2, LeaseRpcResp::Err(WireLeaseErr::TornLog { .. })),
      "expected TornLog on untagged b\"LC\" payload, got {view_resp2:?}"
    );
    w2.shutdown().await;
  });
}

#[test]
fn rv5_01_lease_sm_handoff_and_icode_codec_roundtrip() {
  for cmd in [
    LeaseCmd::BeginHandoff {
      shard: 9,
      owner: 2,
      expected_epoch: 1,
      expected_gen: 3,
      elapsed_ms: 500,
    },
    LeaseCmd::Publish {
      shard: 9,
      owner: 2,
      epoch: 4,
      ttl_ms: 1500,
    },
    LeaseCmd::Renew {
      shard: 9,
      owner: 2,
      epoch: 4,
      prev_gen: 1,
      ttl_ms: 1500,
    },
    LeaseCmd::Revoke {
      shard: 9,
      owner: 2,
      epoch: 4,
      seq: 2,
    },
    LeaseCmd::Barrier,
  ] {
    let raw = encode_cmd(cmd);
    assert_eq!(decode_cmd(&raw).unwrap(), cmd);
  }

  let mut snap_map = HashMap::new();
  snap_map.insert(
    1,
    ShardAuthEntry {
      fenced_epoch: 2,
      state: ShardLeaseState::Pending { owner: 3, epoch: 2 },
    },
  );
  snap_map.insert(
    2,
    ShardAuthEntry {
      fenced_epoch: 5,
      state: ShardLeaseState::Serviceable {
        owner: 4,
        epoch: 5,
        seq: 7,
        ttl_ms: 900,
      },
    },
  );
  let raw_snap = encode_snapshot(&snap_map);
  assert_eq!(decode_snapshot(&raw_snap).unwrap(), snap_map);

  // Verify unified BeginHandoff behavior: reject active lease before TTL, allow once expired.
  let mut sm = LeaseStateMachine::new();
  let g1 = sm
    .apply_cmd(
      SpiSlot(0),
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 10,
        expected_epoch: 0,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      100,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(g1.epoch, Epoch(1));
  sm.apply_cmd(
    SpiSlot(1),
    LeaseCmd::Publish {
      shard: 1,
      owner: 10,
      epoch: 1,
      ttl_ms: 500,
    },
    100,
  )
  .unwrap()
  .unwrap();
  let active_err = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 20,
        expected_epoch: 1,
        expected_gen: 1,
        elapsed_ms: 200,
      },
      300,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    active_err,
    DriverErr::NotLeader {
      hint: Some(SpiNodeId(10))
    }
  ));
  let takeover = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 20,
        expected_epoch: 1,
        expected_gen: 1,
        elapsed_ms: 500,
      },
      600,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(takeover.epoch, Epoch(2));
  assert_eq!(takeover.owner, SpiNodeId(20));
}

#[test]
fn rv5_01_duplicate_and_concurrent_publish_retry_is_idempotent() {
  // 1. State-machine level: retried Publish for the same (shard, owner, epoch, ttl_ms) succeeds
  //    without resetting initial observation deadline or seq, while invalid/superseded variants fail.
  let mut sm = LeaseStateMachine::new();
  sm.apply_cmd(
    SpiSlot(0),
    LeaseCmd::BeginHandoff {
      shard: 42,
      owner: 7,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();
  let first = sm
    .apply_cmd(
      SpiSlot(1),
      LeaseCmd::Publish {
        shard: 42,
        owner: 7,
        epoch: 1,
        ttl_ms: 1_000,
      },
      120,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(first.expire_ms, anydb_spi_type::DeadlineMs(1_120));

  let retry = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::Publish {
        shard: 42,
        owner: 7,
        epoch: 1,
        ttl_ms: 1_000,
      },
      450,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(retry, first);
  assert!(matches!(
    sm.lease_state(ShardId(42)),
    ShardLeaseState::Serviceable { seq: 1, .. }
  ));

  let ttl_mismatch = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Publish {
        shard: 42,
        owner: 7,
        epoch: 1,
        ttl_ms: 2_000,
      },
      460,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(ttl_mismatch, DriverErr::InvalidInput(_)));

  sm.apply_cmd(
    SpiSlot(4),
    LeaseCmd::Renew {
      shard: 42,
      owner: 7,
      epoch: 1,
      prev_gen: 1,
      ttl_ms: 1_000,
    },
    500,
  )
  .unwrap()
  .unwrap();
  let after_renew = sm
    .apply_cmd(
      SpiSlot(5),
      LeaseCmd::Publish {
        shard: 42,
        owner: 7,
        epoch: 1,
        ttl_ms: 1_000,
      },
      510,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(after_renew, DriverErr::InvalidInput(_)));

  sm.apply_cmd(
    SpiSlot(6),
    LeaseCmd::Revoke {
      shard: 42,
      owner: 7,
      epoch: 1,
      seq: 2,
    },
    520,
  )
  .unwrap()
  .unwrap();
  let after_revoke = sm
    .apply_cmd(
      SpiSlot(7),
      LeaseCmd::Publish {
        shard: 42,
        owner: 7,
        epoch: 1,
        ttl_ms: 1_000,
      },
      530,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(after_revoke, DriverErr::InvalidInput(_)));

  // 2. Host/consensus level: concurrent & repeated WitnessLeaseOp::Publish for same handoff
  //    both succeed with Grant instead of "missing matching pending lease handoff".
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let witness = start_single_witness(log, mock_core).await;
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

    // Sequential retry after commit also succeeds idempotently.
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
  });
}

#[test]
fn rv25_01_renew_idempotent_replay_same_owner_handoff_no_self_fence_and_view_clock() {
  let mut sm = LeaseStateMachine::new();
  sm.apply_cmd(
    SpiSlot(0),
    LeaseCmd::BeginHandoff {
      shard: 7,
      owner: 10,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();
  sm.apply_cmd(
    SpiSlot(1),
    LeaseCmd::Publish {
      shard: 7,
      owner: 10,
      epoch: 1,
      ttl_ms: 5_000,
    },
    100,
  )
  .unwrap()
  .unwrap();

  let g_renew = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::Renew {
        shard: 7,
        owner: 10,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      200,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(g_renew.expire_ms, DeadlineMs(5_200));
  assert!(matches!(
    sm.lease_state(ShardId(7)),
    ShardLeaseState::Serviceable { seq: 2, .. }
  ));

  // Idempotent retry of the same Renew after lost reply must succeed without advancing seq or deadline.
  let g_replay = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Renew {
        shard: 7,
        owner: 10,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      450,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(g_replay, g_renew);
  assert!(matches!(
    sm.lease_state(ShardId(7)),
    ShardLeaseState::Serviceable { seq: 2, .. }
  ));

  // Mismatched ttl_ms or older/future prev_gen must still be rejected.
  let ttl_err = sm
    .apply_cmd(
      SpiSlot(4),
      LeaseCmd::Renew {
        shard: 7,
        owner: 10,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 9_000,
      },
      460,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(ttl_err, DriverErr::InvalidInput(_)));
  let stale_gen_err = sm
    .apply_cmd(
      SpiSlot(5),
      LeaseCmd::Renew {
        shard: 7,
        owner: 10,
        epoch: 1,
        prev_gen: 0,
        ttl_ms: 5_000,
      },
      470,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(stale_gen_err, DriverErr::InvalidInput(_)));

  // Stale concurrent or unexpired same-owner BeginHandoff must NOT fence active lease.
  let stale_handoff = sm
    .apply_cmd(
      SpiSlot(6),
      LeaseCmd::BeginHandoff {
        shard: 7,
        owner: 10,
        expected_epoch: 0,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      480,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    stale_handoff,
    DriverErr::StaleEpoch {
      expected: Epoch(1),
      actual: Epoch(0)
    }
  ));
  let unexpired_handoff = sm
    .apply_cmd(
      SpiSlot(7),
      LeaseCmd::BeginHandoff {
        shard: 7,
        owner: 10,
        expected_epoch: 1,
        expected_gen: 2,
        elapsed_ms: 100,
      },
      490,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(unexpired_handoff, DriverErr::InvalidInput(_)));
  assert_eq!(sm.view(ShardId(7)).unwrap().fenced_epoch, Epoch(1));
  assert!(matches!(
    sm.lease_state(ShardId(7)),
    ShardLeaseState::Serviceable { seq: 2, .. }
  ));

  // After snapshot install at local_now_ms > ttl_ms, view() reflects obs_at + ttl_ms (not bare ttl_ms).
  let snap_bytes = sm.export_snapshot();
  let mut sm2 = LeaseStateMachine::new();
  sm2
    .apply_snapshot(SpiSlot(7), &snap_bytes, 100_000)
    .unwrap();
  let v2 = sm2.view(ShardId(7)).unwrap();
  assert_eq!(v2.serviceable.unwrap().expire_ms, DeadlineMs(105_000));
}

#[derive(Clone)]
struct PreemptPeerHandler {
  node_id: NodeId,
  peer_id: NodeId,
  peer_addr: SocketAddr,
  client_ep: Rc<PlainEndpoint<MockDriver>>,
  req_cnt: Rc<Cell<u64>>,
  seq: Rc<Cell<u64>>,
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
      let next_seq = self.seq.get().saturating_add(1);
      self.seq.set(next_seq);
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
              seq: next_seq,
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
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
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
      seq: Rc::new(Cell::new(0)),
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
        match hio::select(pump_tok.aborted(), notify.notified()).await {
          hio::Either::Left(()) => break,
          hio::Either::Right(()) => pump_host.borrow_mut().drain_events(),
        }
      }
    });

    // Every proposal from node 2 is preempted by node 1's Decided message;
    // exponential backoff must bound retries within the 3s deadline (< 45 attempts)
    // and exit cleanly with NoQuorum.
    let resp = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 0,
        sync: true,
      },
      &tok,
    )
    .await;
    assert_eq!(resp, LeaseRpcResp::Err(WireLeaseErr::NoQuorum));
    let attempts = req_cnt.get();
    assert!(
      (20..=45).contains(&attempts),
      "expected bounded backoff attempts in [20, 45] over 3s, got {attempts}"
    );

    abort.abort();
    let _ = pump_task.await;
    srv1_task.cancel();
    let _ = srv1_task.await;
    node2.shutdown().await;
  });
}

#[test]
fn rv35_01_publish_and_renew_idempotent_replay_reuse_observed_expire_ms() {
  let mut sm = LeaseStateMachine::new();
  sm.apply_cmd(
    SpiSlot(0),
    LeaseCmd::BeginHandoff {
      shard: 9,
      owner: 3,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();
  let pub_grant = sm
    .apply_cmd(
      SpiSlot(1),
      LeaseCmd::Publish {
        shard: 9,
        owner: 3,
        epoch: 1,
        ttl_ms: 5_000,
      },
      100,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(pub_grant.expire_ms, DeadlineMs(5_100));

  // Idempotent Publish replay far in the future keeps observed deadline and matches view().
  let pub_replay = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::Publish {
        shard: 9,
        owner: 3,
        epoch: 1,
        ttl_ms: 5_000,
      },
      900_000,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(pub_replay, pub_grant);
  assert_eq!(sm.view(ShardId(9)).unwrap().serviceable, Some(pub_grant));

  // Snapshot install resets observed baseline; idempotent Publish & Renew retries must match view().
  let pub_snap = sm.export_snapshot();
  let mut sm_pub = LeaseStateMachine::new();
  sm_pub
    .apply_snapshot(SpiSlot(2), &pub_snap, 100_000)
    .unwrap();
  let pub_snap_replay = sm_pub
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Publish {
        shard: 9,
        owner: 3,
        epoch: 1,
        ttl_ms: 5_000,
      },
      500_000,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(pub_snap_replay.expire_ms, DeadlineMs(105_000));
  assert_eq!(
    sm_pub.view(ShardId(9)).unwrap().serviceable,
    Some(pub_snap_replay)
  );

  let renew_grant = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Renew {
        shard: 9,
        owner: 3,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      250,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(renew_grant.expire_ms, DeadlineMs(5_250));

  let renew_snap = sm.export_snapshot();
  let mut sm_ren = LeaseStateMachine::new();
  sm_ren
    .apply_snapshot(SpiSlot(3), &renew_snap, 200_000)
    .unwrap();
  let renew_snap_replay = sm_ren
    .apply_cmd(
      SpiSlot(4),
      LeaseCmd::Renew {
        shard: 9,
        owner: 3,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      800_000,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(renew_snap_replay.expire_ms, DeadlineMs(205_000));
  assert_eq!(
    sm_ren.view(ShardId(9)).unwrap().serviceable,
    Some(renew_snap_replay)
  );
}

#[test]
fn rv35_04_reconfig_in_progress_maps_to_no_quorum_and_retries_cleanly() {
  assert_eq!(
    DriverErr::from(ConsensusDriverErr::Consensus(
      ConsensusErr::ReconfigInProgress
    )),
    DriverErr::NoQuorum
  );

  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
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
        match hio::select(pump_tok.aborted(), notify.notified()).await {
          hio::Either::Left(()) => break,
          hio::Either::Right(()) => pump_host.borrow_mut().drain_events(),
        }
      }
    });

    // Pin n1 inside an uncommitted reconfiguration window (`has_uncommitted_config == true`).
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

    // Allow multiple ticks/retries while reconfig stays uncommitted.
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
  });
}

#[test]
fn sf20_fixed_width_codec_zero_alloc_and_strict_bounds() {
  let cases = [
    (
      LeaseCmd::BeginHandoff {
        shard: 1,
        owner: 2,
        expected_epoch: 3,
        expected_gen: 4,
        elapsed_ms: 5,
      },
      45_usize,
    ),
    (
      LeaseCmd::Publish {
        shard: 1,
        owner: 2,
        epoch: 3,
        ttl_ms: 4,
      },
      37_usize,
    ),
    (
      LeaseCmd::Renew {
        shard: 1,
        owner: 2,
        epoch: 3,
        prev_gen: 4,
        ttl_ms: 5,
      },
      45_usize,
    ),
    (
      LeaseCmd::Revoke {
        shard: 1,
        owner: 2,
        epoch: 3,
        seq: 4,
      },
      37_usize,
    ),
    (LeaseCmd::Barrier, 5_usize),
  ];

  let mut stack = [0_u8; MAX_LEASE_CMD_BYTES];
  for (cmd, expected_len) in cases {
    let n = encode_cmd_into(cmd, &mut stack);
    assert_eq!(n, expected_len);
    assert_eq!(&stack[..4], b"LSC1");
    assert_eq!(decode_cmd(&stack[..n]).unwrap(), cmd);

    // Truncated and trailing-byte payloads must fail decode_cmd strictly.
    assert!(decode_cmd(&stack[..n - 1]).is_err());
    let mut with_tail = stack[..n].to_vec();
    with_tail.push(0);
    assert!(decode_cmd(&with_tail).is_err());
  }

  let mut bad_tag = *b"LSC1\x09";
  assert!(decode_cmd(&bad_tag).is_err());
  bad_tag[0] = b'X';
  assert!(decode_cmd(&bad_tag).is_err());

  let mut map = HashMap::new();
  map.insert(
    10_u64,
    ShardAuthEntry {
      fenced_epoch: 4,
      state: ShardLeaseState::Empty,
    },
  );
  map.insert(
    3_u64,
    ShardAuthEntry {
      fenced_epoch: 2,
      state: ShardLeaseState::Pending { owner: 7, epoch: 2 },
    },
  );
  map.insert(
    7_u64,
    ShardAuthEntry {
      fenced_epoch: 5,
      state: ShardLeaseState::Serviceable {
        owner: 9,
        epoch: 5,
        seq: 3,
        ttl_ms: 1_500,
      },
    },
  );
  let snap = encode_snapshot(&map);
  assert_eq!(&snap[..4], b"LSS1");
  assert_eq!(&snap[4..8], &3_u32.to_le_bytes());
  assert_eq!(snap.len(), 8 + 3 * 49);
  assert_eq!(decode_snapshot(&snap).unwrap(), map);

  // Reject trailing bytes, truncated count/length, non-zero slack bytes, and invalid state tag.
  let mut snap_tail = snap.clone();
  snap_tail.push(0);
  assert!(decode_snapshot(&snap_tail).is_err());

  let mut snap_bad_cnt = snap.clone();
  snap_bad_cnt[4..8].copy_from_slice(&99_u32.to_le_bytes());
  assert!(decode_snapshot(&snap_bad_cnt).is_err());

  // First entry (sorted shard=3) is Pending at byte offset 8 + 16 (=24); set trailing slack byte nonzero.
  let mut snap_bad_slack = snap.clone();
  snap_bad_slack[8 + 41] = 1;
  assert!(decode_snapshot(&snap_bad_slack).is_err());

  // Set invalid tag=3 on first entry.
  let mut snap_bad_tag = snap;
  snap_bad_tag[8 + 16] = 3;
  assert!(decode_snapshot(&snap_bad_tag).is_err());
}
