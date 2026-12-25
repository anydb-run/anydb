//! Tests for `RV5_01`: lossless concurrent lease proposals, single `hio` clock,
//! strict `JOINT_SNAP_MAGIC` / `TAG_LEASE` framing, and `icode` codec roundtrips.

use core::cell::RefCell;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, PendingHandoff, ServiceableLease, ShardAuthEntry, decode_cmd,
    decode_snapshot, encode_cmd, encode_snapshot,
    host::{WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_spi_cluster::{DriverErr, DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio::{MockRuntime, mock::MockDriver, spawn_local};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Slot};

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
        pending: None,
        serviceable: Some(ServiceableLease {
          owner: 1,
          epoch: 1,
          seq: 1,
          ttl_ms: 1000,
        }),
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
    assert!(untagged_lc.starts_with(b"LC"));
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
      pending: Some(PendingHandoff { owner: 3, epoch: 2 }),
      serviceable: None,
    },
  );
  snap_map.insert(
    2,
    ShardAuthEntry {
      fenced_epoch: 5,
      pending: None,
      serviceable: Some(ServiceableLease {
        owner: 4,
        epoch: 5,
        seq: 7,
        ttl_ms: 900,
      }),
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
  assert_eq!(sm.serviceable_entry(ShardId(42)).unwrap().seq, 1);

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
