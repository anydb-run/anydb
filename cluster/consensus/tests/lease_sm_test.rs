//! Deterministic state-machine and framing tests for `LeaseStateMachine` (`RV5_01`, `RV25_01`, `RV35_01`, `CS3_03`).

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Duration};

use anydb_cluster_consensus::{
  EnvelopeAck, EnvelopeMsg, SnapChunkMsg, SnapCreditMsg, SnapEndMsg, SnapStreamMeta, SnapStreamReq,
  WireProposal, WireSummary, WireValueKey,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, ShardAuthEntry, ShardLeaseState, encode_cmd,
    host::{TAG_LEASE, TAG_TOPO, WireJointSnapshot, WitnessLeaseHost},
    rpc::{
      LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
      LeaseVerifyReq, LeaseViewReq, WireLeaseErr, WireLeaseView,
    },
    try_encode_snapshot,
  },
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_spi_cluster::{DriverErr, Slot as SpiSlot};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId as SpiNodeId, ShardId, TopoVer};
use fixture::{new_mock_runtime, start_single_witness};
use hio::time::sleep;
use hio_net::NetCore;
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};
use noop_sink::NoopTopoSink;
use quepaxa_io::Slot;

#[test]
fn rv5_01_lease_sm_handoff_takeover_and_publish_idempotency() {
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
  let first = sm
    .apply_cmd(
      SpiSlot(1),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 500,
      },
      120,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(first.expire_ms, DeadlineMs(620));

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

  let retry = sm
    .apply_cmd(
      SpiSlot(3),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 500,
      },
      450,
    )
    .unwrap()
    .unwrap()
    .unwrap();
  assert_eq!(retry, first);
  assert!(matches!(
    sm.lease_state(ShardId(1)),
    ShardLeaseState::Serviceable { seq: 1, .. }
  ));

  let ttl_mismatch = sm
    .apply_cmd(
      SpiSlot(4),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 2_000,
      },
      460,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(ttl_mismatch, DriverErr::InvalidInput(_)));

  let takeover = sm
    .apply_cmd(
      SpiSlot(5),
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

  let after_takeover_publish = sm
    .apply_cmd(
      SpiSlot(6),
      LeaseCmd::Publish {
        shard: 1,
        owner: 10,
        epoch: 1,
        ttl_ms: 500,
      },
      610,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    after_takeover_publish,
    DriverErr::StaleEpoch { .. }
  ));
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
  assert!(matches!(unexpired_handoff, DriverErr::LeaseActive));
  assert_eq!(sm.view(ShardId(7)).unwrap().fenced_epoch, Epoch(1));
  assert!(matches!(
    sm.lease_state(ShardId(7)),
    ShardLeaseState::Serviceable { seq: 2, .. }
  ));

  let snap_bytes = sm.try_export_snapshot().unwrap();
  let mut sm2 = LeaseStateMachine::new();
  sm2
    .apply_snapshot(SpiSlot(7), &snap_bytes, 100_000)
    .unwrap();
  assert_eq!(
    sm2.view(ShardId(7)).unwrap().serviceable.unwrap().expire_ms,
    DeadlineMs(105_000)
  );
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

  let pub_snap = sm.try_export_snapshot().unwrap();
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

  let renew_snap = sm.try_export_snapshot().unwrap();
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
fn cs3_03_empty_and_pending_enforce_expected_epoch_and_revoke_after_publish() {
  let mut sm = LeaseStateMachine::new();

  // Wrong expected_epoch on Empty state fails with StaleEpoch.
  let empty_stale = sm
    .apply_cmd(
      SpiSlot(0),
      LeaseCmd::BeginHandoff {
        shard: 3,
        owner: 1,
        expected_epoch: 2,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      100,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    empty_stale,
    DriverErr::StaleEpoch {
      expected: Epoch(0),
      actual: Epoch(2),
    }
  ));

  // Pending state rejects concurrent BeginHandoff carrying mismatched expected_epoch.
  sm.apply_cmd(
    SpiSlot(1),
    LeaseCmd::BeginHandoff {
      shard: 3,
      owner: 1,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    },
    100,
  )
  .unwrap()
  .unwrap();
  let pending_stale = sm
    .apply_cmd(
      SpiSlot(2),
      LeaseCmd::BeginHandoff {
        shard: 3,
        owner: 2,
        expected_epoch: 0,
        expected_gen: 0,
        elapsed_ms: 0,
      },
      110,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(
    pending_stale,
    DriverErr::StaleEpoch {
      expected: Epoch(1),
      actual: Epoch(0),
    }
  ));
  assert!(matches!(
    sm.lease_state(ShardId(3)),
    ShardLeaseState::Pending { owner: 1, epoch: 1 }
  ));

  // Revoke clears serviceable lease and rejects subsequent Publish at same epoch.
  sm.apply_cmd(
    SpiSlot(3),
    LeaseCmd::Publish {
      shard: 3,
      owner: 1,
      epoch: 1,
      ttl_ms: 1_000,
    },
    120,
  )
  .unwrap()
  .unwrap();
  sm.apply_cmd(
    SpiSlot(4),
    LeaseCmd::Revoke {
      shard: 3,
      owner: 1,
      epoch: 1,
      seq: 1,
    },
    130,
  )
  .unwrap()
  .unwrap();
  assert_eq!(sm.view(ShardId(3)).unwrap().serviceable, None);
  let after_revoke = sm
    .apply_cmd(
      SpiSlot(5),
      LeaseCmd::Publish {
        shard: 3,
        owner: 1,
        epoch: 1,
        ttl_ms: 1_000,
      },
      140,
    )
    .unwrap()
    .unwrap_err();
  assert!(matches!(after_revoke, DriverErr::InvalidInput(_)));
}

#[test]
fn rv5_01_rejects_bare_snapshot_and_untagged_lc_commit() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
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
    let bare_snap = try_encode_snapshot(&map).unwrap();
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

    let log2 = CrashableMemLog::new();
    let w2 = start_single_witness(log2, mock_core).await;
    let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w2),
      NoopTopoSink,
    )));
    let untagged_cmd = encode_cmd(LeaseCmd::Barrier);
    w2.propose(untagged_cmd).await.unwrap();
    host2.borrow_mut().drain_events();
    let view_resp2 = host2.borrow().view_resp(ShardId(1));
    assert!(
      matches!(view_resp2, LeaseRpcResp::Err(WireLeaseErr::TornLog { .. })),
      "expected TornLog on untagged command payload, got {view_resp2:?}"
    );
    w2.shutdown().await;
  }));
}

#[test]
fn rl4_05_maybe_compact_rechecks_seen_topo_after_yield() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let w = start_single_witness(CrashableMemLog::new(), mock_core).await;
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    let mut barrier_payload = vec![TAG_LEASE];
    barrier_payload.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
    for _ in 0..64 {
      w.propose(barrier_payload.clone()).await.unwrap();
    }
    host.borrow_mut().drain_events();
    assert!(w.last_snapshot().is_none());

    let get_topo_called = Rc::new(Cell::new(false));
    let cb_flag = Rc::clone(&get_topo_called);
    WitnessLeaseHost::maybe_compact(&host, &tok, false, move || {
      cb_flag.set(true);
      Vec::new()
    });

    // Inject a TAG_TOPO commit before yielding to the spawned compaction task so it
    // lands inside yield_now() -> drain_events() transition window.
    w.propose(vec![TAG_TOPO, 0x42]).await.unwrap();
    sleep(Duration::from_millis(25)).await;

    assert!(
      !get_topo_called.get(),
      "maybe_compact must abort before packing empty topo_bytes after seeing TAG_TOPO post-yield"
    );
    assert!(
      w.last_snapshot().is_none(),
      "must not compact Slot(64) TAG_TOPO with empty topo_bytes"
    );

    w.shutdown().await;
  }));
}

#[test]
fn df1_45_wire_icode_default_and_lossless_driver_err_roundtrip() {
  use icode::{Decode, Encode};

  // 1. Unified SnapChunkMsg zero-copy borrowed encode == owned encode & decodes identically.
  let raw_chunk = vec![0xA5_u8; 64];
  let borrowed_bytes = icode::encode(&SnapChunkMsg {
    seq: 3,
    offset: 192,
    data: raw_chunk.as_slice(),
  });
  let owned_bytes = icode::encode(&SnapChunkMsg {
    seq: 3,
    offset: 192,
    data: raw_chunk.clone(),
  });
  assert_eq!(borrowed_bytes, owned_bytes);
  let decoded_chunk: SnapChunkMsg = icode::decode(&borrowed_bytes).unwrap();
  assert_eq!(
    (decoded_chunk.seq, decoded_chunk.offset, decoded_chunk.data),
    (3, 192, raw_chunk)
  );

  // 2. Old reads new & new reads old across WireJointSnapshot, SnapChunkMsg, codec & rpc structs.
  #[derive(Encode, Decode)]
  struct WireJointPrev {
    lease_bytes: Vec<u8>,
  }
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct WireJointNext {
    lease_bytes: Vec<u8>,
    topo_bytes: Vec<u8>,
    extra_meta: Vec<u8>,
  }
  let cur_joint: WireJointSnapshot = icode::decode(&icode::encode(&WireJointPrev {
    lease_bytes: vec![1, 2, 3],
  }))
  .unwrap();
  assert_eq!(
    (cur_joint.lease_bytes, cur_joint.topo_bytes),
    (vec![1, 2, 3], Vec::new())
  );

  let next_joint_raw = icode::encode(&WireJointNext {
    lease_bytes: vec![4, 5],
    topo_bytes: vec![6, 7],
    extra_meta: vec![8, 9],
  });
  let decoded_joint: WireJointSnapshot = icode::decode(&next_joint_raw).unwrap();
  assert_eq!(
    (decoded_joint.lease_bytes, decoded_joint.topo_bytes),
    (vec![4, 5], vec![6, 7])
  );

  #[derive(Encode, Decode)]
  struct LeasePublishPrev {
    shard: u64,
    owner: u64,
  }
  let cur_pub: LeasePublishReq =
    icode::decode(&icode::encode(&LeasePublishPrev { shard: 9, owner: 2 })).unwrap();
  assert_eq!(
    (cur_pub.shard, cur_pub.owner, cur_pub.epoch, cur_pub.ttl_ms),
    (9, 2, 0, 0)
  );

  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct WireValueKeyNext {
    origin: u64,
    incarnation: u64,
    seq: u64,
    trace_id: u64,
  }
  let dec_vk: WireValueKey = icode::decode(&icode::encode(&WireValueKeyNext {
    origin: 1,
    incarnation: 2,
    seq: 3,
    trace_id: 99,
  }))
  .unwrap();
  assert_eq!(
    dec_vk,
    WireValueKey {
      origin: 1,
      incarnation: 2,
      seq: 3
    }
  );

  let _ = (
    WireProposal::default(),
    WireSummary::default(),
    EnvelopeMsg::default(),
    EnvelopeAck::default(),
    SnapStreamReq::default(),
    SnapStreamMeta::default(),
    SnapCreditMsg::default(),
    SnapEndMsg::default(),
    LeaseBeginHandoffReq::default(),
    LeaseRenewReq::default(),
    LeaseRevokeReq::default(),
    LeaseVerifyReq::default(),
    LeaseViewReq::default(),
    WireLeaseView::default(),
  );

  // 3. Exhaustive lossless WireLeaseErr <-> DriverErr roundtrip for all 14 variants.
  let all_errs = [
    DriverErr::Fenced,
    DriverErr::StaleEpoch {
      expected: Epoch(12),
      actual: Epoch(7),
    },
    DriverErr::StaleVer {
      expected: TopoVer(9),
      actual: TopoVer(4),
    },
    DriverErr::NotLeader {
      hint: Some(SpiNodeId(3)),
    },
    DriverErr::NotLeader { hint: None },
    DriverErr::TornLog { offset: 4096 },
    DriverErr::Partitioned(SpiNodeId(5)),
    DriverErr::NoQuorum,
    DriverErr::NotRoutable(SpiNodeId(8)),
    DriverErr::LeaseExpired,
    DriverErr::LeaseActive,
    DriverErr::InvalidInput("bad shard".into()),
    DriverErr::NotFound("missing grant".into()),
    DriverErr::Io("disk offline".into()),
    DriverErr::Internal("bug".into()),
  ];
  for err in all_errs {
    let wire = WireLeaseErr::from(&err);
    let wire_bytes = icode::encode(&wire);
    let dec_wire: WireLeaseErr = icode::decode(&wire_bytes).unwrap();
    assert_eq!(dec_wire, wire);
    let back = DriverErr::from(dec_wire);
    assert_eq!(back, err);
  }
}
