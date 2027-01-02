//! Regression tests for `DF1_41`: `WitnessTopoHost` fail-closed snapshot/log decoding and waiter cleanup.

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, mem::take, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DurableLog, EnvelopeAck, HioFsDurableLog, M_ENVELOPE, SVC_WITNESS, WalIdentity, WitnessDriver,
  lease_sm::{
    host::{TAG_TOPO, WireJointSnapshot},
    rpc::{LeaseRpcResp, SVC_LEASE, WireLeaseErr},
    try_encode_snapshot,
  },
};
use anydb_cluster_topo::{TopoSnapshot, WireOverride, WireShardOverride, WireTopoSnapshot};
use anydb_kv_shard::lease_rpc::{LeaseViewReq, M_LEASE_VIEW};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::{EngineId, TopoVer};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, ResolvedRoles, validate_node_roles},
  server::{
    node_topo::{
      M_TOPO_LIFECYCLE, M_TOPO_WAIT_UPDATE, SVC_TOPO, WireLifecycleReq, WireSnapReq, WireSyncResp,
      WireTopoSnapshotBlob,
    },
    node_witness::{
      WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};
use ihash::HashMap;
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, Envelope, LEADER_PRIORITY, Msg, PersistRecord, Proposal, Slot, Snapshot, ValueKey,
};

thread_local! {
  static DF1_41_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = DF1_41_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-df1-41-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports")
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn witness_cfg(
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
) -> (DaemonCfg, ResolvedRoles) {
  let matches = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = build_cfg(&matches, FileCfg::default()).expect("daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr();
  let prev_engine = take(&mut cfg.engine);
  cfg.engine = AnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(dir.to_path_buf()),
      node_id: Some(1),
      worker_core_cnt: 1,
      ..prev_engine.shared
    },
    default_org_timeout: prev_engine.default_org_timeout,
    autoid: prev_engine.autoid,
    tls_mode: prev_engine.tls_mode,
  };
  cfg.node = NodeRoleCfg {
    enabled_role_li: vec![NodeRole::Consensus],
    peer_listen: Some(peer_base),
    consensus_peer_li: peers,
    cluster_id: Some(1),
    dns_enabled: Some(false),
    mail_enabled: Some(false),
    ..cfg.node
  };
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles =
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("valid consensus role");
  (cfg, roles)
}

async fn seed_joint_snapshot(dir: &Path, topo_bytes: Vec<u8>) {
  let witness_dir = dir.join("witness-node-1");
  let id = WalIdentity::new(1, 1).expect("bound identity");
  let mut fs_log = HioFsDurableLog::open_bound(hio::current_driver().clone(), witness_dir, id)
    .await
    .expect("open fs durable log");
  let _ = fs_log.load().await.expect("load fs durable log");
  let cons_cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 4,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  };
  let drv = WitnessDriver::open(cons_cfg, CrashableMemLog::new(), 0)
    .await
    .expect("seed driver");
  let mut recs = drv.replica().export_checkpoint(None);
  drop(drv);

  let lease_bytes = try_encode_snapshot(&HashMap::default()).expect("empty lease snap");
  let joint_bytes = icode::encode(&WireJointSnapshot {
    lease_bytes: lease_bytes.as_slice(),
    topo_bytes: topo_bytes.as_slice(),
  });
  for rec in &mut recs {
    if let PersistRecord::Meta {
      next_commit_slot,
      snap_through,
      ..
    } = rec
    {
      *next_commit_slot = 3;
      *snap_through = Some(Slot(2));
    }
  }
  recs.push(PersistRecord::Snapshot(Snapshot::new(Slot(2), joint_bytes)));
  fs_log
    .replace_checkpoint(&recs)
    .await
    .expect("replace checkpoint");
}

async fn call_topo_wait(
  cli: &RpcClient<hio::PlatDriver>,
  min_ver: u64,
  wait_ms: u64,
) -> WireSyncResp {
  let req = WireSnapReq { min_ver, wait_ms };
  cli
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_WAIT_UPDATE,
      &req,
      CallOpts::default().with_timeout(Duration::from_secs(10)),
    )
    .await
    .expect("topo wait rpc")
}

async fn call_topo_set_shards(cli: &RpcClient<hio::PlatDriver>, shard_count: u32) -> WireSyncResp {
  let req = WireLifecycleReq::SetShardCount { shard_count };
  cli
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_LIFECYCLE,
      &req,
      CallOpts::default().with_timeout(Duration::from_secs(5)),
    )
    .await
    .expect("topo lifecycle rpc")
}

async fn assert_bad_snapshot_fences_node(tag: &str, topo_bytes: Vec<u8>) {
  let dir = unique_dir(tag);
  let w_base = free_peer_block();
  let (cfg, roles) = witness_cfg(&dir, w_base, Vec::new());
  seed_joint_snapshot(&dir, topo_bytes).await;

  let stop = Shutdown::new();
  let relay = WitnessRelayMesh::new(1);
  let handle = boot_node_witness_with_relay_and_cluster_identity(
    &cfg,
    roles,
    WitnessBootOpts {
      node_id: 1,
      core_idx: 0,
      relay: Some(relay),
      cluster_identity: None,
    },
    &stop,
  )
  .await
  .expect("boot witness")
  .expect("handle");

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 0)),
  )
  .expect("bind cli");
  let conn = cli_ep
    .connect(peer_offset(w_base, 2))
    .await
    .expect("connect witness");
  let cli = RpcClient::new(conn.clone());

  let t0 = Instant::now();
  let wait_resp = call_topo_wait(&cli, 1, 5_000).await;
  assert!(
    t0.elapsed() < Duration::from_secs(2),
    "{tag}: wait update must fail immediately without 5s hang"
  );
  assert!(
    matches!(wait_resp, WireSyncResp::Err { .. }),
    "{tag}: expected WireSyncResp::Err, got {wait_resp:?}"
  );

  let set_resp = call_topo_set_shards(&cli, 32).await;
  assert!(
    matches!(set_resp, WireSyncResp::Err { .. }),
    "{tag}: expected fenced lifecycle err, got {set_resp:?}"
  );

  let lease_resp: LeaseRpcResp = cli
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq {
        shard: 0,
        sync: false,
      },
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .expect("lease view rpc");
  assert!(
    matches!(
      lease_resp,
      LeaseRpcResp::Err(WireLeaseErr::TornLog { offset: _ })
    ),
    "{tag}: expected LeaseRpcResp::Err(TornLog), got {lease_resp:?}"
  );

  conn.close().await;
  stop.trigger();
  let _ = handle.await;
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn df1_41_snapshot_decode_and_merge_errors_fail_closed_without_hanging() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    // 1. Empty topo_bytes inside "WS" joint snapshot.
    assert_bad_snapshot_fences_node("empty_topo", Vec::new()).await;

    // 2. Corrupt WireTopoSnapshotBlob payload.
    assert_bad_snapshot_fences_node("bad_blob", vec![0xFF, 0xFE, 0xFD, 0xFC]).await;

    // 3. Valid WireTopoSnapshotBlob carrying corrupt WireTopoSnapshot (invalid override reason).
    let bad_snap_blob = icode::encode(&WireTopoSnapshotBlob {
      shard_count: 16,
      snap: WireTopoSnapshot {
        ver: 1,
        shard_override_li: vec![WireShardOverride {
          shard: 0,
          entry: WireOverride {
            owner: 1,
            epoch: 1,
            expire_ms: None,
            reason: 255,
          },
          ver: 1,
        }],
        ..Default::default()
      },
      hwm_li: Vec::new(),
      retired_li: Vec::new(),
      ..Default::default()
    });
    assert_bad_snapshot_fences_node("bad_snap", bad_snap_blob).await;

    // 4. Valid WireTopoSnapshotBlob + TopoSnapshot wire failing MergeSnapshot (tombstone_gc_ver > ver).
    let invalid_snap = TopoSnapshot {
      ver: TopoVer(10),
      tombstone_gc_ver: TopoVer(99),
      ring: None,
      member_li: Vec::new(),
      shard_override_li: Vec::new(),
      shard_tombstone_li: Vec::new(),
      prefix_override_li: Vec::new(),
      prefix_tombstone_li: Vec::new(),
      shard_max_epoch_li: Vec::new(),
    };
    let bad_merge_blob = icode::encode(&WireTopoSnapshotBlob {
      shard_count: 16,
      snap: invalid_snap.to_wire(),
      hwm_li: Vec::new(),
      retired_li: Vec::new(),
      ..Default::default()
    });
    assert_bad_snapshot_fences_node("bad_merge", bad_merge_blob).await;
  }));
}

#[test]
fn df1_41_corrupt_topo_log_wakes_waiters_and_clears_pending_immediately() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let dir = unique_dir("corrupt_log");
    let w_base = free_peer_block();
    let p2_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("bind p2");
    let p2_addr = p2_ep.local_addr().expect("p2 addr");

    let (cfg, roles) = witness_cfg(
      &dir,
      w_base,
      vec![(1, peer_offset(w_base, 2)), (2, p2_addr)],
    );
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .expect("boot witness")
    .expect("handle");

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("bind cli");
    let cli_conn = cli_ep
      .connect(peer_offset(w_base, 2))
      .await
      .expect("connect witness");
    let cli = RpcClient::new(cli_conn.clone());

    // Register both an active M_TOPO_WAIT_UPDATE waiter (10s) and a pending M_TOPO_LIFECYCLE commit (5s).
    let cli_wait = cli.clone();
    let wait_task = spawn_local(async move {
      let t0 = Instant::now();
      let resp = call_topo_wait(&cli_wait, 999, 10_000).await;
      (t0.elapsed(), resp)
    });
    let cli_pending = cli.clone();
    let pending_task = spawn_local(async move {
      let t0 = Instant::now();
      let resp = call_topo_set_shards(&cli_pending, 32).await;
      (t0.elapsed(), resp)
    });

    sleep(Duration::from_millis(50)).await;

    // Peer 2 sends a corrupt TAG_TOPO Decided entry at Slot(0) before the pending proposal can decide.
    let p2_conn = p2_ep
      .connect(peer_offset(w_base, 2))
      .await
      .expect("p2 connect");
    let wire_decided = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 1,
            seq: 1,
          },
          payload: vec![TAG_TOPO, 0xFF, 0xFE, 0xFD, 0xFC],
        },
      },
    });
    let ack: EnvelopeAck = RpcClient::new(p2_conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &wire_decided,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("send corrupt decided");
    assert!(ack.ok);

    let (wait_dt, wait_resp) = wait_task.await.expect("wait task");
    assert!(
      wait_dt < Duration::from_secs(2),
      "waiter hung for {wait_dt:?} instead of failing immediately"
    );
    assert!(
      matches!(wait_resp, WireSyncResp::Err { .. }),
      "expected WireSyncResp::Err, got {wait_resp:?}"
    );

    let (pend_dt, pend_resp) = pending_task.await.expect("pending task");
    assert!(
      pend_dt < Duration::from_secs(2),
      "pending caller hung for {pend_dt:?} instead of failing immediately"
    );
    assert!(
      matches!(pend_resp, WireSyncResp::Err { .. }),
      "expected WireSyncResp::Err, got {pend_resp:?}"
    );

    let lease_resp: LeaseRpcResp = cli
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 0,
          sync: false,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("lease view rpc");
    assert!(
      matches!(
        lease_resp,
        LeaseRpcResp::Err(WireLeaseErr::TornLog { offset: _ })
      ),
      "expected LeaseRpcResp::Err(TornLog), got {lease_resp:?}"
    );

    p2_conn.close().await;
    cli_conn.close().await;
    stop.trigger();
    let _ = handle.await;
    let _ = fs::remove_dir_all(&dir);
  }));
}

#[test]
fn df1_43_svc_topo_icode_default_compat_and_heartbeat_reject() {
  use anydb_cluster_topo::{WireEndpoint, WireLocality, single_endpoint_set, to_wire_endpoint_li};
  use anydb_spi_cluster::NodeRoleMask;
  use anydb_spi_type::{NetClass, PlaneMask};
  use anydb_srv::server::node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_HEARTBEAT, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
    WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireHeartbeatReject, WireHeartbeatReq,
    WireHeartbeatResp, WireIncarnationHwm, WireShardGrant, WireShardOpReq, WireUpdateEndpointsReq,
  };
  use icode::{Decode, Encode};

  // Older truncated wire payload decoded by current #[icode(default)] SVC_TOPO structs.
  #[derive(Encode, Decode)]
  struct WireSnapReqVPrev {
    min_ver: u64,
  }
  #[derive(Encode, Decode)]
  struct WireShardGrantVPrev {
    shard_id: u64,
    owner: u64,
  }
  #[derive(Encode, Decode)]
  struct WireTopoSnapshotBlobVPrev {
    shard_count: u32,
  }

  let snap_req: WireSnapReq =
    icode::decode(&icode::encode(&WireSnapReqVPrev { min_ver: 7 })).unwrap();
  assert_eq!(snap_req.min_ver, 7);
  assert_eq!(snap_req.wait_ms, 0);

  let grant: WireShardGrant = icode::decode(&icode::encode(&WireShardGrantVPrev {
    shard_id: 3,
    owner: 9,
  }))
  .unwrap();
  assert_eq!((grant.shard_id, grant.owner, grant.epoch), (3, 9, 0));

  let blob: WireTopoSnapshotBlob = icode::decode(&icode::encode(&WireTopoSnapshotBlobVPrev {
    shard_count: 16,
  }))
  .unwrap();
  assert_eq!(blob.shard_count, 16);
  assert!(blob.hwm_li.is_empty());

  // Future trailing fields skipped cleanly by current Wire* structs.
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct WireAllocIncRespVNext {
    ok: bool,
    incarnation: u64,
    ver: u64,
    shard_count: u32,
    snap: Option<WireTopoSnapshot>,
    err: String,
    lease_hint_ms: u64,
  }
  let future_alloc = WireAllocIncRespVNext {
    ok: true,
    incarnation: 5,
    ver: 2,
    shard_count: 8,
    snap: Some(WireTopoSnapshot::default()),
    err: String::new(),
    lease_hint_ms: 500,
  };
  let dec_alloc: WireAllocIncResp = icode::decode(&icode::encode(&future_alloc)).unwrap();
  assert_eq!(
    (
      dec_alloc.ok,
      dec_alloc.incarnation,
      dec_alloc.ver,
      dec_alloc.shard_count
    ),
    (true, 5, 2, 8)
  );
  assert!(dec_alloc.snap.is_some());
  let _ = (
    WireEndpoint::default(),
    WireLocality::default(),
    WireIncarnationHwm::default(),
  );

  // DF1_42: native icode ShardCtrlReq / ShardDrainReq / ShardCtrlResp + #[icode(default)] compat.
  let ctrl_wire = icode::encode(&ShardCtrlReq { shard_id: 17 });
  assert!(icode::decode::<ShardDrainReq>(&ctrl_wire).is_err());
  let drain_req = ShardDrainReq {
    shard_id: 17,
    expected_owner: 11,
    expected_epoch: 3,
  };
  assert_eq!(
    icode::decode::<ShardDrainReq>(&icode::encode(&drain_req)).unwrap(),
    drain_req
  );
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct ShardCtrlRespVNext {
    ok: bool,
    epoch: u64,
    err: String,
    retry_after_ms: u32,
  }
  let future_ctrl_resp = ShardCtrlRespVNext {
    ok: true,
    epoch: 44,
    err: String::new(),
    retry_after_ms: 250,
  };
  let cur_ctrl_resp: ShardCtrlResp = icode::decode(&icode::encode(&future_ctrl_resp)).unwrap();
  assert_eq!(
    cur_ctrl_resp,
    ShardCtrlResp {
      ok: true,
      epoch: 44,
      err: String::new(),
    }
  );

  // Verify forward/backward #[icode(default)] roundtrip on all remaining SVC_TOPO named structs.
  #[derive(Encode, Decode)]
  struct WireAnnounceReqVPrev {
    id: u64,
    incarnation: u64,
  }
  #[derive(Encode, Decode)]
  struct WireAllocIncReqVPrev {
    id: u64,
  }
  #[derive(Encode, Decode)]
  struct WireHeartbeatReqVPrev {
    node_id: u64,
  }
  #[derive(Encode, Decode)]
  struct WireHeartbeatRespVPrev {
    ok: bool,
  }
  #[derive(Encode, Decode)]
  struct WireShardOpReqVPrev {
    shard_id: u64,
    owner: u64,
  }
  #[derive(Encode, Decode)]
  struct WireUpdateEndpointsReqVPrev {
    id: u64,
    incarnation: u64,
  }
  assert!(matches!(
    icode::decode::<WireAnnounceReq>(&icode::encode(&WireAnnounceReqVPrev {
      id: 4,
      incarnation: 9,
    })),
    Ok(ann) if (ann.id, ann.incarnation, ann.active) == (4, 9, false)
  ));
  assert!(matches!(
    icode::decode::<WireAllocIncReq>(&icode::encode(&WireAllocIncReqVPrev { id: 5 })),
    Ok(alloc) if (alloc.id, alloc.now_ms) == (5, 0)
  ));
  assert!(matches!(
    icode::decode::<WireHeartbeatReq>(&icode::encode(&WireHeartbeatReqVPrev { node_id: 6 })),
    Ok(hb_req) if (hb_req.node_id, hb_req.incarnation) == (6, 0)
  ));
  assert!(matches!(
    icode::decode::<WireHeartbeatResp>(&icode::encode(&WireHeartbeatRespVPrev { ok: true })),
    Ok(hb_resp) if (hb_resp.ok, hb_resp.reason) == (true, WireHeartbeatReject::None)
  ));
  assert!(matches!(
    icode::decode::<WireShardOpReq>(&icode::encode(&WireShardOpReqVPrev {
      shard_id: 8,
      owner: 2,
    })),
    Ok(op_req) if (op_req.shard_id, op_req.owner, op_req.epoch, op_req.remove) == (8, 2, 0, false)
  ));
  assert!(matches!(
    icode::decode::<WireUpdateEndpointsReq>(&icode::encode(
      &WireUpdateEndpointsReqVPrev {
        id: 7,
        incarnation: 3,
      },
    )),
    Ok(up_req) if (up_req.id, up_req.incarnation, up_req.expected_ver) == (7, 3, 0)
  ));

  // Live witness rejects unknown/stale heartbeat with ok == false + typed WireHeartbeatReject,
  // and handles M_TOPO_WAIT_UPDATE timeout + immediate sync cleanly.
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let dir = unique_dir("hb_reject");
    let w_base = free_peer_block();
    let (cfg, roles) = witness_cfg(&dir, w_base, Vec::new());
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .expect("boot witness")
    .expect("handle");

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("bind cli");
    let conn = cli_ep
      .connect(peer_offset(w_base, 2))
      .await
      .expect("connect witness");
    let cli = RpcClient::new(conn.clone());

    let hb_resp: WireHeartbeatResp = cli
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 99,
          incarnation: 1,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("hb rpc");
    assert!(!hb_resp.ok);
    assert_eq!(hb_resp.reason, WireHeartbeatReject::StaleOrDownMember);

    let wait_unchanged = call_topo_wait(&cli, 1, 20).await;
    assert!(
      matches!(wait_unchanged, WireSyncResp::Unchanged { ver: 0, .. }),
      "expected Unchanged after wait timeout, got {wait_unchanged:?}"
    );
    let ep_set = single_endpoint_set(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_601),
      NetClass::Private,
      PlaneMask::ALL,
    );
    assert!(ep_set.is_ok());
    let endpoint_li = ep_set.map_or_else(|_| Vec::new(), |set| to_wire_endpoint_li(&set));
    let alloc_ok = cli
      .unary_with_opts::<WireAllocIncReq, WireAllocIncResp>(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq {
          id: 10,
          locality: WireLocality::default(),
          endpoint_li,
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::EMPTY.raw(),
          active: false,
          now_ms: 1,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await;
    assert!(matches!(alloc_ok, Ok(WireAllocIncResp { ok: true, .. })));
    let wait_immediate = call_topo_wait(&cli, 0, 20).await;
    assert!(
      matches!(wait_immediate, WireSyncResp::Snapshot { ver, .. } if ver >= 1),
      "expected immediate Snapshot from M_TOPO_WAIT_UPDATE, got {wait_immediate:?}"
    );

    conn.close().await;
    stop.trigger();
    let _ = handle.await;
    let _ = fs::remove_dir_all(&dir);
  }));
}
