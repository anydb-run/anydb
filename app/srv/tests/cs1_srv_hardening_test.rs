//! Regression and hardening integration tests covering `CS1_04`, `CS1_28`, `CS1_29`, `CS1_30`, `CS1_31`, `CS1_44`, and `PF2_13`.

#![cfg(all(
  feature = "role-consensus",
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  )
))]

use core::{cell::Cell, error::Error, mem::take, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DurableLog, HioFsDurableLog, WalIdentity, WitnessDriver,
  lease_sm::{host::WireJointSnapshot, try_encode_snapshot},
};
use anydb_cluster_topo::{
  WireEndpoint, WireLocality, WireTopoSnapshot, single_endpoint_set, to_wire_endpoint_li,
  to_wire_locality,
};
use anydb_mock_cluster::CrashableMemLog;
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::{EngineId, Locality, NetClass, PlaneMask};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, ResolvedRoles, validate_node_roles},
  server::{
    node_topo::{
      M_TOPO_INIT_FORMAT, M_TOPO_LIFECYCLE, MAX_VIRTUAL_SHARD_CNT, ROUTE_ALG_MEMENTO_V1, SVC_TOPO,
      WireInitFormatReq, WireInitFormatResp, WireLifecycleReq, WireSyncResp, WireTopoSnapshotBlob,
    },
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh, WitnessStatus,
      boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_driver, current_net_core, time::timeout};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use ihash::HashMap;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Slot, Snapshot};
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

#[path = "cs1_srv_hardening_test/relay_and_clock.rs"]
mod relay_and_clock;
#[path = "cs1_srv_hardening_test/state_and_perf.rs"]
mod state_and_perf;
#[path = "cs1_srv_hardening_test/witness_revoke_edge.rs"]
mod witness_revoke_edge;

pub(crate) type TestResult = Result<(), Box<dyn Error>>;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(5);

thread_local! {
  static CS1_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(crate) struct TempDir(pub(crate) PathBuf);

impl TempDir {
  pub(crate) fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = CS1_SEQ.with(|c| {
      let n = c.get() + 1;
      c.set(n);
      n
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-cs1-{tag}-{}-{nonce}-{seq}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    Ok(Self(dir))
  }

  pub(crate) fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

pub(crate) fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let l = TcpListener::bind("127.0.0.1:0")?;
  Ok(l.local_addr()?)
}

pub(crate) fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0")
      && let Ok(addr) = u0.local_addr()
    {
      let base = addr.port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

pub(crate) fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(crate) fn witness_cfg(
  dir: &Path,
  peer_base: SocketAddr,
  shard_count: Option<u32>,
  heartbeat_ms: Option<u64>,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr()?;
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
  cfg.dir_services.heartbeat_ms = heartbeat_ms;
  cfg.node = NodeRoleCfg {
    enabled_role_li: vec![NodeRole::Consensus],
    peer_listen: Some(peer_base),
    shard_count,
    cluster_id: Some(1),
    dns_enabled: Some(false),
    mail_enabled: Some(false),
    ..cfg.node
  };
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

pub(crate) fn loopback_ep(id: u8) -> Result<PlainEndpoint<hio::PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, id)),
  )?)
}

pub(crate) fn wire_net(port: u16) -> Result<(WireLocality, Vec<WireEndpoint>), Box<dyn Error>> {
  let ep_set = single_endpoint_set(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
    NetClass::Private,
    PlaneMask::ALL,
  )?;
  Ok((
    to_wire_locality(Locality::default()),
    to_wire_endpoint_li(&ep_set),
  ))
}

pub(crate) async fn query_witness_status(
  relay: &WitnessRelayMesh,
) -> Result<WitnessStatus, Box<dyn Error>> {
  let (reply, rx) = mpmc::one_async();
  relay
    .ctrl_tx()
    .send(WitnessCtrlCmd::Status { reply })
    .await?;
  Ok(timeout(TIMEOUT, rx.recv()).await???)
}

#[test]
fn cs1_04_set_shard_count_and_init_format_enforce_bounds_and_preflight() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // 1. Configured witness rejects zero, oversized, and conflicting SetShardCount before consensus.
    let dir = TempDir::new("cs1_04_cfg")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let (cfg, roles) = witness_cfg(dir.path(), w_base, Some(16), None)?;
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("missing witness handle")?;

    let ep = loopback_ep(1)?;
    let conn = ep.connect(w_addr).await?;
    let rpc = RpcClient::new(conn.clone());

    for bad_sc in [0_u32, MAX_VIRTUAL_SHARD_CNT + 1, u32::MAX, 32] {
      let err = rpc
        .unary_with_opts::<WireLifecycleReq, WireSyncResp>(
          SVC_TOPO,
          M_TOPO_LIFECYCLE,
          &WireLifecycleReq::SetShardCount {
            shard_count: bad_sc,
          },
          CallOpts::default().with_timeout(TIMEOUT),
        )
        .await
        .expect_err("invalid or conflicting SetShardCount must fail preflight");
      assert!(
        matches!(err, RpcErr::Status { code: 400, .. }),
        "expected Status(400) for shard_count={bad_sc}, got {err:?}"
      );
    }

    // Witness stayed completely healthy and unfenced; valid InitFormat still commits 16.
    let st = query_witness_status(&relay).await?;
    assert!(!st.fenced);
    assert_eq!(st.committed_slot, None);
    assert!(st.term >= 1);
    assert_eq!(st.member_epoch, 0);

    let bad_init: WireInitFormatResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_INIT_FORMAT,
        &WireInitFormatReq {
          requested_shard_count: MAX_VIRTUAL_SHARD_CNT + 1,
          route_alg_ver: ROUTE_ALG_MEMENTO_V1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(!bad_init.ok);
    assert!(!bad_init.conflict);
    assert!(
      bad_init.err.contains("exceeds maximum"),
      "unexpected err: {}",
      bad_init.err
    );

    let ok_init: WireInitFormatResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_INIT_FORMAT,
        &WireInitFormatReq {
          requested_shard_count: 16,
          route_alg_ver: ROUTE_ALG_MEMENTO_V1,
        },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(ok_init.ok, "init_format failed: {}", ok_init.err);
    assert_eq!(ok_init.shard_count, 16);

    conn.close().await;
    stop.trigger();
    let _ = timeout(TIMEOUT, handle).await?;

    // 2. Unconfigured witness commits valid SetShardCount once, then rejects conflicting changes.
    let dir2 = TempDir::new("cs1_04_uncfg")?;
    let w_base2 = free_peer_block()?;
    let w_addr2 = peer_offset(w_base2, 2);
    let (cfg2, roles2) = witness_cfg(dir2.path(), w_base2, None, None)?;
    let stop2 = Shutdown::new();
    let relay2 = WitnessRelayMesh::new(1);
    let handle2 = boot_node_witness_with_relay_and_cluster_identity(
      &cfg2,
      roles2,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay2.clone()),
        cluster_identity: None,
      },
      &stop2,
    )
    .await?
    .ok_or("missing witness handle2")?;
    let ep2 = loopback_ep(2)?;
    let conn2 = ep2.connect(w_addr2).await?;
    let rpc2 = RpcClient::new(conn2.clone());

    let committed: WireSyncResp = rpc2
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::SetShardCount { shard_count: 8 },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(
      matches!(committed, WireSyncResp::Snapshot { shard_count: 8, .. }),
      "expected Snapshot(8), got {committed:?}"
    );
    let conflict_err = rpc2
      .unary_with_opts::<WireLifecycleReq, WireSyncResp>(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::SetShardCount { shard_count: 16 },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await
      .expect_err("second differing SetShardCount must fail preflight");
    assert!(matches!(conflict_err, RpcErr::Status { code: 400, .. }));
    assert!(!query_witness_status(&relay2).await?.fenced);

    conn2.close().await;
    stop2.trigger();
    let _ = timeout(TIMEOUT, handle2).await?;
    Ok(())
  }))
}

#[test]
fn cs1_44_timing_clamps_snapshot_single_format_and_pf2_13_witness_status_contract() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // 1. heartbeat_ms = 0 is rejected; heartbeat_ms = 2 succeeds with bounded tick (>= 10ms) and exposes PF2_13 fields.
    let dir_zero = TempDir::new("cs1_44_hb0")?;
    let (mut cfg_zero, roles_zero) =
      witness_cfg(dir_zero.path(), free_peer_block()?, Some(8), None)?;
    cfg_zero.dir_services.heartbeat_ms = Some(0);
    let cfg_err = validate_node_roles(&cfg_zero, CompiledRoleMask::current(), &[])
      .err()
      .ok_or("config heartbeat_ms=0 must fail")?;
    assert!(matches!(cfg_err, SrvError::Invalid(ref msg) if msg.contains("heartbeat_ms")));
    let stop_zero = Shutdown::new();
    let err = boot_node_witness_with_relay_and_cluster_identity(
      &cfg_zero,
      roles_zero,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: None,
        cluster_identity: None,
      },
      &stop_zero,
    )
    .await
    .err()
    .ok_or("heartbeat_ms=0 must fail")?;
    assert!(matches!(err, SrvError::Invalid(ref msg) if msg.contains("heartbeat_ms")));

    let dir_fast = TempDir::new("cs1_44_hb2")?;
    let w_base = free_peer_block()?;
    let w_addr_fast = peer_offset(w_base, 2);
    let (cfg_fast, roles_fast) = witness_cfg(dir_fast.path(), w_base, Some(8), Some(2))?;
    let stop_fast = Shutdown::new();
    let relay_fast = WitnessRelayMesh::new(1);
    let handle_fast = boot_node_witness_with_relay_and_cluster_identity(
      &cfg_fast,
      roles_fast,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay_fast.clone()),
        cluster_identity: None,
      },
      &stop_fast,
    )
    .await?
    .ok_or("missing fast witness handle")?;
    let st_init = query_witness_status(&relay_fast).await?;
    let val_init = sonic_rs::from_slice::<sonic_rs::Value>(&sonic_rs::to_vec(&st_init)?)?;
    assert!(val_init["committed_slot"].is_null());

    // Commit one topo entry so PF2_13 status exposes a non-null committed_slot alongside all other fields.
    let ep_fast = loopback_ep(9)?;
    let conn_fast = ep_fast.connect(w_addr_fast).await?;
    let rpc_fast = RpcClient::new(conn_fast.clone());
    let committed_fast: WireSyncResp = rpc_fast
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &WireLifecycleReq::SetShardCount { shard_count: 8 },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await?;
    assert!(matches!(
      committed_fast,
      WireSyncResp::Snapshot { shard_count: 8, .. }
    ));

    let st = query_witness_status(&relay_fast).await?;
    let json_bytes = sonic_rs::to_vec(&st)?;
    let val = sonic_rs::from_slice::<sonic_rs::Value>(&json_bytes)?;
    assert_eq!(val["self_id"].as_u64(), Some(1));
    let local_addr = val["local_addr"].as_str().ok_or("missing local_addr")?;
    assert!(!local_addr.is_empty());
    assert!(
      val["local_addr_li"]
        .as_array()
        .is_some_and(|li| !li.is_empty() && li.iter().any(|v| v.as_str() == Some(local_addr)))
    );
    assert!(val["member_li"].as_array().is_some());
    assert!(val["comm_peer_li"].as_array().is_some());
    assert_eq!(val["fenced"].as_bool(), Some(false));
    assert!(val["committed_slot"].as_u64().is_some());
    assert!(val["term"].as_u64().is_some_and(|t| t >= 1));
    assert_eq!(val["member_epoch"].as_u64(), Some(0));

    conn_fast.close().await;
    stop_fast.trigger();
    let _ = timeout(TIMEOUT, handle_fast).await?;

    // 2. Legacy ANYDRAIN-prefixed snapshot bytes are rejected instead of using dual-format fallback.
    let dir_legacy = TempDir::new("cs1_44_legacy_snap")?;
    let id = WalIdentity::new(1, 1).ok_or("wal identity")?;
    let mut fs_log = HioFsDurableLog::open_bound(
      current_driver().clone(),
      dir_legacy.path().join("witness-node-1"),
      id,
    )
    .await?;
    let _ = fs_log.load().await?;
    let drv = WitnessDriver::open(
      ConsensusCfg {
        self_id: NodeId(1),
        member_li: vec![NodeId(1)],
        retransmit_tick: 4,
        heartbeat_tick: 2,
        max_payload_byte: 64 * 1024,
      },
      CrashableMemLog::new(),
      0,
    )
    .await?;
    let mut recs = drv.replica().export_checkpoint(None);
    drop(drv);
    let lease_bytes = try_encode_snapshot(&HashMap::default())?;
    let mut bad_topo_bytes = b"ANYDRAIN".to_vec();
    bad_topo_bytes.extend_from_slice(&icode::encode(&WireTopoSnapshotBlob {
      shard_count: 8,
      snap: WireTopoSnapshot::default(),
      ..Default::default()
    }));
    let joint_bytes = icode::encode(&WireJointSnapshot {
      lease_bytes: lease_bytes.as_slice(),
      topo_bytes: bad_topo_bytes.as_slice(),
    });
    for rec in &mut recs {
      if let PersistRecord::Meta {
        next_commit_slot,
        snap_through,
        ..
      } = rec
      {
        *next_commit_slot = 2;
        *snap_through = Some(Slot(1));
      }
    }
    recs.push(PersistRecord::Snapshot(Snapshot::new(Slot(1), joint_bytes)));
    fs_log.replace_checkpoint(&recs).await?;
    drop(fs_log);

    let (cfg_leg, roles_leg) = witness_cfg(dir_legacy.path(), free_peer_block()?, Some(8), None)?;
    let stop_leg = Shutdown::new();
    let relay_leg = WitnessRelayMesh::new(1);
    let h_leg = boot_node_witness_with_relay_and_cluster_identity(
      &cfg_leg,
      roles_leg,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay_leg.clone()),
        cluster_identity: None,
      },
      &stop_leg,
    )
    .await?
    .ok_or("missing legacy witness handle")?;
    let st_leg = query_witness_status(&relay_leg).await?;
    assert!(
      st_leg.fenced,
      "legacy ANYDRAIN snapshot prefix must fail closed"
    );
    stop_leg.trigger();
    let _ = timeout(TIMEOUT, h_leg).await?;
    Ok(())
  }))
}
