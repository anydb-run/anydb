//! Regression tests for `node_witness` lifecycle, endpoint validation, and clean shutdown.

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::lease_sm::rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRpcResp, LeaseViewReq, M_LEASE_BEGIN_HANDOFF,
  M_LEASE_PUBLISH, M_LEASE_VIEW, SVC_LEASE,
};
use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::node_witness::{
    WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh, WitnessStatus,
    boot_node_witness_with_relay_and_cluster_identity, cluster_memento_node_id,
    cluster_spi_node_id, witness_listen_addrs, witness_peer_endpoint_sets,
  },
};
use clap_args::clap::{ArgMatches, Command};
use hio::{PlatDriver, Runtime, current_net_core, time::timeout};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

const TIMEOUT: Duration = Duration::from_secs(5);

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb-gv1-12-{tag}-{}-{seq}-{nonce}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp test dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn parse_matches(args: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(args)
    .expect("parse cli args")
}

fn free_tcp_addr() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports");
}

fn witness_cfg(
  dir: &Path,
  node_id: u32,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
) -> DaemonCfg {
  let mut cfg = build_cfg(&parse_matches(&["anydbd"]), FileCfg::default()).expect("base cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.admin_listen = free_tcp_addr();
  cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.consensus_peer_li = peers;
  cfg.node.cluster_id = Some(901);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn loopback_ep(id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, id)),
  )
  .expect("bind loopback ep")
}

#[test]
fn gv1_12_node_witness_endpoint_and_id_validation() {
  assert!(matches!(cluster_spi_node_id(0), Err(SrvError::Invalid(_))));
  assert!(matches!(
    cluster_memento_node_id(0),
    Err(SrvError::Invalid(_))
  ));
  assert_eq!(cluster_spi_node_id(7).unwrap().get(), 7);
  assert_eq!(cluster_memento_node_id(7).unwrap().0, 7);

  let dir = TempDir::new("ep_val");
  let base = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 17_000);
  let mut cfg = witness_cfg(
    dir.path(),
    1,
    base,
    vec![(1, SocketAddr::new(base.ip(), 17_002))],
  );
  cfg.dir_services.peer_listen_li = vec![base, base];
  let addrs = witness_listen_addrs(&cfg);
  assert_eq!(addrs, vec![SocketAddr::new(base.ip(), 17_002)]);

  let ep_sets = witness_peer_endpoint_sets(
    1,
    &[
      (1, SocketAddr::new(base.ip(), 17_002)),
      (2, SocketAddr::new(base.ip(), 18_002)),
      (2, SocketAddr::new(base.ip(), 18_002)),
      (2, SocketAddr::new(base.ip(), 18_102)),
    ],
  )
  .unwrap();
  assert_eq!(ep_sets.len(), 1);
  assert_eq!(ep_sets[0].0, 2);
  assert_eq!(ep_sets[0].1.as_slice().len(), 2);
  assert!(matches!(
    witness_peer_endpoint_sets(1, &[(0, base)]),
    Err(SrvError::Invalid(_))
  ));
}

#[test]
fn gv1_12_node_witness_ctrl_lease_and_clean_shutdown() {
  let dir = TempDir::new("ctrl_lease");
  let peer_base = free_peer_block();
  let listen_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let cfg = witness_cfg(dir.path(), 1, peer_base, vec![(1, listen_addr)]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("valid roles");

  Runtime::new().expect("rt ctrl").block_on(Box::pin(async {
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
    .await
    .expect("boot witness")
    .expect("listener handle");

    // Non-zero core index must return Ok(None) without spawning duplicate witness.
    let secondary = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 1,
        relay: None,
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .expect("core 1 noop");
    assert!(secondary.is_none());

    let (st_tx, st_rx) = mpmc::one_async();
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::Status { reply: st_tx })
      .await
      .expect("send status");
    let status: WitnessStatus = timeout(TIMEOUT, st_rx.recv())
      .await
      .expect("status timeout")
      .expect("status recv")
      .expect("status ok");
    assert_eq!(status.self_id, 1);
    assert_eq!(status.member_li, vec![1]);
    assert!(!status.fenced);

    // Add and remove a catch-up learner candidate through WitnessCtrlCmd.
    let cand_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_999);
    let (add_tx, add_rx) = mpmc::one_async();
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::AddCandidate {
        peer_id: 2,
        addr: cand_addr,
        reply: add_tx,
      })
      .await
      .expect("add candidate");
    timeout(TIMEOUT, add_rx.recv())
      .await
      .expect("add timeout")
      .expect("add recv")
      .expect("add ok");

    let (rm_tx, rm_rx) = mpmc::one_async();
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::RemoveCandidate {
        peer_id: 2,
        reply: rm_tx,
      })
      .await
      .expect("remove candidate");
    timeout(TIMEOUT, rm_rx.recv())
      .await
      .expect("rm timeout")
      .expect("rm recv")
      .expect("rm ok");

    // Verify SVC_LEASE handoff + publish + view roundtrip on the booted witness.
    let ep = loopback_ep(44);
    let conn = ep.connect(listen_addr).await.expect("connect witness");
    let rpc = RpcClient::new(conn.clone());
    let opts = || CallOpts::default().with_timeout(TIMEOUT);

    let handoff: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_BEGIN_HANDOFF,
        &LeaseBeginHandoffReq {
          shard: 3,
          owner: 55,
        },
        opts(),
      )
      .await
      .expect("begin handoff");
    let LeaseRpcResp::Grant { epoch, .. } = handoff else {
      panic!("expected Grant from begin_handoff, got {handoff:?}");
    };
    let pub_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_PUBLISH,
        &LeasePublishReq {
          shard: 3,
          owner: 55,
          epoch,
          ttl_ms: 15_000,
        },
        opts(),
      )
      .await
      .expect("publish");
    assert!(matches!(pub_resp, LeaseRpcResp::Grant { owner: 55, .. }));

    let view_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 3,
          sync: true,
        },
        opts(),
      )
      .await
      .expect("view");
    assert!(matches!(
      view_resp,
      LeaseRpcResp::View(Some(v)) if v.owner == Some(55) && v.epoch == epoch
    ));
    conn.close().await;

    stop.trigger();
    let _ = timeout(TIMEOUT, handle)
      .await
      .expect("witness shutdown timeout");
  }));
}
