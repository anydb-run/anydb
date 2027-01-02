//! End-to-end witness identity binding tests (`SF19` Wave 2).

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener},
  path::{Path, PathBuf},
  process,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  HioFsDurableLog, WitnessDriver,
  lease_sm::{
    LeaseCmd, encode_cmd,
    host::TAG_LEASE,
    rpc::{
      LeaseBeginHandoffReq, LeasePublishReq, LeaseRpcResp, LeaseViewReq, M_LEASE_BEGIN_HANDOFF,
      M_LEASE_PUBLISH, M_LEASE_VIEW, SVC_LEASE, WireLeaseErr, WireLeaseView,
    },
  },
};
use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, build_cfg_from_dir_with_mask, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    ListenerHandle,
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh, WitnessStatus,
      boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use clap_args::clap::{ArgMatches, Command};
use hio::{
  PlatDriver, Runtime, current_driver, current_net_core,
  time::{sleep, timeout},
};
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};
use memento_hash::NodeId as VoterId;
use quepaxa_io::ConsensusCfg;

#[path = "support/port_window.rs"]
mod port_window;

use port_window::{cursor_for, port_free};

const TIMEOUT: Duration = Duration::from_secs(15);
const PEER_BLOCK_SPAN: u16 = 3;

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
    let path = env::temp_dir().join(format!("anydb-sf19-{tag}-{}-{seq}-{nonce}", process::id()));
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

fn alloc_port_block(width: u16) -> SocketAddr {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(width) {
    let base = cursor.next_port(width);
    if base <= end.saturating_sub(width - 1) && (0..width).all(|off| port_free(base + off)) {
      return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
    }
  }
  for _ in 0..64 {
    if let Ok(probe) = TcpListener::bind("127.0.0.1:0")
      && let Ok(addr) = probe.local_addr()
    {
      let base = addr.port();
      drop(probe);
      if base > 0 && base < 65_000 && (0..width).all(|off| port_free(base + off)) {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate {width} consecutive loopback ports");
}

fn free_tcp_addr() -> SocketAddr {
  alloc_port_block(1)
}

fn free_peer_block() -> SocketAddr {
  alloc_port_block(PEER_BLOCK_SPAN)
}

fn witness_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 2)
}

fn witness_cfg(
  dir: &Path,
  cluster_id: Option<u64>,
  node_id: u32,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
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
  cfg.node.cluster_id = cluster_id;
  cfg.node.consensus_learner = learner;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn validated_witness_cfg(
  dir: &Path,
  cluster_id: u64,
  node_id: u32,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
) -> (DaemonCfg, ResolvedRoles) {
  let cfg = witness_cfg(dir, Some(cluster_id), node_id, peer_base, peers, learner);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("valid roles");
  (cfg, roles)
}

struct RunningWitness {
  relay: WitnessRelayMesh,
  stop: Shutdown,
  handle: ListenerHandle,
  addr: SocketAddr,
}

async fn ctrl_send<T: Send>(
  tx: &MAsyncTx<mpmc::Ring<WitnessCtrlCmd>>,
  build: impl FnOnce(MAsyncTx<mpmc::One<Result<T, SrvError>>>) -> WitnessCtrlCmd,
) -> T {
  let (reply, rx) = mpmc::one_async();
  tx.send(build(reply)).await.expect("send witness ctrl");
  timeout(TIMEOUT, rx.recv())
    .await
    .expect("ctrl timeout")
    .expect("ctrl channel")
    .expect("ctrl ok")
}

impl RunningWitness {
  async fn boot(
    cfg: &DaemonCfg,
    roles: ResolvedRoles,
    node_id: u32,
    addr: SocketAddr,
  ) -> Result<Self, SrvError> {
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_witness(cfg, roles, node_id, Some(relay.clone()), &stop)
      .await?
      .expect("witness listener handle");
    Ok(Self {
      relay,
      stop,
      handle,
      addr,
    })
  }

  async fn status(&self) -> WitnessStatus {
    ctrl_send(&self.relay.ctrl_tx(), |reply| WitnessCtrlCmd::Status {
      reply,
    })
    .await
  }

  async fn add_candidate(&self, peer_id: u32, addr: SocketAddr) {
    ctrl_send(&self.relay.ctrl_tx(), |reply| {
      WitnessCtrlCmd::AddCandidate {
        peer_id,
        addr,
        reply,
      }
    })
    .await;
  }

  async fn begin_reconfig(&self, target_voters: Vec<u32>, candidate_addrs: Vec<(u32, SocketAddr)>) {
    ctrl_send(&self.relay.ctrl_tx(), |reply| {
      WitnessCtrlCmd::BeginReconfig {
        target_voters,
        candidate_addrs,
        reply,
      }
    })
    .await;
  }

  async fn remove_candidate(&self, peer_id: u32) {
    ctrl_send(&self.relay.ctrl_tx(), |reply| {
      WitnessCtrlCmd::RemoveCandidate { peer_id, reply }
    })
    .await;
  }

  async fn stop(self) {
    self.stop.trigger();
    let _ = timeout(TIMEOUT, self.handle)
      .await
      .expect("witness stop timeout");
  }
}

fn loopback_ep(id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, id)),
  )
  .expect("bind loopback ep")
}

async fn publish_lease(addr: SocketAddr, shard: u64, owner: u64, ep_route: u8) -> u64 {
  let ep = loopback_ep(ep_route);
  let conn = ep.connect(addr).await.expect("connect witness");
  let rpc = RpcClient::new(conn.clone());
  let opts = || CallOpts::default().with_timeout(TIMEOUT);
  let handoff: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq { shard, owner },
      opts(),
    )
    .await
    .expect("begin handoff");
  let LeaseRpcResp::Grant { epoch, .. } = handoff else {
    panic!("expected Grant from begin_handoff, got {handoff:?}");
  };
  let published: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_PUBLISH,
      &LeasePublishReq {
        shard,
        owner,
        epoch,
        ttl_ms: 30_000,
      },
      opts(),
    )
    .await
    .expect("publish");
  conn.close().await;
  assert!(
    matches!(published, LeaseRpcResp::Grant { epoch: e, .. } if e == epoch),
    "expected published Grant, got {published:?}"
  );
  epoch
}

async fn view_lease(
  addr: SocketAddr,
  shard: u64,
  sync: bool,
  ep_route: u8,
) -> Option<WireLeaseView> {
  let ep = loopback_ep(ep_route);
  let conn = ep.connect(addr).await.expect("connect witness view");
  let rpc = RpcClient::new(conn.clone());
  let deadline = Instant::now() + TIMEOUT;
  loop {
    let resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq { shard, sync },
        CallOpts::default().with_timeout(TIMEOUT),
      )
      .await
      .expect("lease view");
    match resp {
      LeaseRpcResp::View(view) => {
        conn.close().await;
        return view;
      }
      LeaseRpcResp::Err(WireLeaseErr::NoQuorum) if Instant::now() < deadline => {
        sleep(Duration::from_millis(25)).await;
      }
      LeaseRpcResp::Err(WireLeaseErr::NoQuorum) => {
        conn.close().await;
        panic!("lease view timed out waiting for quorum at {addr}");
      }
      other => {
        conn.close().await;
        panic!("unexpected lease view response: {other:?}");
      }
    }
  }
}

async fn wait_committed_at_least(node: &RunningWitness, min_slot: u64) {
  for _ in 0..150 {
    let st = node.status().await;
    if st.committed_slot.is_some_and(|s| s >= min_slot) {
      return;
    }
    sleep(Duration::from_millis(20)).await;
  }
  panic!("witness did not reach committed slot {min_slot}");
}

async fn boot_witness(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  relay: Option<WitnessRelayMesh>,
  stop: &Shutdown,
) -> Result<Option<ListenerHandle>, SrvError> {
  let opts = WitnessBootOpts {
    node_id,
    core_idx: 0,
    relay,
    cluster_identity: None,
  };
  boot_node_witness_with_relay_and_cluster_identity(cfg, roles, opts, stop).await
}

#[test]
fn sf19_cluster_id_cli_file_dir_precedence_and_zero_rejection() {
  let dir = TempDir::new("cfg");
  let data_dir = dir.path().join("data");
  fs::create_dir_all(&data_dir).expect("mkdir data");

  let raw_file: FileCfg =
    serde_nt::from_str("node:\n  cluster_id: 42\n").expect("parse FileCfg cluster_id");
  let from_file =
    build_cfg(&parse_matches(&["anydbd"]), raw_file.clone()).expect("build FileCfg cluster_id");
  assert_eq!(from_file.node.cluster_id, Some(42));
  let cli_override = build_cfg(&parse_matches(&["anydbd", "--cluster-id", "901"]), raw_file)
    .expect("CLI --cluster-id overrides FileCfg");
  assert_eq!(cli_override.node.cluster_id, Some(901));

  fs::write(
    dir.path().join("node.nt"),
    format!(
      "node_id: 1\ndata_dir: {}\npeer_listen: 127.0.0.1:19200\nconsensus:\n  cluster_id: 303\n",
      data_dir.display()
    ),
  )
  .expect("write node.nt");
  let dir_cfg = build_cfg_from_dir_with_mask(
    &parse_matches(&["anydbd"]),
    dir.path(),
    CompiledRoleMask::current(),
  )
  .expect("build dir cfg");
  assert_eq!(dir_cfg.node.cluster_id, Some(303));
  let dir_cli = build_cfg_from_dir_with_mask(
    &parse_matches(&["anydbd", "--cluster-id", "404"]),
    dir.path(),
    CompiledRoleMask::current(),
  )
  .expect("CLI --cluster-id overrides node.nt");
  assert_eq!(dir_cli.node.cluster_id, Some(404));

  // Explicit cluster_id == 0 is rejected across CLI, FileCfg, node.nt, validate(), and role validation.
  assert!(matches!(
    build_cfg(&parse_matches(&["anydbd", "--cluster-id", "0"]), FileCfg::default()),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));
  let zero_file: FileCfg = serde_nt::from_str("node:\n  cluster_id: 0\n").expect("parse zero");
  assert!(matches!(
    build_cfg(&parse_matches(&["anydbd"]), zero_file),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));
  fs::write(
    dir.path().join("node.nt"),
    format!(
      "node_id: 1\ndata_dir: {}\npeer_listen: 127.0.0.1:19200\nconsensus:\n  cluster_id: 0\n",
      data_dir.display()
    ),
  )
  .expect("write zero node.nt");
  assert!(matches!(
    build_cfg_from_dir_with_mask(
      &parse_matches(&["anydbd"]),
      dir.path(),
      CompiledRoleMask::current(),
    ),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));

  let mut hand = witness_cfg(dir.path(), Some(0), 1, free_peer_block(), Vec::new(), false);
  assert!(matches!(
    hand.validate(),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));
  assert!(matches!(
    validate_node_roles(&hand, CompiledRoleMask::current(), &[]),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));

  // Missing cluster_id fails both role validation and start_witness_node fail-closed guard.
  hand.node.cluster_id = None;
  assert!(matches!(
    validate_node_roles(&hand, CompiledRoleMask::current(), &[]),
    Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")
  ));
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let roles = ResolvedRoles {
      consensus: true,
      ..ResolvedRoles::default()
    };
    let res = boot_witness(&hand, roles, 1, None, &stop).await;
    assert!(matches!(res, Err(SrvError::Invalid(ref msg)) if msg.contains("cluster_id")));
    let zero_node = witness_cfg(
      dir.path(),
      Some(10),
      0,
      free_peer_block(),
      Vec::new(),
      false,
    );
    let zero_id_res = boot_witness(&zero_node, roles, 0, None, &stop).await;
    assert!(matches!(zero_id_res, Err(SrvError::Invalid(_))));
  }));
  assert!(!dir.path().join("witness-node-1").exists());
  assert!(!dir.path().join("witness-node-0").exists());
}

#[test]
fn sf19_isolated_groups_identical_member_ids_and_foreign_voter_learner_disk_swap_rejected() {
  let [da1, da2, da3, da4] = ["a1", "a2", "a3", "a4"].map(TempDir::new);
  let [db1, db2, db3, db4] = ["b1", "b2", "b3", "b4"].map(TempDir::new);
  let [pa1, pa2, pa3, pa4] = [(); 4].map(|()| free_peer_block());
  let [pb1, pb2, pb3, pb4] = [(); 4].map(|()| free_peer_block());
  let peers_a = vec![
    (1, witness_addr(pa1)),
    (2, witness_addr(pa2)),
    (3, witness_addr(pa3)),
  ];
  let peers_b = vec![
    (1, witness_addr(pb1)),
    (2, witness_addr(pb2)),
    (3, witness_addr(pb3)),
  ];

  Runtime::new().expect("rt groups").block_on(Box::pin(async {
    // Boot two isolated 3-node groups with identical member IDs [1, 2, 3].
    let (ca1, ra1) = validated_witness_cfg(da1.path(), 100, 1, pa1, peers_a.clone(), false);
    let (ca2, ra2) = validated_witness_cfg(da2.path(), 100, 2, pa2, peers_a.clone(), false);
    let (ca3, ra3) = validated_witness_cfg(da3.path(), 100, 3, pa3, peers_a.clone(), false);
    let (cb1, rb1) = validated_witness_cfg(db1.path(), 200, 1, pb1, peers_b.clone(), false);
    let (cb2, rb2) = validated_witness_cfg(db2.path(), 200, 2, pb2, peers_b.clone(), false);
    let (cb3, rb3) = validated_witness_cfg(db3.path(), 200, 3, pb3, peers_b.clone(), false);

    let wa1 = RunningWitness::boot(&ca1, ra1, 1, witness_addr(pa1))
      .await
      .expect("a1");
    let wa2 = RunningWitness::boot(&ca2, ra2, 2, witness_addr(pa2))
      .await
      .expect("a2");
    let wa3 = RunningWitness::boot(&ca3, ra3, 3, witness_addr(pa3))
      .await
      .expect("a3");
    let wb1 = RunningWitness::boot(&cb1, rb1, 1, witness_addr(pb1))
      .await
      .expect("b1");
    let wb2 = RunningWitness::boot(&cb2, rb2, 2, witness_addr(pb2))
      .await
      .expect("b2");
    let wb3 = RunningWitness::boot(&cb3, rb3, 3, witness_addr(pb3))
      .await
      .expect("b3");

    assert_eq!(publish_lease(wa1.addr, 0, 10, 1).await, 1);
    assert_eq!(publish_lease(wb1.addr, 0, 20, 2).await, 1);
    assert_eq!(
      view_lease(wa2.addr, 0, true, 3).await.map(|v| v.owner),
      Some(Some(10))
    );
    assert_eq!(
      view_lease(wb2.addr, 0, true, 4).await.map(|v| v.owner),
      Some(Some(20))
    );

    // Boot learner (node_id=4) in Group A, sync state, then stop it.
    let (ca4, ra4) = validated_witness_cfg(da4.path(), 100, 4, pa4, peers_a.clone(), true);
    let wa4 = RunningWitness::boot(&ca4, ra4, 4, witness_addr(pa4))
      .await
      .expect("a4 learner");
    wa1.add_candidate(4, witness_addr(pa4)).await;
    let slot_a = wa1.status().await.committed_slot.expect("slot a");
    wait_committed_at_least(&wa4, slot_a).await;
    wa4.stop().await;

    // Stop node 2 in both groups and verify foreign voter/learner disk swap is rejected BEFORE first vote.
    wa2.stop().await;
    wb2.stop().await;

    let (swap_b2_cfg, swap_b2_roles) =
      validated_witness_cfg(da2.path(), 200, 2, pb2, peers_b.clone(), false);
    assert!(matches!(
      RunningWitness::boot(&swap_b2_cfg, swap_b2_roles, 2, witness_addr(pb2)).await,
      Err(SrvError::Server(_))
    ));

    // Copy witness-node-2 into witness-node-3 to test same-cluster wrong replica swap.
    let replica_swap_dir = TempDir::new("rep_swap");
    let target_sub = replica_swap_dir.path().join("witness-node-3");
    fs::create_dir_all(&target_sub).expect("mkdir sub");
    for entry in fs::read_dir(da2.path().join("witness-node-2")).expect("read a2") {
      let entry = entry.expect("entry");
      if entry.file_type().expect("ftype").is_file() {
        fs::copy(entry.path(), target_sub.join(entry.file_name())).expect("copy file");
      }
    }
    let (rep_cfg, rep_roles) =
      validated_witness_cfg(replica_swap_dir.path(), 100, 3, pa3, peers_a.clone(), false);
    assert!(matches!(
      RunningWitness::boot(&rep_cfg, rep_roles, 3, witness_addr(pa3)).await,
      Err(SrvError::Server(_))
    ));

    // Foreign learner disk swap: Group A learner 4 disk mounted as Group B learner 4 must fail.
    let (swap_b4_cfg, swap_b4_roles) =
      validated_witness_cfg(da4.path(), 200, 4, pb4, peers_b.clone(), true);
    assert!(matches!(
      RunningWitness::boot(&swap_b4_cfg, swap_b4_roles, 4, witness_addr(pb4)).await,
      Err(SrvError::Server(_))
    ));
    assert!(!db4.path().join("witness-node-4").exists());

    // Original node 2 boots cleanly back into Group A and retains committed owner 10.
    let wa2_re = RunningWitness::boot(&ca2, ra2, 2, witness_addr(pa2))
      .await
      .expect("reopen a2");
    assert_eq!(
      view_lease(wa2_re.addr, 0, true, 5).await.map(|v| v.owner),
      Some(Some(10))
    );

    wa1.stop().await;
    wa2_re.stop().await;
    wa3.stop().await;
    wb1.stop().await;
    wb3.stop().await;
  }));
}

#[test]
fn sf19_empty_dir_anchor_prevents_foreign_mount_before_first_proposal() {
  let dir = TempDir::new("empty_anchor");
  let p1 = free_peer_block();
  let p2 = free_peer_block();
  let (cfg_a, roles_a) =
    validated_witness_cfg(dir.path(), 301, 1, p1, vec![(1, witness_addr(p1))], false);

  Runtime::new().expect("rt empty").block_on(Box::pin(async {
    let w_a = RunningWitness::boot(&cfg_a, roles_a, 1, witness_addr(p1))
      .await
      .expect("boot empty cluster 301");
    let id_path = dir.path().join("witness-node-1").join("witness.id");
    let id_bytes = fs::read(&id_path).expect("witness.id must exist immediately on boot");
    assert_eq!(id_bytes.len(), 32);
    assert_eq!(&id_bytes[..4], b"QPXI");
    assert_eq!(w_a.status().await.committed_slot, None);
    w_a.stop().await;

    let (cfg_b, roles_b) =
      validated_witness_cfg(dir.path(), 302, 1, p2, vec![(1, witness_addr(p2))], false);
    assert!(matches!(
      RunningWitness::boot(&cfg_b, roles_b, 1, witness_addr(p2)).await,
      Err(SrvError::Server(_))
    ));

    let w_a2 = RunningWitness::boot(&cfg_a, roles_a, 1, witness_addr(p1))
      .await
      .expect("reopen cluster 301");
    w_a2.stop().await;
  }));
}

#[test]
fn sf19_abc_to_abd_reconfig_preserves_cluster_id_and_rejects_removed_disk() {
  let (d1, d2, d3, d4) = (
    TempDir::new("rc1"),
    TempDir::new("rc2"),
    TempDir::new("rc3"),
    TempDir::new("rc4"),
  );
  let (p1, p2, p3, p4) = (
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
  );
  let peers_abc = vec![
    (1, witness_addr(p1)),
    (2, witness_addr(p2)),
    (3, witness_addr(p3)),
  ];

  Runtime::new()
    .expect("rt reconfig")
    .block_on(Box::pin(async {
      let (c1, r1) = validated_witness_cfg(d1.path(), 500, 1, p1, peers_abc.clone(), false);
      let (c2, r2) = validated_witness_cfg(d2.path(), 500, 2, p2, peers_abc.clone(), false);
      let (c3, r3) = validated_witness_cfg(d3.path(), 500, 3, p3, peers_abc.clone(), false);
      let (c4, r4) = validated_witness_cfg(d4.path(), 500, 4, p4, peers_abc.clone(), true);

      let w1 = RunningWitness::boot(&c1, r1, 1, witness_addr(p1))
        .await
        .expect("w1");
      let w2 = RunningWitness::boot(&c2, r2, 2, witness_addr(p2))
        .await
        .expect("w2");
      let w3 = RunningWitness::boot(&c3, r3, 3, witness_addr(p3))
        .await
        .expect("w3");
      let w4 = RunningWitness::boot(&c4, r4, 4, witness_addr(p4))
        .await
        .expect("w4 learner");

      let _ = publish_lease(w1.addr, 0, 55, 11).await;
      w1.add_candidate(4, witness_addr(p4)).await;
      w1.begin_reconfig(vec![1, 2, 4], vec![(4, witness_addr(p4))])
        .await;
      for _ in 0..150 {
        if w1.status().await.member_li == vec![1, 2, 4] {
          break;
        }
        sleep(Duration::from_millis(20)).await;
      }
      assert_eq!(w1.status().await.member_li, vec![1, 2, 4]);
      w1.remove_candidate(3).await;

      // Stop node 3 and advance commits under [1, 2, 4] with the same cluster_id 500.
      w3.stop().await;
      let _ = publish_lease(w1.addr, 1, 66, 12).await;
      if let Some(slot) = w1.status().await.committed_slot {
        wait_committed_at_least(&w4, slot).await;
      }

      // Restart node 4 with genesis ABC peers and learner=true; WAL replay restores [1, 2, 4].
      w4.stop().await;
      let (c4_re, r4_re) = validated_witness_cfg(d4.path(), 500, 4, p4, peers_abc, true);
      let w4_re = RunningWitness::boot(&c4_re, r4_re, 4, witness_addr(p4))
        .await
        .expect("restart d4");
      assert_eq!(w4_re.status().await.member_li, vec![1, 2, 4]);
      assert_eq!(
        view_lease(w4_re.addr, 0, true, 13).await.map(|v| v.owner),
        Some(Some(55))
      );
      assert_eq!(
        view_lease(w4_re.addr, 1, true, 14).await.map(|v| v.owner),
        Some(Some(66))
      );

      // Removed node 3's disk cannot be mounted on a foreign cluster.
      let (c3_bad, r3_bad) =
        validated_witness_cfg(d3.path(), 600, 3, p3, vec![(3, witness_addr(p3))], false);
      assert!(matches!(
        RunningWitness::boot(&c3_bad, r3_bad, 3, witness_addr(p3)).await,
        Err(SrvError::Server(_))
      ));

      w1.stop().await;
      w2.stop().await;
      w4_re.stop().await;
    }));
}

#[test]
fn sf19_legacy_unbound_dir_strictly_rejected_without_auto_migration() {
  let dir = TempDir::new("legacy");
  let peer = free_peer_block();
  let witness_dir = dir.path().join("witness-node-1");

  Runtime::new().expect("rt legacy").block_on(Box::pin(async {
    let log = HioFsDurableLog::open(current_driver(), witness_dir.clone())
      .await
      .expect("open legacy log");
    let cons_cfg = ConsensusCfg {
      self_id: VoterId(1),
      member_li: vec![VoterId(1)],
      retransmit_tick: 4,
      heartbeat_tick: 2,
      max_payload_byte: 64 * 1024,
    };
    let mut drv = WitnessDriver::open(cons_cfg, log, 0)
      .await
      .expect("open legacy driver");
    let begin = LeaseCmd::BeginHandoff {
      shard: 0,
      owner: 88,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    };
    let publish = LeaseCmd::Publish {
      shard: 0,
      owner: 88,
      epoch: 1,
      ttl_ms: 30_000,
    };
    for cmd in [begin, publish] {
      let body = encode_cmd(cmd);
      let mut tagged = Vec::with_capacity(1 + body.len());
      tagged.push(TAG_LEASE);
      tagged.extend_from_slice(&body);
      let _ = drv.propose(tagged).await.expect("propose legacy");
    }
    drop(drv);
    assert!(!witness_dir.join("witness.id").exists());

    // start_witness_node must refuse legacy (0, 0) without auto-migrating.
    let (cfg, roles) = validated_witness_cfg(
      dir.path(),
      777,
      1,
      peer,
      vec![(1, witness_addr(peer))],
      false,
    );
    assert!(matches!(
      RunningWitness::boot(&cfg, roles, 1, witness_addr(peer)).await,
      Err(SrvError::Server(_))
    ));
    assert!(!witness_dir.join("witness.id").exists());
  }));
}
