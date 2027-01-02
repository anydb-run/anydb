//! Server-level assembly tests for C06 multi-IP witness peer endpoint configuration.

#![cfg(feature = "role-consensus")]

use core::{cell::Cell, time::Duration};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::lease_sm::rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRpcResp, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH,
  SVC_LEASE,
};
use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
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
  PlatDriver, Runtime, current_net_core,
  time::{sleep, timeout},
};
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

const TIMEOUT: Duration = Duration::from_secs(5);

type TestRes = Result<(), Box<dyn Error>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!("anydb-c06-{tag}-{}-{seq}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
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

fn parse_matches(args: &[&str]) -> Result<ArgMatches, Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(args)?;
  Ok(matches)
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  let addr = listener.local_addr()?;
  Ok(addr)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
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

fn dead_udp_addrs(cnt: usize) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
  let mut addr_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let sock = UdpSocket::bind("127.0.0.1:0")?;
    addr_li.push(sock.local_addr()?);
  }
  Ok(addr_li)
}

fn witness_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 2)
}

fn witness_cfg(
  dir: &Path,
  cluster_id: u64,
  node_id: u32,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = parse_matches(&["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.consensus_peer_li = peers;
  cfg.node.cluster_id = Some(cluster_id);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

struct RunningWitness {
  relay: WitnessRelayMesh,
  stop: Shutdown,
  handle: ListenerHandle,
}

async fn ctrl_send<T: Send>(
  tx: MAsyncTx<mpmc::Ring<WitnessCtrlCmd>>,
  build: impl FnOnce(MAsyncTx<mpmc::One<Result<T, SrvError>>>) -> WitnessCtrlCmd,
) -> Result<T, Box<dyn Error>> {
  let (reply, rx) = mpmc::one_async();
  tx.send(build(reply)).await?;
  let delivered = timeout(TIMEOUT, rx.recv()).await??;
  Ok(delivered?)
}

impl RunningWitness {
  async fn boot(cfg: &DaemonCfg, roles: ResolvedRoles, node_id: u32) -> Result<Self, SrvError> {
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      cfg,
      roles,
      WitnessBootOpts {
        node_id,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or_else(|| SrvError::Invalid("witness listener handle missing".into()))?;
    Ok(Self {
      relay,
      stop,
      handle,
    })
  }

  async fn status(&self) -> Result<WitnessStatus, Box<dyn Error>> {
    ctrl_send(self.relay.ctrl_tx(), |reply| WitnessCtrlCmd::Status {
      reply,
    })
    .await
  }

  async fn stop(self) -> Result<(), Box<dyn Error>> {
    self.stop.trigger();
    let _ = timeout(TIMEOUT, self.handle).await?;
    Ok(())
  }
}

fn loopback_ep(id: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, id)),
  )?;
  Ok(ep)
}

async fn publish_lease(
  addr: SocketAddr,
  shard: u64,
  owner: u64,
  ep_route: u8,
) -> Result<(), Box<dyn Error>> {
  let ep = loopback_ep(ep_route)?;
  let conn = ep.connect(addr).await?;
  let rpc = RpcClient::new(conn.clone());
  let opts = || CallOpts::default().with_timeout(TIMEOUT);
  let handoff: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq { shard, owner },
      opts(),
    )
    .await?;
  let LeaseRpcResp::Grant { epoch, .. } = handoff else {
    return Err(format!("expected Grant from begin_handoff, got {handoff:?}").into());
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
    .await?;
  conn.close().await;
  assert!(matches!(published, LeaseRpcResp::Grant { epoch: e, .. } if e == epoch));
  Ok(())
}

#[test]
fn c06_server_assembly_multi_ip_consensus_peer_li_converges_and_dedups_voters() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let (d1, d2, d3) = (
      TempDir::new("n1")?,
      TempDir::new("n2")?,
      TempDir::new("n3")?,
    );
    let (p1, p2, p3) = (free_peer_block()?, free_peer_block()?, free_peer_block()?);
    let (w1, w2, w3) = (witness_addr(p1), witness_addr(p2), witness_addr(p3));
    let dead = dead_udp_addrs(2)?;

    // List unreachable primary endpoints before live secondary endpoints for the same peer IDs.
    let peers = vec![
      (1, dead[0]),
      (1, w1),
      (2, dead[1]),
      (2, w2),
      (2, w2),
      (3, w3),
    ];
    let (c1, r1) = witness_cfg(d1.path(), 606, 1, p1, peers.clone())?;
    let (c2, r2) = witness_cfg(d2.path(), 606, 2, p2, peers.clone())?;
    let (c3, r3) = witness_cfg(d3.path(), 606, 3, p3, peers)?;

    let n1 = RunningWitness::boot(&c1, r1, 1).await?;
    let n2 = RunningWitness::boot(&c2, r2, 2).await?;
    let n3 = RunningWitness::boot(&c3, r3, 3).await?;

    let st1 = n1.status().await?;
    assert_eq!(st1.member_li, vec![1, 2, 3]);
    assert_eq!(st1.comm_peer_li, vec![2, 3]);
    assert!(!st1.fenced);
    let st2 = n2.status().await?;
    assert_eq!(st2.member_li, vec![1, 2, 3]);
    assert_eq!(st2.comm_peer_li, vec![1, 3]);

    publish_lease(w1, 1, 1, 61).await?;
    let dl = Instant::now() + TIMEOUT;
    loop {
      let s1 = n1.status().await?.committed_slot;
      let s2 = n2.status().await?.committed_slot;
      let s3 = n3.status().await?.committed_slot;
      if [s1, s2, s3].into_iter().all(|s| s.is_some()) {
        break;
      }
      assert!(Instant::now() < dl, "commit stalled over backup IP");
      sleep(Duration::from_millis(20)).await;
    }

    n1.stop().await?;
    n2.stop().await?;
    n3.stop().await?;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn c06_server_assembly_all_unreachable_fails_closed_and_rejects_excess_endpoints() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let d1 = TempDir::new("iso")?;
    let p1 = free_peer_block()?;
    let w1 = witness_addr(p1);
    let dead = dead_udp_addrs(3)?;
    let peers = vec![(1, w1), (2, dead[0]), (2, dead[1]), (3, dead[2])];
    let (c1, r1) = witness_cfg(d1.path(), 607, 1, p1, peers)?;
    let n1 = RunningWitness::boot(&c1, r1, 1).await?;

    let st = n1.status().await?;
    assert_eq!(st.member_li, vec![1, 2, 3]);
    assert_eq!(st.committed_slot, None);

    let ep = loopback_ep(62)?;
    let conn = ep.connect(w1).await?;
    let rpc = RpcClient::new(conn.clone());
    let res = rpc
      .unary_with_opts::<_, LeaseRpcResp>(
        SVC_LEASE,
        M_LEASE_BEGIN_HANDOFF,
        &LeaseBeginHandoffReq { shard: 1, owner: 1 },
        CallOpts::default().with_timeout(Duration::from_millis(300)),
      )
      .await;
    assert!(matches!(res, Err(_) | Ok(LeaseRpcResp::Err(_))));
    conn.close().await;
    assert_eq!(n1.status().await?.committed_slot, None);
    n1.stop().await?;

    // Exceeding MAX_NODE_ENDPOINTS (8) for a single peer must fail closed at startup.
    let d_bad = TempDir::new("too_many_ep")?;
    let p_bad = free_peer_block()?;
    let mut bad_peers = vec![(1, witness_addr(p_bad))];
    for addr in dead_udp_addrs(9)? {
      bad_peers.push((2, addr));
    }
    let (c_bad, r_bad) = witness_cfg(d_bad.path(), 608, 1, p_bad, bad_peers)?;
    let err = RunningWitness::boot(&c_bad, r_bad, 1).await;
    assert!(matches!(err, Err(SrvError::Invalid(_))));
    Ok::<(), Box<dyn Error>>(())
  }))
}
