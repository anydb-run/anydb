#![cfg(all(
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-obj",
  feature = "role-compact"
))]

use core::{error::Error, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, TopoSnapshot, TopoView};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, EngineId, NodeId, ShardId};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    kv_adapter::{NodeKvBackend, RemoteKvStore},
    node_kv::boot_node_kv,
    node_topo::{
      M_SHARD_DRAIN, SVC_TOPO, ShardCtrlResp, ShardDrainReq, ShardDrainTargetReq, TopoSyncArgs,
      build_remote_kv_client, fetch_snapshot_from_seeds, spawn_topo_sync_loops,
    },
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, time::sleep};
use hio_chan::{CloseHandle, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

type TestResult = Result<(), Box<dyn Error>>;

struct DirCleanup(Vec<PathBuf>);

impl Drop for DirCleanup {
  fn drop(&mut self) {
    for d in &self.0 {
      let _ = fs::remove_dir_all(d);
    }
  }
}

struct NodeGuard {
  stop: Option<CloseHandle<mpmc::Null>>,
  join: Option<JoinHandle<Result<(), SrvError>>>,
}

impl NodeGuard {
  fn spawn(cfg: DaemonCfg) -> Result<Self, Box<dyn Error>> {
    let (stop, stop_rx) = mpmc::null_async();
    let join = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;
    Ok(Self {
      stop: Some(stop),
      join: Some(join),
    })
  }

  fn stop_and_join(&mut self) -> TestResult {
    drop(self.stop.take());
    if let Some(j) = self.join.take() {
      j.join()
        .map_err(|_| String::from("node thread panicked"))??;
    }
    Ok(())
  }
}

impl Drop for NodeGuard {
  fn drop(&mut self) {
    drop(self.stop.take());
    if let Some(j) = self.join.take() {
      let _ = j.join();
    }
  }
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-drain-redir-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let l = TcpListener::bind("127.0.0.1:0")?;
  Ok(l.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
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

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn base_cfg(dir: &Path) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn witness_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  shard_count: u32,
) -> Result<DaemonCfg, Box<dyn Error>> {
  let mut c = base_cfg(dir)?;
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr()?;
  c.node.enabled_role_li = vec![NodeRole::Consensus];
  c.node.cluster_id = Some(1);
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers;
  c.node.shard_count = Some(shard_count);
  Ok(c)
}

struct DataPeers {
  witness: Vec<(u32, SocketAddr)>,
  kv_seeds: Vec<SocketAddr>,
  obj: Vec<SocketAddr>,
}

fn data_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: DataPeers,
  shard_count: u32,
) -> Result<DaemonCfg, Box<dyn Error>> {
  let mut c = base_cfg(dir)?;
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr()?;
  c.node.enabled_role_li = if peers.obj.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv]
  } else {
    vec![NodeRole::Kv]
  };
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers.witness;
  c.node.kv_peer_li = peers.kv_seeds;
  c.node.obj_peer_li = peers.obj;
  c.node.shard_count = Some(shard_count);
  c.node.init_shard_li = None;
  Ok(c)
}

fn wait_data_active(
  seed_w: SocketAddr,
  expected_ids: &[u64],
) -> Result<(u32, TopoSnapshot), Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dl = Instant::now() + Duration::from_secs(30);
    while Instant::now() < dl {
      if let Ok((sc, snap)) = fetch_snapshot_from_seeds(&[seed_w], 0).await {
        let ready = expected_ids.iter().all(|&id| {
          snap.member_li.iter().any(|m| {
            m.id.0 == id && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
          })
        });
        if ready {
          return Ok((sc, snap));
        }
      }
      sleep(Duration::from_millis(50)).await;
    }
    Err(format!("timed out waiting for DATA nodes {expected_ids:?}").into())
  }))
}

fn wait_witness_ready(seed_w: SocketAddr) -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dl = Instant::now() + Duration::from_secs(20);
    while Instant::now() < dl {
      if fetch_snapshot_from_seeds(&[seed_w], 0).await.is_ok() {
        return Ok(());
      }
      sleep(Duration::from_millis(50)).await;
    }
    Err("witness did not start listening".into())
  }))
}

fn send_drain<Req: icode::Encode>(
  addr: SocketAddr,
  req: &Req,
) -> Result<ShardCtrlResp, Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )?;
    let rpc = RpcClient::new(ep.connect(addr).await?);
    let resp: ShardCtrlResp = rpc
      .unary_with_opts(
        SVC_TOPO,
        M_SHARD_DRAIN,
        req,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await?;
    Ok(resp)
  }))
}

#[test]
fn single_node_m_shard_drain_rejects_cleanly_without_leaving_unowned_shard() -> TestResult {
  let sc = 8_u32;
  let (dw, d1) = (unique_dir("single_w")?, unique_dir("single_d1")?);
  let _dirs = DirCleanup(vec![dw.clone(), d1.clone()]);
  let (pw, p1) = (free_peer_block()?, free_peer_block()?);
  let w = peer_offset(pw, 2);
  let mut nw = NodeGuard::spawn(witness_cfg(101, &dw, pw, vec![(101, w)], sc)?)?;
  wait_witness_ready(w)?;
  let mut n1 = NodeGuard::spawn(data_cfg(
    1,
    &d1,
    p1,
    DataPeers {
      witness: vec![(101, w)],
      kv_seeds: vec![w],
      obj: Vec::new(),
    },
    sc,
  )?)?;
  let (_, snap) = wait_data_active(w, &[1])?;

  let dc = unique_dir("single_cli")?;
  let _dc_clean = DirCleanup(vec![dc.clone()]);
  let mut cli_cfg = base_cfg(&dc)?;
  cli_cfg.engine.shared.node_id = Some(99);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.admin_listen = free_tcp_addr()?;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Compact];
  cli_cfg.node.consensus_peer_li = vec![(101, w)];
  cli_cfg.node.kv_peer_li = vec![p1];
  cli_cfg.node.obj_peer_li = vec![peer_offset(p1, 1)];
  let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[])?;

  let rt = Runtime::new()?;
  let (sid, e1, key) = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop).await?;
    let kv = kv_opt.ok_or("missing remote kv")?;
    let key = b"k-single-node-drain".to_vec();
    let f = {
      let mut out = None;
      let mut last_get_err = None;
      let mut last_fence_err = None;
      // Allow up to 10s (matching `wait_owner`) for cold on-demand acquire and topo sync.
      for _ in 0..200 {
        if let Err(err) = kv.get(&key, None, None).await {
          last_get_err = Some(err);
        }
        match kv.shard_fence(&key) {
          Ok(fence) => {
            out = Some(fence);
            break;
          }
          Err(err) => last_fence_err = Some(err),
        }
        sleep(Duration::from_millis(50)).await;
      }
      out.ok_or_else(|| {
        format!(
          "single-node fence did not converge: get={last_get_err:?}, fence={last_fence_err:?}"
        )
      })?
    };
    kv.write_batch(
      &[f],
      &[WriteItem {
        key: key.clone(),
        op: WriteOp::Put(b"still-held".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<_, Box<dyn Error>>((f.shard.0, f.epoch.0, key))
  }))?;
  let _ = snap;

  // With only 1 active DATA member, M_SHARD_DRAIN must fail without revoking the grant.
  let rej = send_drain(
    p1,
    &ShardDrainReq {
      shard_id: sid,
      expected_owner: 1,
      expected_epoch: e1,
    },
  )?;
  assert!(!rej.ok, "single-node drain must reject: {rej:?}");

  // Shard remains held and readable/writable on node 1.
  let rt2 = Runtime::new()?;
  let roles2 = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[])?;
  rt2.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles2, 98, 0, None, &stop).await?;
    let kv = kv_opt.ok_or("missing remote kv")?;
    assert_eq!(
      kv.get(&key, None, None).await?,
      Some(b"still-held".to_vec())
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<_, Box<dyn Error>>(())
  }))?;

  n1.stop_and_join()?;
  nw.stop_and_join()?;
  Ok(())
}

#[test]
fn m_shard_drain_redirects_default_hash_owner_to_live_peer_and_client_recovers() -> TestResult {
  let sc = 8_u32;
  let (dw, d1, d2) = (
    unique_dir("2n_w")?,
    unique_dir("2n_d1")?,
    unique_dir("2n_d2")?,
  );
  let _dirs = DirCleanup(vec![dw.clone(), d1.clone(), d2.clone()]);
  let (pw, p1, p2) = (free_peer_block()?, free_peer_block()?, free_peer_block()?);
  let w = peer_offset(pw, 2);
  let mut nw = NodeGuard::spawn(witness_cfg(101, &dw, pw, vec![(101, w)], sc)?)?;
  wait_witness_ready(w)?;

  let mut n1 = NodeGuard::spawn(data_cfg(
    1,
    &d1,
    p1,
    DataPeers {
      witness: vec![(101, w)],
      kv_seeds: vec![w],
      obj: Vec::new(),
    },
    sc,
  )?)?;
  let mut n2 = NodeGuard::spawn(data_cfg(
    2,
    &d2,
    p2,
    DataPeers {
      witness: vec![(101, w)],
      kv_seeds: vec![w, p1],
      obj: vec![peer_offset(p1, 1)],
    },
    sc,
  )?)?;
  let (_, snap0) = wait_data_active(w, &[1, 2])?;

  // Find a key whose DefaultHash (ring without overrides) maps to Node 1.
  let mut ring_tv = TopoView::default();
  for m in &snap0.member_li {
    ring_tv.join_member(
      m.id,
      m.incarnation,
      m.endpoint_li.clone(),
      m.roles,
      DeadlineMs(1),
    )?;
    ring_tv.activate_member(m.id, m.incarnation, m.ready_roles, DeadlineMs(2))?;
  }
  let ring_router = ClusterRouter::new(NodeId(97), sc, ring_tv)?;
  let mut default_node1_key = None;
  for i in 0..1024_u32 {
    let k = format!("track1b-default1-{i}").into_bytes();
    let t = ring_router.route(&k, DeadlineMs(1))?;
    if t.owner == NodeId(1) {
      default_node1_key = Some((t.shard.0, k));
      break;
    }
  }
  let (sid, key) = default_node1_key.ok_or("expected a key whose DefaultHash routes to node 1")?;

  // Boot a long-lived remote client BEFORE drain, seed data on node 1, and verify drain recovery.
  let rt = Runtime::new()?;
  let test_res: TestResult = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (client, ep, tracked) = build_remote_kv_client(97, &[p1, p2], 0).await?;
    let sync_hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(97),
        seed_addrs: vec![p1, p2],
        tracked,
        local_topo: None,
      },
      &stop,
    )?;
    let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client))?);

    // Ensure shard `sid` is held by node 1 and write initial value.
    // Allow up to 10s (matching `wait_owner`) for cold on-demand acquire and topo sync.
    let mut e1 = None;
    let mut last_get_err = None;
    let mut last_fence_err = None;
    for _ in 0..200 {
      if let Err(err) = kv.get(&key, None, None).await {
        last_get_err = Some(err);
      }
      match kv.shard_fence(&key) {
        Ok(f) if f.owner == NodeId(1) && f.epoch.0 > 0 => {
          e1 = Some(f.epoch.0);
          break;
        }
        Ok(f) => last_fence_err = Some(format!("unexpected fence: {f:?}")),
        Err(err) => last_fence_err = Some(err.to_string()),
      }
      sleep(Duration::from_millis(50)).await;
    }
    let e1 = e1.ok_or_else(|| {
      format!("shard did not converge to node 1: get={last_get_err:?}, fence={last_fence_err:?}")
    })?;
    let f1 = [kv.shard_fence(&key)?];
    kv.write_batch(
      &f1,
      &[WriteItem {
        key: key.clone(),
        op: WriteOp::Put(b"before-drain".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(
      kv.get(&key, None, None).await?,
      Some(b"before-drain".to_vec())
    );

    // Call M_SHARD_DRAIN on node 1 WITHOUT calling M_SHARD_ACQUIRE on node 2.
    let ep_drain = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 14)),
    )?;
    let drain_rpc = RpcClient::new(ep_drain.connect(p1).await?);
    let drain_resp: ShardCtrlResp = drain_rpc
      .unary_with_opts(
        SVC_TOPO,
        M_SHARD_DRAIN,
        &ShardDrainTargetReq {
          shard_id: sid,
          expected_owner: 1,
          expected_epoch: e1,
          target_owner: None,
        },
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await?;
    assert!(
      drain_resp.ok && drain_resp.epoch == e1,
      "drain failed: {drain_resp:?}"
    );

    // Witness snapshot must show an explicit DrainRedirect to Node 2 (not cleared back to DefaultHash=1).
    let (_, after_snap) = fetch_snapshot_from_seeds(&[w], 0).await?;
    let ov = after_snap
      .shard_override_li
      .iter()
      .find(|&&(s, ..)| s.0 == sid)
      .ok_or("drained shard override must redirect to successor, not be cleared")?;
    assert_eq!(ov.1.owner, NodeId(2));
    assert_eq!(ov.1.reason, OverrideReason::DrainRedirect);

    // Client point read/put via KvRpcClient recovers onto Node 2 without lingering NotHeld!
    assert_eq!(
      client.get(&key, 1_000).await?,
      Some(b"before-drain".to_vec())
    );
    client
      .put(key.clone(), b"after-drain".to_vec(), 1_000)
      .await?;
    assert_eq!(
      client.get(&key, 1_000).await?,
      Some(b"after-drain".to_vec())
    );

    // Background topology sync refreshes asynchronously after RetryNow; poll briefly until the router converges.
    let route_dl = Instant::now() + Duration::from_secs(2);
    let final_route = loop {
      match client.route_shard(ShardId::new(sid), 1_000) {
        Ok(route) if route.owner == NodeId(2) && route.shard_epoch.is_some_and(|e| e.0 > e1) => {
          break route;
        }
        res if Instant::now() >= route_dl => break res?,
        _ => sleep(Duration::from_millis(20)).await,
      }
    };
    assert_eq!(final_route.owner, NodeId(2));
    assert!(final_route.shard_epoch.is_some_and(|e| e.0 > e1));

    stop.trigger();
    for h in sync_hs {
      let _ = h.await;
    }
    Ok(())
  }));

  std_sleep(Duration::from_millis(20));
  n2.stop_and_join()?;
  n1.stop_and_join()?;
  nw.stop_and_join()?;
  test_res
}
