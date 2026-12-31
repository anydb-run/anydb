use std::{
  env, fs,
  future::Future,
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle as ThreadJoinHandle, sleep as thread_sleep},
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::TimeoutCeiling;
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig as RuntimeAnyDbConfig, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, EngineCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    self, bootstrap,
    drain::{self, DrainTicket},
    node,
  },
};
use anydb_verify_e2e::{TestResult, VerifyError, message};
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpListener as HioTcpListener};
use hio_exec::cold_pin;

type RealSrvResult<T> = Result<T, VerifyError>;

struct DirGuard(Vec<PathBuf>);

impl Drop for DirGuard {
  fn drop(&mut self) {
    for dir in &self.0 {
      let _ = fs::remove_dir_all(dir);
    }
  }
}

fn free_tcp_addr() -> RealSrvResult<SocketAddr> {
  let l = TcpListener::bind("127.0.0.1:0")
    .map_err(|err| message(format!("bind free tcp failed: {err}")))?;
  l.local_addr()
    .map_err(|err| message(format!("free tcp local_addr failed: {err}")))
}

/// Reserves three consecutive unused loopback ports for `obj (+0)`, `kv (+1)`, and `witness (+2)`.
fn free_peer_triple_base(cursor: &mut u16) -> SocketAddr {
  while *cursor < 60_000 {
    let base = *cursor;
    *cursor = base.saturating_add(3);
    let u0 = UdpSocket::bind(("127.0.0.1", base));
    let u1 = UdpSocket::bind(("127.0.0.1", base + 1));
    let u2 = UdpSocket::bind(("127.0.0.1", base + 2));
    if u0.is_ok() && u1.is_ok() && u2.is_ok() {
      return SocketAddr::from(([127, 0, 0, 1], base));
    }
  }
  SocketAddr::from(([127, 0, 0, 1], 45_120))
}

fn http_get(addr: SocketAddr, path: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(1))?;
  stream.set_read_timeout(Some(Duration::from_secs(5)))?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  stream.write_all(req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

fn build_daemon_cfg(
  node_id: u32,
  data_dir: PathBuf,
  peer_base: SocketAddr,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
  obj_peer_li: Vec<SocketAddr>,
) -> RealSrvResult<DaemonCfg> {
  let engine = RuntimeAnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(data_dir.clone()),
      node_id: Some(node_id),
      worker_core_cnt: 1,
      ..SharedEngineCfg::default()
    },
    default_org_timeout: TimeoutCeiling::default(),
    ..RuntimeAnyDbConfig::default()
  };

  Ok(DaemonCfg {
    engine,
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: true,
      plain_listen: free_tcp_addr()?,
      tls_listen: None,
    }],
    admin_listen: free_tcp_addr()?,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: data_dir,
    shutdown_grace_ms: 250,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Consensus],
      cluster_id: Some(1),
      peer_listen: Some(peer_base),
      consensus_peer_li,
      obj_peer_li,
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  })
}

struct SpawnedSrv {
  node_id: u32,
  boot_id: u64,
  admin_addr: SocketAddr,
  stop_addr: SocketAddr,
  thread: ThreadJoinHandle<Result<(), String>>,
}

fn spawn_daemon_thread<F, Fut>(
  name: String,
  node_id: u32,
  boot_id: u64,
  admin_addr: SocketAddr,
  body: F,
) -> RealSrvResult<SpawnedSrv>
where
  F: FnOnce(Shutdown) -> Fut + Send + 'static,
  Fut: Future<Output = Result<(), String>>,
{
  let stop_addr = free_tcp_addr()?;
  let thread = ThreadBuilder::new()
    .name(name)
    .stack_size(16 * 1024 * 1024)
    .spawn(move || {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let stop_listener =
          HioTcpListener::bind(current_net_core(), stop_addr).map_err(|err| err.to_string())?;
        let stop_trig = stop.clone();
        let stop_task = spawn_local(async move {
          let _ = stop_listener.accept().await;
          stop_trig.trigger();
        });
        let res = body(stop).await;
        stop_task.cancel();
        let _ = stop_task.await;
        res
      }))
    })
    .map_err(|err| message(format!("spawn server thread failed: {err}")))?;
  Ok(SpawnedSrv {
    node_id,
    boot_id,
    admin_addr,
    stop_addr,
    thread,
  })
}

fn launch_srv_node(
  node_id: u32,
  boot_id: u64,
  cfg: DaemonCfg,
  ticket: Option<DrainTicket>,
) -> RealSrvResult<SpawnedSrv> {
  spawn_daemon_thread(
    format!("if37_srv_{node_id}_{boot_id}"),
    node_id,
    boot_id,
    cfg.admin_listen,
    |stop| async move {
      match ticket {
        Some(ticket) => cold_pin(|| drain::serve(cfg, stop, ticket)).await,
        None => cold_pin(|| server::serve(cfg, stop)).await,
      }
      .map_err(|err| err.to_string())
    },
  )
}

fn wait_srv_healthy(srv: SpawnedSrv) -> RealSrvResult<SpawnedSrv> {
  let deadline = Instant::now() + Duration::from_secs(45);
  loop {
    if let Ok(resp) = http_get(srv.admin_addr, "/healthz")
      && resp.starts_with("HTTP/1.1 200")
    {
      return Ok(srv);
    }
    if srv.thread.is_finished() {
      let (node_id, boot_id) = (srv.node_id, srv.boot_id);
      let exited = srv.thread.join().map_err(|_| {
        message(format!(
          "join failed server thread node {node_id} boot {boot_id}"
        ))
      })?;
      return Err(message(format!(
        "node {node_id} boot {boot_id} exited before /healthz 200: {exited:?}"
      )));
    }
    if Instant::now() >= deadline {
      return Err(message(format!(
        "node {} boot {} /healthz failed to reach 200 OK",
        srv.node_id, srv.boot_id
      )));
    }
    thread_sleep(Duration::from_millis(25));
  }
}

fn spawn_srv_node(
  node_id: u32,
  boot_id: u64,
  cfg: DaemonCfg,
  ticket: Option<DrainTicket>,
) -> RealSrvResult<SpawnedSrv> {
  wait_srv_healthy(launch_srv_node(node_id, boot_id, cfg, ticket)?)
}

fn signal_srv_stop(srv: &SpawnedSrv) -> RealSrvResult<()> {
  if let Err(err) = TcpStream::connect_timeout(&srv.stop_addr, Duration::from_secs(5))
    && !srv.thread.is_finished()
  {
    return Err(message(format!(
      "signal stop node {} boot {}: {err}",
      srv.node_id, srv.boot_id
    )));
  }
  Ok(())
}

fn join_srv_node(srv: SpawnedSrv) -> RealSrvResult<()> {
  let (node_id, boot_id) = (srv.node_id, srv.boot_id);
  let joined = srv
    .thread
    .join()
    .map_err(|_| message(format!("join server thread node {node_id} boot {boot_id}")))?;
  joined.map_err(|err| {
    message(format!(
      "clean server shutdown node {node_id} boot {boot_id}: {err:?}"
    ))
  })
}

fn stop_srv_node(srv: SpawnedSrv) -> RealSrvResult<()> {
  signal_srv_stop(&srv)?;
  join_srv_node(srv)
}

fn launch_obj_node(
  data_dir: PathBuf,
  peer_base: SocketAddr,
) -> RealSrvResult<(SocketAddr, SpawnedSrv)> {
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let mut cfg = build_daemon_cfg(4, data_dir, peer_base, Vec::new(), Vec::new())?;
  cfg.engine_li[0].enabled = false;
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  let ready_listener = TcpListener::bind("127.0.0.1:0")
    .map_err(|err| message(format!("bind obj ready listener failed: {err}")))?;
  let ready_addr = ready_listener
    .local_addr()
    .map_err(|err| message(format!("obj ready local_addr failed: {err}")))?;
  let srv = spawn_daemon_thread(
    String::from("if37_obj_4"),
    4,
    400,
    cfg.admin_listen,
    move |stop| async move {
      let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])
        .map_err(|e| e.to_string())?;
      let boot = cold_pin(|| node::boot_node_obj(&cfg, roles, 0, &stop))
        .await
        .map_err(|e| e.to_string());
      let _ = TcpStream::connect(ready_addr);
      let (_obj, handles) = boot?;
      cold_pin(|| bootstrap::await_listener_li(&stop, handles))
        .await
        .map_err(|e| e.to_string())
    },
  )?;
  ready_listener
    .accept()
    .map_err(|err| message(format!("shared obj node ready failed: {err}")))?;
  Ok((obj_addr, srv))
}

fn assert_live_peers(srvs: &[Option<SpawnedSrv>], verify_boot: bool) -> RealSrvResult<()> {
  for slot in srvs.iter().take(2) {
    let Some(live) = slot.as_ref() else {
      return Err(message("live node missing"));
    };
    let health = http_get(live.admin_addr, "/healthz").map_err(|err| {
      let finished = live.thread.is_finished();
      message(format!(
        "live peer health node {} (thread_finished={finished}): {err}",
        live.node_id
      ))
    })?;
    if !health.starts_with("HTTP/1.1 200") {
      return Err(message(format!("node {}: {health}", live.node_id)));
    }
    if verify_boot && live.boot_id != u64::from(live.node_id) * 100 + 1 {
      return Err(message(format!(
        "node {} boot {} changed during peer restart",
        live.node_id, live.boot_id
      )));
    }
  }
  Ok(())
}

fn require_dir(path: &Path) -> RealSrvResult<()> {
  if path.exists() {
    return Ok(());
  }
  Err(message(format!("missing path {}", path.display())))
}

#[test]
fn if37_three_node_real_srv_drain_and_crash_rejoin_zero_live_restarts() -> TestResult {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dirs: Vec<PathBuf> = (1..=4_u32)
    .map(|id| {
      let d = env::temp_dir().join(format!("anydb_if37_srv_{}_{}_{id}", process::id(), nanos));
      let _ = fs::remove_dir_all(&d);
      if let Err(err) = fs::create_dir_all(&d) {
        return Err(message(format!("create node dir {}: {err}", d.display())));
      }
      Ok(d)
    })
    .collect::<RealSrvResult<Vec<PathBuf>>>()?;
  let _guard = DirGuard(dirs.clone());
  let mut port_cursor = 43_000_u16 + ((process::id() as u16 % 100) * 15);
  let (obj_addr, obj_srv) =
    launch_obj_node(dirs[3].clone(), free_peer_triple_base(&mut port_cursor))?;
  let obj_peers = vec![obj_addr];
  let peer_bases: Vec<SocketAddr> = (0..3)
    .map(|_| free_peer_triple_base(&mut port_cursor))
    .collect();
  let consensus_peers: Vec<(u32, SocketAddr)> = peer_bases
    .iter()
    .enumerate()
    .map(|(i, b)| (i as u32 + 1, SocketAddr::new(b.ip(), b.port() + 2)))
    .collect();

  let mut launched = Vec::with_capacity(3);
  // Only the final incarnation of node 3 participates in the group shutdown.
  let [first, second, last] = DrainTicket::group(Duration::from_secs(45));
  for (idx, ticket) in [Some(first), Some(second), None].into_iter().enumerate() {
    let id = idx as u32 + 1;
    launched.push(launch_srv_node(
      id,
      u64::from(id) * 100 + 1,
      build_daemon_cfg(
        id,
        dirs[idx].clone(),
        peer_bases[idx],
        consensus_peers.clone(),
        obj_peers.clone(),
      )?,
      ticket,
    )?);
  }
  let mut srvs: Vec<Option<SpawnedSrv>> = Vec::with_capacity(launched.len());
  for srv in launched {
    srvs.push(Some(wait_srv_healthy(srv)?));
  }

  // Round 1: Graceful online drain & same-nodeId higher-boot_id restart of Node 3.
  // Keep shared `obj-core-0` on the pure Obj node and `witness-node-3` intact across restarts.
  let node3 = srvs[2]
    .take()
    .ok_or_else(|| message("node 3 present expected"))?;
  stop_srv_node(node3)?;
  require_dir(&dirs[2].join("witness-node-3"))?;
  require_dir(&dirs[3].join("obj-core-0"))?;
  assert_live_peers(&srvs, false)?;
  srvs[2] = Some(spawn_srv_node(
    3,
    302,
    build_daemon_cfg(
      3,
      dirs[2].clone(),
      peer_bases[2],
      consensus_peers.clone(),
      obj_peers.clone(),
    )?,
    None,
  )?);

  // Round 2: Abrupt crash/disconnect & higher-incarnation rejoin of Node 3 with zero live restarts.
  let node3_r1 = srvs[2]
    .take()
    .ok_or_else(|| message("node 3 r1 expected"))?;
  stop_srv_node(node3_r1)?;
  thread_sleep(Duration::from_millis(60));
  require_dir(&dirs[2].join("witness-node-3"))?;
  require_dir(&dirs[3].join("obj-core-0"))?;
  assert_live_peers(&srvs, true)?;
  srvs[2] = Some(spawn_srv_node(
    3,
    303,
    build_daemon_cfg(
      3,
      dirs[2].clone(),
      peer_bases[2],
      consensus_peers,
      obj_peers,
    )?,
    Some(last),
  )?);

  // Start every SQL drain while all KV and witness peers are still available.
  // Joining a peer first would tear down its backend before the other flushes start.
  for srv in srvs.iter().flatten() {
    signal_srv_stop(srv)?;
  }
  for srv in srvs.into_iter().flatten() {
    join_srv_node(srv)?;
  }
  stop_srv_node(obj_srv)?;
  Ok(())
}
