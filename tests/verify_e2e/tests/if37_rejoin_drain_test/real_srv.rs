use std::{
  env, fs,
  future::Future,
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::PathBuf,
  process,
  thread::{Builder as ThreadBuilder, JoinHandle as ThreadJoinHandle, sleep as thread_sleep},
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::TimeoutCeiling;
use anydb_net::Shutdown;
use anydb_runtime::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, EngineCfg, ValkeyCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server,
};
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpListener as HioTcpListener};

struct DirGuard(Vec<PathBuf>);

impl Drop for DirGuard {
  fn drop(&mut self) {
    for dir in &self.0 {
      let _ = fs::remove_dir_all(dir);
    }
  }
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind free tcp");
  l.local_addr().expect("free tcp local_addr")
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
  let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
  stream.set_read_timeout(Some(Duration::from_secs(2)))?;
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
) -> DaemonCfg {
  let engine = RuntimeAnyDbConfig {
    data_dir: Some(data_dir.clone()),
    node_id: Some(node_id),
    worker_core_cnt: 1,
    default_org_timeout: TimeoutCeiling::default(),
    ..RuntimeAnyDbConfig::default()
  };

  DaemonCfg {
    engine,
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: true,
      plain_listen: free_tcp_addr(),
      tls_listen: None,
    }],
    valkey: ValkeyCfg {
      inline_value_max_byte: 1024,
      gc_batch_size: 256,
      max_databases: 0,
      maxmemory: 0,
      maxmemory_policy: String::from("noeviction"),
      notify_keyspace_events: String::new(),
    },
    admin_listen: free_tcp_addr(),
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: data_dir,
    shutdown_grace_ms: 250,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Consensus],
      peer_listen: Some(peer_base),
      consensus_peer_li,
      obj_peer_li,
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  }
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
) -> SpawnedSrv
where
  F: FnOnce(Shutdown) -> Fut + Send + 'static,
  Fut: Future<Output = Result<(), String>>,
{
  let stop_addr = free_tcp_addr();
  let thread = ThreadBuilder::new()
    .name(name)
    .spawn(move || {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(async move {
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
      })
    })
    .expect("spawn server thread");
  SpawnedSrv {
    node_id,
    boot_id,
    admin_addr,
    stop_addr,
    thread,
  }
}

fn launch_srv_node(node_id: u32, boot_id: u64, cfg: DaemonCfg) -> SpawnedSrv {
  spawn_daemon_thread(
    format!("if37_srv_{node_id}_{boot_id}"),
    node_id,
    boot_id,
    cfg.admin_listen,
    |stop| async move {
      server::serve(cfg, stop)
        .await
        .map_err(|err| err.to_string())
    },
  )
}

fn wait_srv_healthy(srv: SpawnedSrv) -> SpawnedSrv {
  let deadline = Instant::now() + Duration::from_secs(25);
  loop {
    if let Ok(resp) = http_get(srv.admin_addr, "/healthz")
      && resp.starts_with("HTTP/1.1 200")
    {
      return srv;
    }
    assert!(
      !srv.thread.is_finished(),
      "node {} boot {} exited before /healthz 200: {:?}",
      srv.node_id,
      srv.boot_id,
      srv.thread.join().expect("join failed server thread")
    );
    assert!(
      Instant::now() < deadline,
      "node {} boot {} /healthz failed to reach 200 OK",
      srv.node_id,
      srv.boot_id
    );
    thread_sleep(Duration::from_millis(25));
  }
}

fn spawn_srv_node(node_id: u32, boot_id: u64, cfg: DaemonCfg) -> SpawnedSrv {
  wait_srv_healthy(launch_srv_node(node_id, boot_id, cfg))
}

fn signal_srv_stop(srv: &SpawnedSrv) {
  let _ = TcpStream::connect_timeout(&srv.stop_addr, Duration::from_secs(2));
}

fn join_srv_node(srv: SpawnedSrv) {
  let (node_id, boot_id) = (srv.node_id, srv.boot_id);
  srv
    .thread
    .join()
    .unwrap_or_else(|_| panic!("join server thread node {node_id} boot {boot_id}"))
    .unwrap_or_else(|err| panic!("clean server shutdown node {node_id} boot {boot_id}: {err:?}"));
}

fn stop_srv_node(srv: SpawnedSrv) {
  signal_srv_stop(&srv);
  join_srv_node(srv);
}

fn launch_obj_node(data_dir: PathBuf, peer_base: SocketAddr) -> (SocketAddr, SpawnedSrv) {
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let mut cfg = build_daemon_cfg(4, data_dir, peer_base, Vec::new(), Vec::new());
  cfg.engine_li[0].enabled = false;
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  let ready_listener = TcpListener::bind("127.0.0.1:0").expect("bind obj ready listener");
  let ready_addr = ready_listener.local_addr().expect("obj ready local_addr");
  let srv = spawn_daemon_thread(
    String::from("if37_obj_4"),
    4,
    400,
    cfg.admin_listen,
    move |stop| async move {
      let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])
        .map_err(|e| e.to_string())?;
      let boot = server::node::boot_node_obj(&cfg, roles, 0, &stop)
        .await
        .map_err(|e| e.to_string());
      let _ = TcpStream::connect(ready_addr);
      let (_obj, handles) = boot?;
      server::bootstrap::await_listener_li(&stop, handles)
        .await
        .map_err(|e| e.to_string())
    },
  );
  let _ = ready_listener.accept().expect("shared obj node ready");
  (obj_addr, srv)
}

fn assert_live_peers(srvs: &[Option<SpawnedSrv>], verify_boot: bool) {
  for slot in srvs.iter().take(2) {
    let live = slot.as_ref().expect("live node");
    let health = http_get(live.admin_addr, "/healthz").expect("live peer health");
    assert!(
      health.starts_with("HTTP/1.1 200"),
      "node {}: {health}",
      live.node_id
    );
    if verify_boot {
      assert_eq!(live.boot_id, u64::from(live.node_id) * 100 + 1);
    }
  }
}

#[test]
fn if37_three_node_real_srv_drain_and_crash_rejoin_zero_live_restarts() {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dirs: Vec<PathBuf> = (1..=4_u32)
    .map(|id| {
      let d = env::temp_dir().join(format!("anydb_if37_srv_{}_{}_{id}", process::id(), nanos));
      let _ = fs::remove_dir_all(&d);
      fs::create_dir_all(&d).expect("create node dir");
      d
    })
    .collect();
  let _guard = DirGuard(dirs.clone());
  let mut port_cursor = 43_000_u16 + ((process::id() as u16 % 100) * 15);
  let (obj_addr, obj_srv) =
    launch_obj_node(dirs[3].clone(), free_peer_triple_base(&mut port_cursor));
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
  for idx in 0..3 {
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
      ),
    ));
  }
  let mut srvs: Vec<Option<SpawnedSrv>> = launched
    .into_iter()
    .map(|srv| Some(wait_srv_healthy(srv)))
    .collect();

  // Round 1: Graceful online drain & same-nodeId higher-boot_id restart of Node 3.
  // Keep shared `obj-core-0` on the pure Obj node and `witness-node-3` intact across restarts.
  stop_srv_node(srvs[2].take().expect("node 3 present"));
  assert!(dirs[2].join("witness-node-3").exists());
  assert!(dirs[3].join("obj-core-0").exists());
  assert_live_peers(&srvs, false);
  srvs[2] = Some(spawn_srv_node(
    3,
    302,
    build_daemon_cfg(
      3,
      dirs[2].clone(),
      peer_bases[2],
      consensus_peers.clone(),
      obj_peers.clone(),
    ),
  ));

  // Round 2: Abrupt crash/disconnect & higher-incarnation rejoin of Node 3 with zero live restarts.
  stop_srv_node(srvs[2].take().expect("node 3 r1"));
  thread_sleep(Duration::from_millis(60));
  assert!(dirs[2].join("witness-node-3").exists());
  assert!(dirs[3].join("obj-core-0").exists());
  assert_live_peers(&srvs, true);
  srvs[2] = Some(spawn_srv_node(
    3,
    303,
    build_daemon_cfg(
      3,
      dirs[2].clone(),
      peer_bases[2],
      consensus_peers,
      obj_peers,
    ),
  ));

  for s in srvs.into_iter().flatten() {
    stop_srv_node(s);
  }
  stop_srv_node(obj_srv);
}
