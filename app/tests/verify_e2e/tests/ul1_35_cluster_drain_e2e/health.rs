//! Readiness probes, peer port-block allocation, and bounded waits for the `UL1_35` cluster drain suite.

use std::{
  env, fs,
  io::{ErrorKind, Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as NetShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::Path,
  process::{Child, Command, ExitStatus},
  thread,
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{DaemonCfg, EngineCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{bootstrap, node},
};
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver},
  select,
  signal::ShutdownFlag,
  spawn_local,
};
use hio_exec::cold_pin;

use super::{NodeHandle, TOPO_CHILD_ENV, TOPO_TEST_NAME, TopoChildSpec};

/// Budget for dialing one `/healthz` probe.
const HEALTHZ_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Budget for reading one `/healthz` response.
const HEALTHZ_READ_TIMEOUT: Duration = Duration::from_secs(2);
/// Budget for writing one `/healthz` request.
const HEALTHZ_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
/// Poll interval between consecutive readiness probes.
const READY_POLL_INTERVAL: Duration = Duration::from_millis(80);
/// Attempt cap while searching for three disjoint UDP port blocks.
const PEER_BLOCK_ATTEMPTS: usize = 512;

/// Allocates four mutually disjoint 3-port UDP blocks on IPv4 loopback.
pub(super) fn alloc_four_peer_blocks() -> [SocketAddr; 4] {
  let mut held: Vec<UdpSocket> = Vec::new();
  let mut base_li: Vec<SocketAddr> = Vec::new();
  for _ in 0..PEER_BLOCK_ATTEMPTS {
    if base_li.len() == 4 {
      break;
    }
    let Ok(u0) = UdpSocket::bind("127.0.0.1:0") else {
      continue;
    };
    let Ok(local) = u0.local_addr() else {
      continue;
    };
    let base = local.port();
    if base >= 65_000 {
      continue;
    }
    let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1)) else {
      continue;
    };
    let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2)) else {
      continue;
    };
    // Keep the reservation sockets open until all blocks are chosen so blocks never overlap.
    held.extend([u0, u1, u2]);
    base_li.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
  }
  drop(held);
  match base_li.try_into() {
    Ok(block_li) => block_li,
    Err(_) => panic!("failed to allocate four disjoint 3-port UDP blocks"),
  }
}

/// Keeps a dedicated shared `NodeRole::Obj` server running for the cluster test lifetime.
pub(super) struct SharedObjGuard {
  flag: ShutdownFlag,
  join: Option<thread::JoinHandle<Result<(), String>>>,
}

impl Drop for SharedObjGuard {
  fn drop(&mut self) {
    self.flag.set();
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
  }
}

/// Spawns one shared `NodeRole::Obj` node so shard migrations across KV nodes retain all SSTs.
pub(super) fn spawn_shared_obj_node(
  dir: &Path,
  peer_base: SocketAddr,
) -> (SocketAddr, SharedObjGuard) {
  let _ = fs::create_dir_all(dir);
  let ready_listener = TcpListener::bind("127.0.0.1:0").expect("bind obj ready listener");
  let ready_addr = ready_listener.local_addr().expect("obj ready addr");
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let cfg = DaemonCfg {
    engine: AnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: Some(dir.to_path_buf()),
        node_id: Some(4),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: false,
      plain_listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      tls_listen: None,
    }],
    admin_listen: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: dir.to_path_buf(),
    shutdown_grace_ms: 1_500,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::Obj],
      peer_listen: Some(peer_base),
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  };
  let flag = ShutdownFlag::new();
  let t_flag = flag.clone();
  let join = thread::Builder::new()
    .name(String::from("ul1_35_shared_obj"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let s_bridge = stop.clone();
        let bridge = spawn_local(async move {
          select(s_bridge.wait(), t_flag.wait()).await;
          s_bridge.trigger();
        });
        let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])
          .map_err(|err| err.to_string())?;
        let boot = cold_pin(|| node::boot_node_obj(&cfg, roles, 0, &stop))
          .await
          .map_err(|err| err.to_string());
        let _ = TcpStream::connect(ready_addr);
        let (_obj, handles) = boot?;
        let serve_res = cold_pin(|| bootstrap::await_listener_li(&stop, handles))
          .await
          .map_err(|err| err.to_string());
        stop.trigger();
        let _ = bridge.await;
        serve_res
      }))
    })
    .expect("spawn shared obj node thread");
  let _ = ready_listener.accept().expect("shared obj node ready");
  (
    obj_addr,
    SharedObjGuard {
      flag,
      join: Some(join),
    },
  )
}

/// Allocates three mutually disjoint 3-port UDP blocks on IPv4 loopback.
pub(super) fn alloc_three_peer_blocks() -> [SocketAddr; 3] {
  let mut held: Vec<UdpSocket> = Vec::new();
  let mut base_li: Vec<SocketAddr> = Vec::new();
  for _ in 0..PEER_BLOCK_ATTEMPTS {
    if base_li.len() == 3 {
      break;
    }
    let Ok(u0) = UdpSocket::bind("127.0.0.1:0") else {
      continue;
    };
    let Ok(local) = u0.local_addr() else {
      continue;
    };
    let base = local.port();
    if base >= 65_000 {
      continue;
    }
    let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1)) else {
      continue;
    };
    let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2)) else {
      continue;
    };
    // Keep the reservation sockets open until all three blocks are chosen so blocks never overlap.
    held.extend([u0, u1, u2]);
    base_li.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
  }
  drop(held);
  match base_li.try_into() {
    Ok(block_li) => block_li,
    Err(_) => panic!("failed to allocate three disjoint 3-port UDP blocks"),
  }
}

/// Probes `GET /healthz` on `addr` and reports whether an `HTTP/1.1 200` status arrives.
pub(super) fn http_healthz_ok(addr: SocketAddr) -> bool {
  let Ok(mut sock) = TcpStream::connect_timeout(&addr, HEALTHZ_CONNECT_TIMEOUT) else {
    return false;
  };
  let _ = sock.set_read_timeout(Some(HEALTHZ_READ_TIMEOUT));
  let _ = sock.set_write_timeout(Some(HEALTHZ_WRITE_TIMEOUT));
  if sock
    .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    .is_err()
  {
    return false;
  }
  let _ = sock.shutdown(NetShutdown::Write);
  let mut buf: Vec<u8> = Vec::new();
  let mut chunk = [0_u8; 512];
  loop {
    match sock.read(&mut chunk) {
      Ok(0) => break,
      Ok(read_cnt) => buf.extend_from_slice(&chunk[..read_cnt]),
      // A stalled tail after partial bytes still carries the status line.
      Err(err) if err.kind() == ErrorKind::TimedOut && !buf.is_empty() => break,
      Err(_) => return false,
    }
  }
  buf.starts_with(b"HTTP/1.1 200")
}

/// Waits until every node answers `/healthz`, failing fast when a node thread exits early.
pub(super) fn wait_nodes_ready(nodes: &mut [(&mut NodeHandle, SocketAddr)], budget: Duration) {
  let deadline = Instant::now() + budget;
  loop {
    if nodes.iter().all(|(_, addr)| http_healthz_ok(*addr)) {
      return;
    }
    for (node, addr) in nodes.iter_mut() {
      if node.is_done() {
        let outcome = node.join_finished();
        panic!("node {addr} exited before /healthz readiness: {outcome:?}");
      }
    }
    assert!(
      Instant::now() < deadline,
      "timed out waiting for cluster /healthz readiness on {:?}",
      nodes.iter().map(|(_, addr)| *addr).collect::<Vec<_>>()
    );
    thread::sleep(READY_POLL_INTERVAL);
  }
}

/// Waits until every formal-topology child answers `/healthz`, failing fast on an early exit.
pub(super) fn wait_children_ready(
  children: &mut TopoChildren,
  addr_li: &[SocketAddr],
  budget: Duration,
) {
  let deadline = Instant::now() + budget;
  loop {
    if addr_li.iter().all(|&addr| http_healthz_ok(addr)) {
      return;
    }
    for (idx, addr) in addr_li.iter().enumerate() {
      if let Some(status) = children.poll_exit(idx) {
        panic!("formal topology child {idx} ({addr}) exited before readiness with {status:?}");
      }
    }
    assert!(
      Instant::now() < deadline,
      "timed out waiting for formal topology /healthz readiness: {:?}",
      addr_li
        .iter()
        .map(|&addr| (addr, http_healthz_ok(addr)))
        .collect::<Vec<_>>()
    );
    thread::sleep(READY_POLL_INTERVAL);
  }
}

/// Formal-topology child processes, killed when the parent test unwinds.
pub(super) struct TopoChildren {
  child_li: Vec<Child>,
  status_li: Vec<Option<ExitStatus>>,
}

fn spawn_topo_child(spec: &TopoChildSpec) -> Child {
  let exe = env::current_exe().expect("current test executable");
  Command::new(&exe)
    .args(["--exact", TOPO_TEST_NAME])
    .env(TOPO_CHILD_ENV, spec.encode())
    .spawn()
    .unwrap_or_else(|err| panic!("spawn topology child {}: {err}", spec.layout.node_id))
}

impl TopoChildren {
  pub(super) fn spawn(spec_li: &[TopoChildSpec]) -> Self {
    Self {
      child_li: spec_li.iter().map(spawn_topo_child).collect(),
      status_li: vec![None; spec_li.len()],
    }
  }

  pub(super) fn terminate(&self, idx: usize) {
    let pid = self.child_li[idx].id();
    Runtime::new()
      .expect("signal runtime")
      .block_on(Box::pin(async {
        current_driver().proc_kill(pid, ProcSignal::Terminate)
      }))
      .unwrap_or_else(|err| panic!("SIGTERM formal topology child {idx}: {err}"));
  }

  pub(super) fn poll_exit(&mut self, idx: usize) -> Option<ExitStatus> {
    if self.status_li[idx].is_none() {
      let status = self.child_li[idx]
        .try_wait()
        .unwrap_or_else(|err| panic!("poll formal topology child {idx}: {err}"))?;
      self.status_li[idx] = Some(status);
    }
    self.status_li[idx]
  }

  pub(super) fn await_exit(&mut self, idx: usize, budget: Duration) -> ExitStatus {
    let deadline = Instant::now() + budget;
    while self.poll_exit(idx).is_none() {
      assert!(
        Instant::now() < deadline,
        "formal topology child {idx} did not exit within {budget:?}"
      );
      thread::sleep(Duration::from_millis(50));
    }
    self.status_li[idx].expect("polled child exit status")
  }
}

impl Drop for TopoChildren {
  fn drop(&mut self) {
    for (idx, child) in self.child_li.iter_mut().enumerate() {
      if self.status_li[idx].is_none() {
        let _ = child.kill();
        let _ = child.wait();
      }
    }
  }
}
