//! ML10 multi-process cluster E2E: storage+dns+mail primary node paired with a
//! stateless `NodeRole::Dns` + `NodeRole::Mail` gateway over remote `kv_peer_li`/`obj_peer_li`.

#[path = "ml10_mail_e2e/wire_base.rs"]
mod wire;

use core::time::Duration;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  os::unix::fs::DirBuilderExt,
  path::PathBuf,
  process::{self, Child, Command, ExitStatus, Stdio},
  sync::atomic::{AtomicU64, Ordering},
  thread,
  time::Instant,
};

use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  DaemonCfg,
  app::ServerApp,
  config::EngineCfg,
  role::{NodeRole, NodeRoleCfg},
};
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver},
};

const CHILD_ENV: &str = "ANYDB_ML10_CLUSTER_CHILD";
const CHILD_TEST: &str = "ml10_cluster_mail_child";
const DKIM_KEY_HEX: &str = "1111111111111111111111111111111111111111111111111111111111111111";

struct DirGuard(PathBuf);

impl Drop for DirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_dir(tag: &str) -> PathBuf {
  static SEQ: AtomicU64 = AtomicU64::new(0);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("ml10_cluster_{tag}_{}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_tcp_port() -> u16 {
  free_tcp_addr().port()
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..64 {
    let s0 = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind base udp");
    let port = s0.local_addr().expect("base addr").port();
    if port > u16::MAX - 2 {
      continue;
    }
    if let (Ok(_), Ok(_)) = (
      UdpSocket::bind((Ipv4Addr::LOCALHOST, port + 1)),
      UdpSocket::bind((Ipv4Addr::LOCALHOST, port + 2)),
    ) {
      return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    }
  }
  panic!("failed to allocate 3 contiguous UDP ports");
}

fn reserve_dns_port() -> u16 {
  for _ in 0..64 {
    let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind tcp");
    let port = tcp.local_addr().expect("addr").port();
    drop(tcp);
    if UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
      return port;
    }
  }
  panic!("failed to reserve shared tcp/udp DNS port");
}

fn peer_offset(base: SocketAddr, offset: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port().saturating_add(offset))
}

fn write_service_conf(spec: &ClusterChildSpec, dns_port: u16, mail_port: u16) {
  let conf_dir = &spec.conf_dir;
  let node_id = spec.node_id;
  let admin_listen = spec.admin_listen;
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(conf_dir)
    .expect("create conf dir");
  let mut node_nt = format!(
    "node_id: {node_id}\nworker_core_cnt: 1\nkeyspace_prefix: anydb\nadmin_listen: {admin_listen}\nshutdown_grace_ms: 1500\n"
  );
  if let Some(dir) = spec.data_dir.as_deref() {
    node_nt.push_str(&format!("data_dir: {}\n", dir.display()));
  }
  if let Some(sock) = spec.admin_uds.as_deref() {
    node_nt.push_str(&format!("admin_uds: {}\n", sock.display()));
  }
  if let Some(peer) = spec.peer_listen {
    node_nt.push_str(&format!("peer_listen: {peer}\n"));
  }
  fs::write(conf_dir.join("node.nt"), node_nt).expect("write node.nt");
  if spec.data_dir.is_some() {
    fs::write(conf_dir.join("obj.nt"), "enabled: true\n").expect("write obj.nt");
  }
  fs::write(
    conf_dir.join("dns.nt"),
    format!("listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: ml10-cluster.example\n"),
  )
  .expect("write dns.nt");
  fs::write(
    conf_dir.join("mail.nt"),
    format!(
      "hostname: mx{node_id}.ml10-cluster.example\nports:\n  - {mail_port}\nbucket_resource_id: 7\n"
    ),
  )
  .expect("write mail.nt");
  fs::write(conf_dir.join("dkim.nt"), format!("v1: {DKIM_KEY_HEX}\n")).expect("write dkim.nt");
}

#[derive(Clone)]
struct ClusterChildSpec {
  node_id: u32,
  data_dir: Option<PathBuf>,
  conf_dir: PathBuf,
  admin_listen: SocketAddr,
  admin_uds: Option<PathBuf>,
  peer_listen: Option<SocketAddr>,
  kv_peer: Option<SocketAddr>,
  obj_peer: Option<SocketAddr>,
  consensus_peer: Option<SocketAddr>,
}

impl ClusterChildSpec {
  fn encode(&self) -> String {
    let opt_addr = |a: Option<SocketAddr>| a.map_or_else(String::new, |v| v.to_string());
    let opt_path = |p: Option<&PathBuf>| p.map_or_else(String::new, |v| v.display().to_string());
    [
      self.node_id.to_string(),
      opt_path(self.data_dir.as_ref()),
      self.conf_dir.display().to_string(),
      self.admin_listen.to_string(),
      opt_path(self.admin_uds.as_ref()),
      opt_addr(self.peer_listen),
      opt_addr(self.kv_peer),
      opt_addr(self.obj_peer),
      opt_addr(self.consensus_peer),
    ]
    .join("|")
  }

  fn parse(raw: &str) -> Self {
    let f: Vec<&str> = raw.split('|').collect();
    assert_eq!(f.len(), 9, "invalid ml10 cluster child spec: {raw}");
    let opt_addr = |s: &str| (!s.is_empty()).then(|| s.parse().expect("parse addr"));
    let opt_path = |s: &str| (!s.is_empty()).then(|| PathBuf::from(s));
    Self {
      node_id: f[0].parse().expect("node_id"),
      data_dir: opt_path(f[1]),
      conf_dir: PathBuf::from(f[2]),
      admin_listen: f[3].parse().expect("admin_listen"),
      admin_uds: opt_path(f[4]),
      peer_listen: opt_addr(f[5]),
      kv_peer: opt_addr(f[6]),
      obj_peer: opt_addr(f[7]),
      consensus_peer: opt_addr(f[8]),
    }
  }

  fn daemon_cfg(&self) -> DaemonCfg {
    let is_storage = self.data_dir.is_some();
    let role_li = if is_storage {
      vec![
        NodeRole::Obj,
        NodeRole::Kv,
        NodeRole::Consensus,
        NodeRole::Dns,
        NodeRole::Mail,
      ]
    } else {
      vec![NodeRole::Dns, NodeRole::Mail]
    };
    DaemonCfg {
      engine: AnyDbConfig {
        shared: SharedEngineCfg {
          data_dir: self.data_dir.clone(),
          node_id: Some(self.node_id),
          worker_core_cnt: 1,
          usage_flush_interval_ms: 60_000,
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
      admin_listen: self.admin_listen,
      uds_dir: None,
      admin_uds: self.admin_uds.clone(),
      node_key: None,
      conf_dir: self.conf_dir.clone(),
      shutdown_grace_ms: 1_500,
      node: NodeRoleCfg {
        enabled_role_li: role_li,
        peer_listen: self.peer_listen,
        dns_enabled: Some(true),
        mail_enabled: Some(true),
        kv_peer_li: self.kv_peer.into_iter().collect(),
        obj_peer_li: self.obj_peer.into_iter().collect(),
        consensus_peer_li: self.consensus_peer.into_iter().map(|a| (1, a)).collect(),
        cluster_id: Some(1),
        shard_count: is_storage.then_some(1),
        init_shard_li: is_storage.then(|| vec![0]),
        ..NodeRoleCfg::default()
      },
      dir_services: Default::default(),
    }
  }
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
  fn spawn(spec: &ClusterChildSpec) -> Self {
    let exe = env::current_exe().expect("current exe");
    let child = Command::new(exe)
      .args(["--exact", CHILD_TEST])
      .env(CHILD_ENV, spec.encode())
      .stdin(Stdio::null())
      .spawn()
      .expect("spawn ml10 cluster child");
    Self(Some(child))
  }

  fn stop_and_wait(&mut self, budget: Duration) -> ExitStatus {
    let Some(mut child) = self.0.take() else {
      panic!("child already reaped");
    };
    let pid = child.id();
    let rt = Runtime::new().expect("signal rt");
    rt.block_on(Box::pin(async {
      let _ = current_driver().proc_kill(pid, ProcSignal::Terminate);
    }));
    let deadline = Instant::now() + budget;
    loop {
      if let Some(status) = child.try_wait().expect("try_wait child") {
        return status;
      }
      if Instant::now() >= deadline {
        let _ = child.kill();
        return child.wait().expect("wait killed child");
      }
      thread::sleep(Duration::from_millis(50));
    }
  }
}

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(mut child) = self.0.take() {
      let _ = child.kill();
      let _ = child.wait();
    }
  }
}

fn wait_ok(label: &str, budget: Duration, mut check: impl FnMut() -> Result<(), String>) {
  let deadline = Instant::now() + budget;
  let mut last;
  loop {
    match check() {
      Ok(()) => return,
      Err(err) => last = err,
    }
    assert!(
      Instant::now() < deadline,
      "{label} failed within {budget:?}: {last}"
    );
    thread::sleep(Duration::from_millis(80));
  }
}

fn wait_health(addr: SocketAddr, want: &str, budget: Duration) {
  wait_ok(&format!("{addr}/healthz={want}"), budget, || {
    let body = wire::http_get(addr, "/healthz")?;
    if body.contains(want) {
      Ok(())
    } else {
      Err(format!("got {body:?}"))
    }
  });
}

#[test]
fn ml10_cluster_mail_child() {
  let Ok(raw) = env::var(CHILD_ENV) else {
    return;
  };
  let spec = ClusterChildSpec::parse(&raw);
  let res = ServerApp::default().with_config(spec.daemon_cfg()).run();
  res.unwrap_or_else(|err| panic!("ml10 cluster child exited with error: {err}"));
}

#[test]
fn ml10_two_node_stateless_dns_mail_gateway_e2e() {
  let root = unique_dir("gw");
  let _guard = DirGuard(root.clone());

  let conf1 = root.join("conf1");
  let data1 = root.join("data1");
  let uds1 = conf1.join("admin.sock");
  let admin1 = free_tcp_addr();
  let peer1 = free_peer_block();
  let dns1 = reserve_dns_port();
  let mail1 = free_tcp_port();
  let spec1 = ClusterChildSpec {
    node_id: 1,
    data_dir: Some(data1),
    conf_dir: conf1,
    admin_listen: admin1,
    admin_uds: Some(uds1.clone()),
    peer_listen: Some(peer1),
    kv_peer: None,
    obj_peer: None,
    consensus_peer: None,
  };
  write_service_conf(&spec1, dns1, mail1);
  let mut node1 = ChildGuard::spawn(&spec1);

  wait_health(admin1, "503", Duration::from_secs(90));
  wait_ok("admin1 uds", Duration::from_secs(60), || {
    if uds1.exists() {
      Ok(())
    } else {
      Err(String::from("admin.sock missing"))
    }
  });
  let init_resp =
    wire::send_uds_init(&uds1, "root", "ml10-secret", u64::MAX).expect("admin uds init");
  assert!(init_resp.ok, "node1 init failed: {}", init_resp.message);
  wait_health(admin1, "200", Duration::from_secs(60));

  let conf2 = root.join("conf2");
  let admin2 = free_tcp_addr();
  let dns2 = reserve_dns_port();
  let mail2 = free_tcp_port();
  let spec2 = ClusterChildSpec {
    node_id: 2,
    data_dir: None,
    conf_dir: conf2,
    admin_listen: admin2,
    admin_uds: None,
    peer_listen: None,
    kv_peer: Some(peer1),
    obj_peer: Some(peer_offset(peer1, 1)),
    consensus_peer: Some(peer_offset(peer1, 2)),
  };
  write_service_conf(&spec2, dns2, mail2);
  let mut node2 = ChildGuard::spawn(&spec2);

  wait_health(admin2, "200", Duration::from_secs(90));
  for (dns_port, mail_port, host) in [
    (dns1, mail1, "mx1.ml10-cluster.example"),
    (dns2, mail2, "mx2.ml10-cluster.example"),
  ] {
    wait_ok("dns probe", Duration::from_secs(60), || {
      wire::probe_dns_port(dns_port)
    });
    wait_ok("smtp ehlo probe", Duration::from_secs(60), || {
      let mut smtp = wire::SmtpProbe::connect(mail_port)?;
      let ehlo = smtp.ehlo("probe.example")?;
      smtp.quit()?;
      if ehlo.contains(host) {
        Ok(())
      } else {
        Err(format!("unexpected EHLO banner for {host}: {ehlo:?}"))
      }
    });
  }

  let st2 = node2.stop_and_wait(Duration::from_secs(60));
  assert!(st2.success(), "gateway node2 exit failed: {st2:?}");
  wait_ok("node1 still serves dns", Duration::from_secs(30), || {
    wire::probe_dns_port(dns1)
  });
  let st1 = node1.stop_and_wait(Duration::from_secs(60));
  assert!(st1.success(), "storage node1 exit failed: {st1:?}");
}
