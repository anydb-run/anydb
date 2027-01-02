#![recursion_limit = "256"]
//! ML10 Gate 2 live multi-process E2E verification for DNS, mail and admin UDS init.

#[path = "ml10_mail_e2e/child.rs"]
mod child;
#[path = "ml10_mail_e2e/inbound_465_harness.rs"]
mod inbound_465_harness;
#[path = "ml10_mail_e2e/inbound_and_465.rs"]
mod inbound_and_465;
#[path = "ml10_mail_e2e/submit_child.rs"]
mod submit_child;
#[path = "ml10_mail_e2e/submit_e2e.rs"]
mod submit_e2e;
#[path = "ml10_mail_e2e/submit_wire.rs"]
mod submit_wire;
#[path = "ml10_mail_e2e/wire.rs"]
mod wire;

use core::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  env::{self, VarError},
  fs,
  io::ErrorKind,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket},
  os::fd::OwnedFd,
  path::{Path, PathBuf},
  process::{self, Child, ExitStatus},
  rc::Rc,
  thread,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::AdminUdsResponse;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig as PgAnyDbConfig, EngineCtx, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::load_dir_cfg,
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    admin_uds::{
      AdminMailInitCfg, BootGate, ensure_startup_bootstrap, spawn_admin_uds_task,
      spawn_admin_uds_task_with_mail,
    },
    node::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_obj::boot_node_obj,
  },
  service::{PreloadedServices, service_engine_hub},
};
use anydb_tenant::TenantPlane;
use child::{
  ConfSeed, NodeChildSpec, ROLE_MODE_AUTO, ROLE_MODE_MAIL, ROLE_MODE_STORAGE, write_conf_dir,
};
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver},
  spawn_blocking,
  time::sleep,
};
use hio_exec::cold_pin;

/// Seeded PostgreSQL login, password and database of every SQL fixture node.
const PG_USER: &str = "anydb";
const PG_PASSWORD: &str = "secret";
const PG_DATABASE: &str = "postgres";
/// Submission port advertised by the mail fixture.
const MAIL_SUBMIT_PORT: u16 = 587;

/// Removes one test directory even when the owning test unwinds.
struct DirGuard(PathBuf);

impl Drop for DirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

static UDS_SEQ: AtomicU64 = AtomicU64::new(0);

fn short_uds_dir() -> (PathBuf, DirGuard) {
  let seq = UDS_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = PathBuf::from(format!("/tmp/adb-ml10-{}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create short ml10 uds dir");
  let guard = DirGuard(dir.clone());
  (dir, guard)
}

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ml10-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create ml10 dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind ephemeral tcp");
  listener.local_addr().expect("ephemeral tcp addr")
}

fn free_tcp_port() -> u16 {
  free_tcp_addr().port()
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..64 {
    let Ok(u0) = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)) else {
      continue;
    };
    let Ok(base) = u0.local_addr().map(|a| a.port()) else {
      continue;
    };
    if base < 65_000
      && UdpSocket::bind((Ipv4Addr::LOCALHOST, base + 1)).is_ok()
      && UdpSocket::bind((Ipv4Addr::LOCALHOST, base + 2)).is_ok()
    {
      return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports");
}

fn reserve_tcp_udp_port() -> u16 {
  for _ in 0..64 {
    let Ok(tcp) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)) else {
      continue;
    };
    let Ok(addr) = tcp.local_addr() else {
      continue;
    };
    if UdpSocket::bind((Ipv4Addr::LOCALHOST, addr.port())).is_ok() {
      return addr.port();
    }
  }
  panic!("no port is free on both TCP and UDP");
}

/// Probes whether the IPv6 wildcard address accepts a bind on `port`.
///
/// Privileged ports such as the submission port stay unavailable for unprivileged
/// test runners, so the fixture treats `PermissionDenied` and `AddrInUse` as
/// "not available" instead of aborting the run.
fn probe_ipv6_wildcard_port_free(port: u16) -> bool {
  match TcpListener::bind((Ipv6Addr::UNSPECIFIED, port)) {
    Ok(listener) => {
      drop(listener);
      true
    }
    Err(err) => match err.kind() {
      ErrorKind::PermissionDenied | ErrorKind::AddrInUse => false,
      _ => panic!("ipv6 wildcard port {port} probe failed unexpectedly: {err}"),
    },
  }
}

/// Child node process that is killed when the test unwinds.
struct NodeChild {
  child: Child,
  reaped: bool,
}

impl NodeChild {
  fn spawn(spec: &NodeChildSpec, inherited: Option<OwnedFd>) -> Self {
    Self {
      child: child::spawn_node_child(spec, inherited).unwrap_or_else(|err| panic!("{err}")),
      reaped: false,
    }
  }

  fn terminate_and_reap(&mut self, budget: Duration) -> ExitStatus {
    let pid = self.child.id();
    Runtime::new()
      .expect("signal runtime")
      .block_on(Box::pin(async {
        current_driver().proc_kill(pid, ProcSignal::Terminate)
      }))
      .unwrap_or_else(|err| panic!("SIGTERM child {pid}: {err}"));
    let deadline = Instant::now() + budget;
    loop {
      match self.child.try_wait() {
        Ok(Some(status)) => {
          self.reaped = true;
          return status;
        }
        Ok(None) => {}
        Err(err) => panic!("poll child {pid} exit: {err}"),
      }
      assert!(
        Instant::now() < deadline,
        "child {pid} did not exit within {budget:?}"
      );
      thread::sleep(Duration::from_millis(50));
    }
  }
}

impl Drop for NodeChild {
  fn drop(&mut self) {
    if !self.reaped {
      let _ = self.child.kill();
      let _ = self.child.wait();
    }
  }
}

fn wait_ok<F: Fn() -> Result<(), String>>(label: &str, budget: Duration, probe: F) {
  let deadline = Instant::now() + budget;
  let mut last;
  loop {
    match probe() {
      Ok(()) => return,
      Err(err) => last = err,
    }
    assert!(
      Instant::now() < deadline,
      "{label} never became ready: {last}"
    );
    thread::sleep(Duration::from_millis(120));
  }
}

fn wait_health_200(addr: SocketAddr, budget: Duration) -> String {
  let deadline = Instant::now() + budget;
  let mut last = String::from("admin endpoint never answered");
  loop {
    if let Ok(resp) = wire::http_get(addr, "/healthz") {
      if resp.contains("200") {
        return resp;
      }
      last = resp;
    }
    assert!(
      Instant::now() < deadline,
      "admin /healthz on {addr} never reached 200: {last}"
    );
    thread::sleep(Duration::from_millis(80));
  }
}

fn wait_socket(sock: &Path, budget: Duration) {
  let deadline = Instant::now() + budget;
  while !sock.exists() {
    assert!(
      Instant::now() < deadline,
      "admin uds {} never appeared",
      sock.display()
    );
    thread::sleep(Duration::from_millis(50));
  }
}

fn wait_pg_scalar(
  addr: SocketAddr,
  user: &str,
  password: &str,
  database: &str,
  sql: &str,
  budget: Duration,
) -> Option<String> {
  let deadline = Instant::now() + budget;
  let mut last;
  loop {
    match wire::PgConn::connect(addr, user, password, database) {
      Ok(mut conn) => match conn.scalar(sql) {
        Ok(row) => {
          let _ = conn.close();
          return row;
        }
        Err(err) => last = err,
      },
      Err(err) => last = err,
    }
    assert!(
      Instant::now() < deadline,
      "pg `{sql}` on {addr} never answered: {last}"
    );
    thread::sleep(Duration::from_millis(150));
  }
}

fn smtp_roundtrip(port: u16) -> Result<String, String> {
  let mut probe = wire::SmtpProbe::connect(port)?;
  let ehlo = probe.ehlo("client.ml10.example")?;
  probe.quit()?;
  Ok(ehlo)
}

fn smtp_starttls(port: u16, sni: &str) -> Result<(), String> {
  let mut probe = wire::SmtpProbe::connect(port)?;
  let ehlo = probe.ehlo("client.ml10.example")?;
  if !ehlo.contains("STARTTLS") {
    return Err(format!("smtp EHLO did not advertise STARTTLS: `{ehlo}`"));
  }
  probe.starttls(sni)
}

/// Child entry point: only the parent tests drive it through [`child::CHILD_ENV`].
#[test]
fn ml10_mail_node_child() {
  match env::var(child::CHILD_ENV) {
    Ok(raw) => {
      assert!(
        !raw.trim().is_empty(),
        "{} must carry a non-empty child spec",
        child::CHILD_ENV
      );
      let field_li: Vec<&str> = raw.split('|').collect();
      assert_eq!(
        field_li.len(),
        9,
        "{} must carry 9 encoded fields",
        child::CHILD_ENV
      );
      child::run_node_child(&raw);
    }
    Err(err) => {
      assert_eq!(
        err,
        VarError::NotPresent,
        "{} must be unset or valid UTF-8",
        child::CHILD_ENV
      );
    }
  }
}

#[test]
fn ml10_multi_process_init_dns_and_mail_e2e() {
  let root = unique_dir("up");
  let _guard = DirGuard(root.clone());
  let (uds_dir, _uds_guard) = short_uds_dir();
  let conf_dir = root.join("conf");
  let data_dir = root.join("data");
  let admin_uds = uds_dir.join("a1.sock");
  let admin_listen = free_tcp_addr();
  let peer_listen = free_peer_block();
  let pg_listen = free_tcp_addr();
  let dns_port = reserve_tcp_udp_port();
  let mail_inbound_port = free_tcp_port();
  let has_submit_587 = probe_ipv6_wildcard_port_free(MAIL_SUBMIT_PORT);
  let mail_port_li = if has_submit_587 {
    vec![mail_inbound_port, MAIL_SUBMIT_PORT]
  } else {
    vec![mail_inbound_port]
  };
  let seed = ConfSeed {
    node_id: 7,
    data_dir: data_dir.clone(),
    admin_listen,
    admin_uds: admin_uds.clone(),
    peer_listen,
    pg_plain_listen: Some(pg_listen),
    dns_port: Some(dns_port),
    mail_port_li,
  };
  write_conf_dir(&conf_dir, &seed).unwrap_or_else(|err| panic!("{err}"));

  // The fixture directory holds real NestedText documents read through the daemon loaders.
  let dir_cfg = load_dir_cfg(&conf_dir).expect("node.nt must parse");
  assert_eq!(dir_cfg.node.node_id.as_deref(), Some("7"));
  assert!(dir_cfg.has_dns && dir_cfg.has_mail);
  assert!(dir_cfg.pg.is_some() && dir_cfg.obj.is_some());

  // `build_cfg_from_dir` needs clap `ArgMatches`, which this verification crate cannot
  // build, so the same `.nt` files are also loaded through the service preloader.
  let preloaded = PreloadedServices::load(&conf_dir, true, true).expect("preload dns and mail");
  assert!(preloaded.has_any);
  assert!(
    preloaded.local_send_enabled,
    "mail/ip.nt must enable local outbound mail"
  );
  fs::remove_file(conf_dir.join("mail").join("ip.nt")).expect("remove mail/ip.nt");
  let preloaded_no_local =
    PreloadedServices::load(&conf_dir, true, true).expect("preload without mail/ip.nt");
  assert!(!preloaded_no_local.local_send_enabled);
  fs::write(conf_dir.join("mail").join("ip.nt"), "prefer_v6: true\n").expect("restore mail/ip.nt");

  let hub = service_engine_hub();
  let engine_mask = hub.engine_mask();
  assert!(hub.is_registered(EngineId::DNS) && engine_mask.contains(EngineId::DNS));
  assert!(hub.is_registered(EngineId::MAIL) && engine_mask.contains(EngineId::MAIL));
  assert!(!hub.is_registered(EngineId::PG));

  let spec = NodeChildSpec {
    node_id: 7,
    data_dir,
    conf_dir: conf_dir.clone(),
    admin_listen,
    admin_uds: Some(admin_uds.clone()),
    peer_listen,
    pg_listen: Some(pg_listen),
    role_mode: ROLE_MODE_AUTO,
    adopt_fd3: false,
  };
  let mut node = NodeChild::spawn(&spec, None);

  // `/healthz` must stay uninitialized until the admin UDS init completes.
  let health_before = wire::http_get_until(admin_listen, "/healthz", Duration::from_secs(90))
    .unwrap_or_else(|err| panic!("admin /healthz: {err}"));
  assert!(
    health_before.contains("503") && health_before.contains("uninitialized"),
    "expected 503 uninitialized before init, got: {health_before}"
  );

  wait_socket(&admin_uds, Duration::from_secs(60));
  let init_resp = wire::send_uds_init(&admin_uds, PG_USER, PG_PASSWORD, u64::MAX)
    .unwrap_or_else(|err| panic!("admin uds init: {err}"));
  assert!(init_resp.ok, "admin uds init failed: {}", init_resp.message);
  let health_after = wait_health_200(admin_listen, Duration::from_secs(60));
  assert!(health_after.contains("200") && health_after.contains("ok"));

  let dup_resp = wire::send_uds_init(&admin_uds, "other-root", "other-pass", u64::MAX)
    .unwrap_or_else(|err| panic!("duplicate admin uds init: {err}"));
  assert!(!dup_resp.ok, "duplicate init must be rejected");
  assert!(
    dup_resp.message.contains("bootstrap_completed"),
    "unexpected duplicate init message: {}",
    dup_resp.message
  );

  // Authoritative DNS answers the same wire query over UDP and TCP.
  wait_ok("authoritative dns port", Duration::from_secs(60), || {
    wire::probe_dns_port(dns_port)
  });

  // Both SMTP listeners greet, advertise EHLO and close on QUIT. The submission port
  // is only asserted when the fixture could bind it.
  wait_ok("smtp inbound listener", Duration::from_secs(60), || {
    smtp_roundtrip(mail_inbound_port).map(|_| ())
  });
  smtp_starttls(mail_inbound_port, "anydb.local").unwrap_or_else(|err| panic!("{err}"));
  if has_submit_587 {
    wait_ok("smtp submission listener", Duration::from_secs(60), || {
      smtp_roundtrip(MAIL_SUBMIT_PORT).map(|_| ())
    });
    let submit_ehlo = smtp_roundtrip(MAIL_SUBMIT_PORT).unwrap_or_else(|err| panic!("{err}"));
    assert!(
      submit_ehlo.contains("STARTTLS"),
      "submission 587 must advertise STARTTLS: {submit_ehlo}"
    );
  }

  // A second child keeps the seeded default catalog, so a real SCRAM client verifies SQL readiness.
  let conf_sql = root.join("conf-sql");
  let data_sql = root.join("data-sql");
  let admin_sql = free_tcp_addr();
  let peer_sql = free_peer_block();
  let pg_sql = free_tcp_addr();
  let seed_sql = ConfSeed {
    node_id: 8,
    data_dir: data_sql.clone(),
    admin_listen: admin_sql,
    admin_uds: uds_dir.join("a2.sock"),
    peer_listen: peer_sql,
    pg_plain_listen: Some(pg_sql),
    dns_port: None,
    mail_port_li: Vec::new(),
  };
  write_conf_dir(&conf_sql, &seed_sql).unwrap_or_else(|err| panic!("{err}"));
  let spec_sql = NodeChildSpec {
    node_id: 8,
    data_dir: data_sql,
    conf_dir: conf_sql,
    admin_listen: admin_sql,
    admin_uds: None,
    peer_listen: peer_sql,
    pg_listen: Some(pg_sql),
    role_mode: ROLE_MODE_AUTO,
    adopt_fd3: false,
  };
  let mut node_sql = NodeChild::spawn(&spec_sql, None);
  wait_health_200(admin_sql, Duration::from_secs(90));
  let sql_row = wait_pg_scalar(
    pg_sql,
    PG_USER,
    PG_PASSWORD,
    PG_DATABASE,
    "SELECT 1",
    Duration::from_secs(60),
  );
  assert_eq!(
    sql_row.as_deref(),
    Some("1"),
    "SCRAM-SHA-256 client must read `SELECT 1` from the live SQL listener"
  );

  let status = node.terminate_and_reap(Duration::from_secs(60));
  assert!(
    status.success(),
    "init/dns/mail node must exit cleanly: {status:?}"
  );
  let status = node_sql.terminate_and_reap(Duration::from_secs(60));
  assert!(status.success(), "sql node must exit cleanly: {status:?}");
}

#[test]
fn ml10_systemd_listen_fds_mail_adoption() {
  let root = unique_dir("fds");
  let _guard = DirGuard(root.clone());
  let (uds_dir, _uds_guard) = short_uds_dir();
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind fixture listener");
  let port = listener.local_addr().expect("fixture listener addr").port();
  let conf_dir = root.join("conf");
  let data_dir = root.join("data");
  let admin_uds = uds_dir.join("a1.sock");
  let admin_listen = free_tcp_addr();
  let peer_listen = free_peer_block();
  let seed = ConfSeed {
    node_id: 11,
    data_dir: data_dir.clone(),
    admin_listen,
    admin_uds: admin_uds.clone(),
    peer_listen,
    pg_plain_listen: None,
    dns_port: None,
    mail_port_li: vec![port],
  };
  write_conf_dir(&conf_dir, &seed).unwrap_or_else(|err| panic!("{err}"));
  let dir_cfg = load_dir_cfg(&conf_dir).expect("node.nt must parse");
  assert!(!dir_cfg.has_dns && dir_cfg.has_mail);

  let spec = NodeChildSpec {
    node_id: 11,
    data_dir,
    conf_dir,
    admin_listen,
    admin_uds: Some(admin_uds.clone()),
    peer_listen,
    pg_listen: None,
    role_mode: ROLE_MODE_MAIL,
    adopt_fd3: true,
  };
  // The pre-bound socket reaches the child on fd 0 and is republished as LISTEN_FDS fd 3.
  let inherited: OwnedFd = listener.try_clone().expect("clone fixture listener").into();
  let mut node = NodeChild::spawn(&spec, Some(inherited));
  wait_socket(&admin_uds, Duration::from_secs(60));
  let init_resp = wire::send_uds_init(&admin_uds, PG_USER, PG_PASSWORD, u64::MAX)
    .unwrap_or_else(|err| panic!("admin uds init: {err}"));
  assert!(init_resp.ok, "admin uds init failed: {}", init_resp.message);

  wait_ok("adopted smtp listener", Duration::from_secs(120), || {
    smtp_roundtrip(port).map(|_| ())
  });
  let ehlo = smtp_roundtrip(port).unwrap_or_else(|err| panic!("{err}"));
  assert!(
    ehlo.contains("250-mx1.ml10.example") && ehlo.contains("STARTTLS"),
    "adopted listener must answer EHLO with STARTTLS: {ehlo}"
  );
  smtp_starttls(port, "anydb.local").unwrap_or_else(|err| panic!("{err}"));
  let status = node.terminate_and_reap(Duration::from_secs(60));
  assert!(
    status.success(),
    "adopted mail node must exit cleanly: {status:?}"
  );
}

/// Polls for the admin UDS socket without blocking the runtime that serves it.
async fn wait_socket_async(sock: &Path, budget: Duration) {
  let deadline = Instant::now() + budget;
  while !sock.exists() {
    assert!(
      Instant::now() < deadline,
      "admin uds {} never appeared",
      sock.display()
    );
    sleep(Duration::from_millis(50)).await;
  }
}

/// Runs one blocking admin UDS init probe off the runtime that serves the socket.
async fn uds_init_off_runtime(
  sock: PathBuf,
  password: &'static str,
) -> Result<AdminUdsResponse, String> {
  spawn_blocking(move || wire::send_uds_init(&sock, "root", password, u64::MAX))
    .await
    .map_err(|err| format!("admin uds probe join: {err}"))?
}

#[test]
fn ml10_admin_uds_post_init_retry_repairs_missing_root_base() {
  let root = unique_dir("retry");
  let _guard = DirGuard(root.clone());
  let (uds_dir, _uds_guard) = short_uds_dir();
  let conf_dir = root.join("conf");
  let data_dir = root.join("data");
  let admin_uds1 = uds_dir.join("a1.sock");
  let admin_uds2 = uds_dir.join("a2.sock");
  let admin_listen = free_tcp_addr();
  let peer_listen = free_peer_block();
  let seed = ConfSeed {
    node_id: 21,
    data_dir: data_dir.clone(),
    admin_listen,
    admin_uds: admin_uds1.clone(),
    peer_listen,
    pg_plain_listen: None,
    dns_port: None,
    mail_port_li: Vec::new(),
  };
  write_conf_dir(&conf_dir, &seed).unwrap_or_else(|err| panic!("{err}"));
  let spec = NodeChildSpec {
    node_id: 21,
    data_dir,
    conf_dir,
    admin_listen,
    admin_uds: Some(admin_uds1.clone()),
    peer_listen,
    pg_listen: None,
    role_mode: ROLE_MODE_STORAGE,
    adopt_fd3: false,
  };
  let cfg = spec.daemon_cfg();
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])
    .expect("storage fixture roles must validate");

  thread::Builder::new()
    .name(String::from("ml10_admin_uds_retry"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      Runtime::new()
        .map_err(|err| format!("retry runtime: {err}"))?
        .block_on(cold_pin(|| async {
          let stop = Shutdown::new();
          let (obj_opt, obj_handle_li) = cold_pin(|| boot_node_obj(&cfg, roles, 0, &stop))
            .await
            .map_err(|err| format!("boot node obj: {err}"))?;
          let obj =
            obj_opt.ok_or_else(|| String::from("storage fixture needs a local obj store"))?;
          let mesh = KvNodeMesh::new(1, 1);
          if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
            let _ = mesh.plan_cache_budget_for_dir(dir);
          }
          // The local witness listener must already be bound on `peer_listen + 2` when the
          // KV boot plan dials it.
          let witness_handle = cold_pin(|| {
            boot_node_witness_with_relay_and_cluster_identity(
              &cfg,
              roles,
              WitnessBootOpts {
                node_id: 21,
                core_idx: 0,
                relay: Some(mesh.witness().clone()),
                cluster_identity: obj.stable_cluster_identity(),
              },
              &stop,
            )
          })
          .await
          .map_err(|err| format!("boot node witness: {err}"))?;
          let (kv_opt, kv_handle_li) = cold_pin(|| {
            boot_node_kv_with_mesh(
              &cfg,
              roles,
              NodeKvBootOpts {
                node_id: 21,
                core_idx: 0,
                obj: Some(obj.clone()),
                mesh: Some(mesh),
              },
              &stop,
            )
          })
          .await
          .map_err(|err| format!("boot node kv: {err}"))?;
          let kv =
            kv_opt.ok_or_else(|| String::from("storage fixture needs a local kv backend"))?;
          let pg_cfg = PgAnyDbConfig {
            shared: SharedEngineCfg {
              data_dir: cfg.engine.shared.data_dir.clone(),
              node_id: cfg.engine.shared.node_id,
              worker_core_cnt: cfg.engine.shared.worker_core_cnt,
              usage_flush_interval_ms: cfg.engine.shared.usage_flush_interval_ms,
              ..SharedEngineCfg::default()
            },
            ..PgAnyDbConfig::default()
          };
          let plane =
            Rc::new(TenantPlane::new(kv.clone()).map_err(|err| format!("tenant plane: {err}"))?);
          let engine = Rc::new(
            EngineCtx::from_backend_with_plane(kv, plane, &pg_cfg)
              .map_err(|err| format!("engine ctx: {err}"))?,
          );
          let boot_ready = ensure_startup_bootstrap(engine.tenant_plane())
            .await
            .map_err(|err| format!("bootstrap check: {err}"))?;
          assert!(!boot_ready, "fresh cluster must start uninitialized");

          // Phase 1: a plain admin UDS task initializes the cluster without any mail post-init.
          let gate1 = BootGate::new(boot_ready);
          let stop1 = Shutdown::new();
          cold_pin(|| {
            spawn_admin_uds_task(
              Rc::clone(engine.tenant_plane()),
              admin_uds1.clone(),
              None,
              gate1.clone(),
              &stop1,
            )
          })
          .await
          .map_err(|err| format!("spawn admin uds task: {err}"))?;
          wait_socket_async(&admin_uds1, Duration::from_secs(30)).await;
          let init1 = uds_init_off_runtime(admin_uds1.clone(), "retry-pass-1").await?;
          assert!(init1.ok, "first init failed: {}", init1.message);
          assert!(gate1.is_ready(), "first init must mark the boot gate ready");
          let second1 = uds_init_off_runtime(admin_uds1.clone(), "retry-pass-2").await?;
          assert!(!second1.ok, "second init must be rejected");
          assert!(
            second1
              .message
              .contains("cluster already initialized (bootstrap_completed)"),
            "unexpected message without a mail post-init hook: {}",
            second1.message
          );
          stop1.trigger();
          let deadline = Instant::now() + Duration::from_secs(15);
          while admin_uds1.exists() {
            assert!(
              Instant::now() < deadline,
              "first admin uds listener never released {}",
              admin_uds1.display()
            );
            sleep(Duration::from_millis(50)).await;
          }

          // Phase 2: restart the admin UDS task with the mail post-init hook enabled.
          let gate2 = BootGate::new(false);
          let stop2 = Shutdown::new();
          cold_pin(|| {
            spawn_admin_uds_task_with_mail(
              Rc::clone(engine.tenant_plane()),
              admin_uds2.clone(),
              None,
              gate2.clone(),
              &stop2,
              AdminMailInitCfg {
                mail_enabled: true,
                obj: Some(obj),
                root_base: Some(String::from("retry-base.example")),
              },
            )
          })
          .await
          .map_err(|err| format!("spawn admin uds mail task: {err}"))?;
          wait_socket_async(&admin_uds2, Duration::from_secs(30)).await;
          let repaired = uds_init_off_runtime(admin_uds2.clone(), "retry-pass-3").await?;
          assert!(
            repaired.ok,
            "retry init must repair the missing root base: {}",
            repaired.message
          );
          assert!(
            repaired
              .message
              .contains("completed pending root mail base initialization"),
            "unexpected repair message: {}",
            repaired.message
          );
          assert!(
            gate2.is_ready(),
            "repair init must mark the boot gate ready"
          );
          let settled = uds_init_off_runtime(admin_uds2.clone(), "retry-pass-4").await?;
          assert!(!settled.ok, "settled cluster must reject another init");
          assert!(
            settled.message.contains("bootstrap_completed"),
            "unexpected settled message: {}",
            settled.message
          );

          stop2.trigger();
          stop.trigger();
          for handle in obj_handle_li
            .into_iter()
            .chain(kv_handle_li)
            .chain(witness_handle)
          {
            let _ = handle.await;
          }
          Ok::<(), String>(())
        }))
    })
    .expect("spawn ml10 retry thread")
    .join()
    .expect("ml10 retry thread panicked")
    .unwrap_or_else(|err| panic!("{err}"));
}
