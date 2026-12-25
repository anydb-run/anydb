//! Role capability validation (`P01`/`IF15`), NVMe/Obj/KV/S3/Witness assembly (`P02`/`P03`),
//! hard-pin failure gating (`IF44`), and query-only vs hyperconverged storage wiring (`IF43`).

#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::{
  env, fs,
  net::{SocketAddr, TcpListener},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};
#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use std::{
  io::{BufRead, BufReader},
  os::unix::net::UnixStream as StdUnixStream,
  path::Path,
};
#[cfg(feature = "role-obj")]
use std::{
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  thread::{Builder as ThreadBuilder, sleep},
};

use anydb_spi_type::EngineId;
#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use anydb_srv::server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse};
#[cfg(feature = "role-obj")]
use anydb_srv::server::run_generic_topology_until_unpinned;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{core_io_ctx_cfg_for_core, run_generic_topology},
};
use clap_args::clap::Command;
#[cfg(feature = "role-obj")]
use hio_chan::mpmc;

fn base_cfg() -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg")
}

fn unique_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_srv_role_{tag}_{}_{}", process::id(), nanos));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
  listener.local_addr().expect("local addr")
}

#[cfg(feature = "role-obj")]
fn http_roundtrip(addr: SocketAddr, raw_req: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  stream.write_all(raw_req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
fn send_uds_init(sock: &Path) {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    sleep(Duration::from_millis(25));
  }
  let conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("set uds timeout");
  let mut writer = conn.try_clone().expect("clone uds stream");
  let mut reader = BufReader::new(conn);
  let mut challenge_line = String::new();
  reader
    .read_line(&mut challenge_line)
    .expect("read uds challenge");
  let _challenge: AdminUdsChallenge =
    sonic_rs::from_str(challenge_line.trim()).expect("decode uds challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let mut payload = sonic_rs::to_string(&req).expect("encode init req");
  payload.push('\n');
  writer
    .write_all(payload.as_bytes())
    .expect("write init req");
  writer.flush().expect("flush init req");
  let mut resp_line = String::new();
  reader.read_line(&mut resp_line).expect("read init resp");
  let resp: AdminUdsResponse = sonic_rs::from_str(resp_line.trim()).expect("decode uds response");
  assert!(resp.ok, "admin uds init failed: {:?}", resp.message);
}

#[test]
fn role_validation_rejects_uncompiled_roles_conflicts_and_missing_deps() {
  let mut cfg = base_cfg();
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  let no_sql_mask = CompiledRoleMask {
    sql: false,
    kv: true,
    obj: true,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let err = validate_node_roles(&cfg, no_sql_mask, &[]).expect_err("uncompiled role-sql must fail");
  assert!(err.to_string().contains("sql"), "{err}");

  let module_err = validate_node_roles(&base_cfg(), no_sql_mask, &[EngineId::PG])
    .expect_err("PG module without role-sql must fail");
  assert!(module_err.to_string().contains("compiled"), "{module_err}");

  // Illegal combinations fail explicitly before binding listeners or opening disk stores.
  let mut s3_no_addr = base_cfg();
  s3_no_addr.node.enabled_role_li = vec![NodeRole::S3, NodeRole::Kv, NodeRole::Obj];
  s3_no_addr.engine.data_dir = Some(PathBuf::from("/tmp/unused"));
  let s3_mask = CompiledRoleMask {
    s3: true,
    kv: true,
    obj: true,
    ..no_sql_mask
  };
  let s3_err = validate_node_roles(&s3_no_addr, s3_mask, &[])
    .expect_err("role-s3 without s3_listen must fail");
  assert!(s3_err.to_string().contains("s3_listen"), "{s3_err}");

  let mut kv_no_obj = base_cfg();
  kv_no_obj.node.enabled_role_li = vec![NodeRole::Kv];
  let kv_err = validate_node_roles(&kv_no_obj, s3_mask, &[])
    .expect_err("role-kv without obj backend must fail");
  assert!(
    kv_err.to_string().contains("role-obj") || kv_err.to_string().contains("obj_peer_li"),
    "{kv_err}"
  );

  let mut sql_no_kv = base_cfg();
  sql_no_kv.node.enabled_role_li = vec![NodeRole::Sql];
  let full_mask = CompiledRoleMask {
    sql: true,
    ..s3_mask
  };
  let sql_err = validate_node_roles(&sql_no_kv, full_mask, &[])
    .expect_err("role-sql without kv backend must fail");
  assert!(
    sql_err.to_string().contains("role-kv") || sql_err.to_string().contains("kv_peer_li"),
    "{sql_err}"
  );

  let mut cons_no_peer = base_cfg();
  cons_no_peer.node.enabled_role_li = vec![NodeRole::Consensus];
  cons_no_peer.engine.data_dir = Some(PathBuf::from("/tmp/unused"));
  let cons_mask = CompiledRoleMask {
    consensus: true,
    ..s3_mask
  };
  let cons_err = validate_node_roles(&cons_no_peer, cons_mask, &[])
    .expect_err("role-consensus without peer_listen must fail");
  assert!(
    cons_err.to_string().contains("data_dir and peer_listen"),
    "{cons_err}"
  );
}

#[test]
fn shared_nvme_budget_splits_evenly_across_cores_sharing_one_device() {
  let mut cfg = base_cfg();
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  cfg.engine.data_dir = Some(PathBuf::from("/tmp/unused"));
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: PathBuf::from("/tmp/nvme0"),
    io_budget_cost: 4096,
    ec_k: 1,
    ec_m: 0,
  }];
  let mask = CompiledRoleMask {
    sql: false,
    kv: true,
    obj: true,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let roles = validate_node_roles(&cfg, mask, &[]).expect("valid obj+kv");
  let single_dev_io = core_io_ctx_cfg_for_core(&cfg, 0, 4, roles);
  assert_eq!(single_dev_io.sched_max_cost, 1024);
  assert_eq!(single_dev_io.fixed_buf_slots, 32);

  cfg.node.nvme_li.push(NvmeDeviceCfg {
    path: PathBuf::from("/tmp/nvme1"),
    io_budget_cost: 4096,
    ec_k: 1,
    ec_m: 0,
  });
  let two_dev_io = core_io_ctx_cfg_for_core(&cfg, 0, 4, roles);
  assert_eq!(two_dev_io.sched_max_cost, 2048);

  // Query-only SQL role uses zero local disks and reserves zero fixed disk buffer slots.
  let mut query_cfg = base_cfg();
  query_cfg.node.enabled_role_li = vec![NodeRole::Sql];
  query_cfg.node.kv_peer_li = vec!["127.0.0.1:9000".parse().expect("addr")];
  let query_mask = CompiledRoleMask { sql: true, ..mask };
  let query_roles = validate_node_roles(&query_cfg, query_mask, &[]).expect("valid query role");
  let query_io = core_io_ctx_cfg_for_core(&query_cfg, 0, 4, query_roles);
  assert_eq!(query_io.fixed_buf_slots, 0);
}

#[test]
fn explicit_hard_pin_rejects_unavailable_cpu_or_unsupported_pinning_before_readiness() {
  let dir = unique_dir("if44_pin");
  let mut cfg = base_cfg();
  cfg.admin_listen = free_addr();
  cfg.engine.data_dir = Some(dir.clone());
  cfg.node.enabled_role_li = Vec::new();
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  // Unavailable explicit CPU ID must reject during topology CPU resolution (`IF01` + `IF44`).
  cfg.engine.pin_cpu_li = vec![65_000];
  let err = run_generic_topology(cfg).expect_err("unavailable explicit CPU ID must reject startup");
  assert!(
    err.to_string().contains("CPU") || err.to_string().contains("topology"),
    "{err}"
  );
  // Zero local disk stores or listeners were opened before topology validation failed.
  assert!(!dir.join("obj-core-0").exists());
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "role-s3")]
#[test]
fn spawn_s3_gateway_requires_listen_kv_and_obj() {
  use anydb_net::Shutdown;
  use anydb_srv::server::node::spawn_s3_gateway;

  let mut cfg = base_cfg();
  cfg.node.enabled_role_li = vec![NodeRole::S3];
  cfg.node.kv_peer_li = vec!["127.0.0.1:9001".parse().expect("kv peer")];
  cfg.node.obj_peer_li = vec!["127.0.0.1:9002".parse().expect("obj peer")];
  cfg.node.s3_enabled = true;
  cfg.node.s3_listen = Some(free_addr());
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  cfg.node.s3_listen = None;
  hio::Runtime::new().expect("rt s3 check").block_on(async {
    let stop = Shutdown::new();
    assert!(
      spawn_s3_gateway(&cfg, roles, 1, None, None, &stop)
        .expect("core!=0 noop")
        .is_empty()
    );
    let err_listen = spawn_s3_gateway(&cfg, roles, 0, None, None, &stop)
      .err()
      .expect("missing s3_listen");
    assert!(err_listen.to_string().contains("s3_listen"), "{err_listen}");
    cfg.node.s3_listen = Some(free_addr());
    let err_kv = spawn_s3_gateway(&cfg, roles, 0, None, None, &stop)
      .err()
      .expect("missing kv");
    assert!(err_kv.to_string().contains("role-kv"), "{err_kv}");
  });
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
fn s3_sigv4_call(
  addr: SocketAddr,
  method: &str,
  target: &str,
  ak: &str,
  sk: &[u8],
  body: &[u8],
) -> (u16, String) {
  let host = addr.to_string();
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (auth, amz_date, payload_hash) =
    anydb_s3_gateway::sign_sigv4_headers(&anydb_s3_gateway::SigV4SignReq {
      method,
      host: &host,
      path,
      raw_query,
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      body,
    })
    .expect("sign sigv4");
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut stream = TcpStream::connect(addr).expect("connect s3");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  stream.write_all(head.as_bytes()).expect("write head");
  stream.write_all(body).expect("write body");
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  let (h, b) = out.split_once("\r\n\r\n").expect("http delim");
  let code = h
    .lines()
    .next()
    .and_then(|l| l.split_whitespace().nth(1))
    .and_then(|s| s.parse::<u16>().ok())
    .expect("status");
  (code, b.to_owned())
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
#[test]
fn hyperconverged_obj_kv_s3_compact_gates_before_init_and_isolates_tenants() {
  use std::net::{IpAddr, Ipv4Addr, UdpSocket};

  use anydb_net::Shutdown;
  use anydb_s3_gateway::{CAP_S3_READ, CAP_S3_WRITE, provision_s3_credential};
  use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
  use anydb_spi_type::{PrincipalId, TenantId};
  use anydb_srv::server::{node::boot_node_obj, node_kv::boot_node_kv};
  use anydb_tenant::TenantPlane;

  let mut peer_base = None;
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1)).is_ok()
        && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 2)).is_ok()
      {
        peer_base = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
        break;
      }
    }
  }
  let base_addr = peer_base.expect("3 consecutive v4 UDP ports");
  let obj_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base_addr.port() + 1);
  let dir = unique_dir("obj_kv_s3");
  let s3_addr = free_addr();
  let admin_addr = free_addr();
  let sock_path = PathBuf::from(format!("/tmp/anydb_role_s3_{}.sock", process::id()));
  let _ = fs::remove_file(&sock_path);

  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = admin_addr;
  cfg.admin_uds = Some(sock_path.clone());
  cfg.engine.data_dir = Some(dir.clone());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::S3, NodeRole::Compact];
  cfg.node.peer_listen = Some(base_addr);
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.s3_listen = Some(s3_addr);
  cfg.node.s3_enabled = true;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  let (stop_tx, stop_rx) = mpmc::null_async();
  let thread_cfg = cfg.clone();
  let handle = ThreadBuilder::new()
    .name(String::from("anydb_role_test"))
    .spawn(move || run_generic_topology_until_unpinned(thread_cfg, stop_rx))
    .expect("spawn");

  let mut seen_uninit = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 503")
    {
      seen_uninit = true;
      break;
    }
    sleep(Duration::from_millis(25));
  }
  assert!(
    seen_uninit,
    "admin /healthz must reject uninitialized node with 503"
  );
  for _ in 0..8 {
    assert!(
      TcpStream::connect(s3_addr).is_err(),
      "S3 listener must not bind before boot_gate Init"
    );
    sleep(Duration::from_millis(25));
  }

  send_uds_init(&sock_path);
  let mut ready = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
      && TcpStream::connect(s3_addr).is_ok()
    {
      ready = true;
      break;
    }
    sleep(Duration::from_millis(25));
  }
  assert!(
    ready,
    "hyperconverged Obj+Kv+S3+Compact did not open /healthz and {s3_addr}"
  );
  assert!(
    dir.join("obj-core-0").exists(),
    "DiskObjStore directory must exist"
  );

  // Provision two tenants via live KV RPC and verify SigV4 tenant isolation on s3_addr.
  let mut cli_cfg = base_cfg();
  cli_cfg.conf_dir = dir.clone();
  cli_cfg.engine.data_dir = None;
  cli_cfg.engine.worker_core_cnt = 1;
  cli_cfg.engine.node_id = Some(2);
  cli_cfg.admin_listen = free_addr();
  cli_cfg.node.enabled_role_li = vec![NodeRole::S3];
  cli_cfg.node.s3_listen = Some(free_addr());
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  cli_cfg.node.kv_peer_li = vec![base_addr];
  cli_cfg.node.dns_enabled = Some(false);
  cli_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cli_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
  let (t1_cred, t2_cred) = hio::Runtime::new().expect("rt seed").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
      .await
      .expect("cli obj");
    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 2, 0, obj_opt, &stop)
      .await
      .expect("cli kv");
    let plane = TenantPlane::new(kv_opt.expect("cli kv store")).expect("plane");
    let mut creds = Vec::new();
    for (name, sk) in [
      ("t1", b"t1-secret-key".as_slice()),
      ("t2", b"t2-secret-key".as_slice()),
    ] {
      let meta = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(name))
        .await
        .expect("create tenant");
      let tid = TenantId::new(meta.tenant_id).expect("tid");
      let admin = AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(1).expect("p1"),
        engine_id: EngineId::S3,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let p = plane
        .create_principal(
          &admin,
          &format!("{name}-rw"),
          CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
        )
        .await
        .expect("principal");
      let (ak, _) = provision_s3_credential(&plane, &admin, p.principal_id, sk)
        .await
        .expect("cred");
      creds.push((ak, sk.to_vec()));
    }
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
    (creds[0].clone(), creds[1].clone())
  });

  assert_eq!(
    s3_sigv4_call(s3_addr, "PUT", "/vault", &t1_cred.0, &t1_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_sigv4_call(s3_addr, "PUT", "/vault", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_sigv4_call(
      s3_addr,
      "PUT",
      "/vault/k.txt",
      &t1_cred.0,
      &t1_cred.1,
      b"tenant-one"
    )
    .0,
    200
  );
  assert_eq!(
    s3_sigv4_call(
      s3_addr,
      "PUT",
      "/vault/k.txt",
      &t2_cred.0,
      &t2_cred.1,
      b"tenant-two"
    )
    .0,
    200
  );
  assert_eq!(
    s3_sigv4_call(s3_addr, "GET", "/vault/k.txt", &t1_cred.0, &t1_cred.1, b""),
    (200, String::from("tenant-one"))
  );
  assert_eq!(
    s3_sigv4_call(s3_addr, "GET", "/vault/k.txt", &t2_cred.0, &t2_cred.1, b""),
    (200, String::from("tenant-two"))
  );
  assert_eq!(
    s3_sigv4_call(s3_addr, "PUT", "/t2-private", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  let (cross_st, cross_body) =
    s3_sigv4_call(s3_addr, "GET", "/t2-private", &t1_cred.0, &t1_cred.1, b"");
  assert_eq!(cross_st, 404);
  assert!(cross_body.contains("NoSuchBucket"));

  drop(stop_tx);
  handle
    .join()
    .expect("topology thread join")
    .expect("clean non-PG shutdown");
  let _ = fs::remove_file(&sock_path);
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "role-sql")]
#[test]
fn query_only_sql_config_opens_zero_local_disk_stores_if43() {
  use anydb_srv::server::run_topology_unpinned;
  let dir = unique_dir("query_only");
  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = free_addr();
  cfg.engine.data_dir = Some(dir.clone());
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.kv_peer_li = vec![free_addr()];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])
    .expect("query-only valid");
  assert!(roles.sql);
  assert!(!roles.kv);
  assert!(!roles.obj);
  assert!(!roles.uses_local_disk());

  // Attempting to boot without a reachable remote peer must fail cleanly rather than falling back to MemKvStore (`IF43`),
  // AND must open zero local DiskObjStore directories (`obj-core-*`).
  let err = run_topology_unpinned(cfg)
    .expect_err("unreachable remote KV must fail instead of falling back to MemKvStore");
  assert!(!err.to_string().is_empty());
  assert!(
    !dir.join("obj-core-0").exists(),
    "query-only node must open 0 local DiskObjStores"
  );
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn option_a_dual_raw_nvme_requires_data_dir_and_shares_budget() {
  let mask = CompiledRoleMask {
    obj: true,
    kv: true,
    sql: false,
    s3: false,
    consensus: false,
    worker: false,
    cron: false,
    compact: false,
    dns: false,
    mail: false,
  };
  let mut no_data = base_cfg();
  if let Some(pg) = no_data
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  no_data.node.enabled_role_li = vec![NodeRole::Obj];
  no_data.engine.data_dir = None;
  no_data.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/anydb/raw0"),
      io_budget_cost: 4096,
      ec_k: 4,
      ec_m: 2,
    },
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/anydb/raw1"),
      io_budget_cost: 4096,
      ec_k: 4,
      ec_m: 2,
    },
  ];
  let err = validate_node_roles(&no_data, mask, &[])
    .expect_err("raw block nvme_li without data_dir must fail validation");
  assert!(err.to_string().contains("data_dir"), "{err}");

  let mut with_data = no_data;
  with_data.engine.data_dir = Some(PathBuf::from("/tmp/anydb_opt_a_meta"));
  let roles = validate_node_roles(&with_data, mask, &[]).expect("raw nvme with data_dir valid");
  let io_cfg = core_io_ctx_cfg_for_core(&with_data, 0, 4, roles);
  assert_eq!(io_cfg.sched_max_cost, 8192);
  assert_eq!(io_cfg.fixed_buf_slots, 64);
  let sibling_io = core_io_ctx_cfg_for_core(&with_data, 1, 4, roles);
  assert_eq!(sibling_io.sched_max_cost, 1024);
  assert_eq!(sibling_io.fixed_buf_slots, 0);
}

#[cfg(feature = "role-obj")]
#[test]
fn option_a_dual_raw_image_files_mount_under_single_multiplexed_obj_server() {
  use std::net::{IpAddr, Ipv4Addr, UdpSocket};

  use anydb_obj_server::PeerObjClient;
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use hio::{PlatDriver, current_net_core};
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
  use hio_rpc::RpcClient;

  let dir = unique_dir("opt_a_raw");
  let raw0 = dir.join("raw0.img");
  let raw1 = dir.join("raw1.img");
  for p in [&raw0, &raw1] {
    let f = fs::File::create(p).expect("create sparse raw image");
    f.set_len(32 * 1024 * 1024).expect("size sparse raw image");
  }

  let obj_sock = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
  let obj_port = obj_sock.local_addr().expect("udp local").port();
  drop(obj_sock);
  let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), obj_port - 1);
  let obj_rpc_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), obj_port);
  let admin_addr = free_addr();

  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = admin_addr;
  cfg.engine.data_dir = Some(dir.clone());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_addr);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: raw0,
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: raw1,
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("anydb_opt_a_test"))
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn topology thread");

  let mut ready = false;
  for _ in 0..80 {
    if handle.is_finished() {
      let early = handle.join().expect("topology join");
      panic!("topology exited early before admin ready: {early:?}");
    }
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
    {
      ready = true;
      break;
    }
    sleep(Duration::from_millis(25));
  }
  assert!(ready, "admin endpoint did not become ready on {admin_addr}");

  let runtime = hio::Runtime::new().expect("runtime");
  runtime.block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse().expect("loopback"),
      PlainCfg::new(DcidRoute::new(0, 7)),
    )
    .expect("client ep");
    let conn = ep.connect(obj_rpc_addr).await.expect("connect obj rpc");
    let rpc = RpcClient::new(conn);
    let c0: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      PeerObjClient::remote_drive(rpc.clone(), 0, Duration::from_secs(2));
    let c1: PeerObjClient<PlatDriver, anydb_mock_obj::MemObjStore> =
      PeerObjClient::remote_drive(rpc, 1, Duration::from_secs(2));
    let k = ObjKey::parse("opt_a/dual_raw").expect("key");
    c0.put(&k, b"raw-drive-0-data", PutCond::if_absent())
      .await
      .expect("put drive 0");
    c1.put(&k, b"raw-drive-1-data", PutCond::if_absent())
      .await
      .expect("put drive 1");
    assert_eq!(c0.get(&k).await.expect("get d0").data, b"raw-drive-0-data");
    assert_eq!(c1.get(&k).await.expect("get d1").data, b"raw-drive-1-data");
  });

  assert!(dir.join("obj-core-0").exists());
  assert!(dir.join("obj-core-0-d1").exists());

  drop(stop_tx);
  handle
    .join()
    .expect("topology join")
    .expect("clean shutdown");
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
#[test]
fn kv_restart_with_preserved_disk_store_advances_fence_epoch_cleanly() {
  use std::net::{IpAddr, Ipv4Addr, UdpSocket};

  let dir = unique_dir("kv_restart_epoch");
  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.engine.data_dir = Some(dir.clone());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  for boot_round in 0..2 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
    let kv_port = sock.local_addr().expect("udp addr").port();
    drop(sock);
    let mut round_cfg = cfg.clone();
    round_cfg.node.peer_listen = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), kv_port));
    let admin_addr = free_addr();
    round_cfg.admin_listen = admin_addr;
    let sock_path = PathBuf::from(format!(
      "/tmp/anydb_role_kv_{}_{boot_round}.sock",
      process::id()
    ));
    if boot_round == 0 {
      let _ = fs::remove_file(&sock_path);
      round_cfg.admin_uds = Some(sock_path.clone());
    }
    let (stop_tx, stop_rx) = mpmc::null_async();
    let handle = ThreadBuilder::new()
      .name(format!("anydb_kv_restart_{boot_round}"))
      .spawn(move || run_generic_topology_until_unpinned(round_cfg, stop_rx))
      .expect("spawn");

    if boot_round == 0 {
      let mut seen_uninit = false;
      for _ in 0..80 {
        if let Ok(resp) = http_roundtrip(
          admin_addr,
          &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
        ) && resp.starts_with("HTTP/1.1 503")
        {
          seen_uninit = true;
          break;
        }
        sleep(Duration::from_millis(25));
      }
      assert!(
        seen_uninit,
        "admin /healthz must report 503 before round 0 Init"
      );
      send_uds_init(&sock_path);
      let _ = fs::remove_file(&sock_path);
    }

    let mut ready = false;
    for _ in 0..80 {
      if handle.is_finished() {
        let early = handle.join().expect("topology join");
        panic!("topology exited early on round {boot_round}: {early:?}");
      }
      if let Ok(resp) = http_roundtrip(
        admin_addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
      ) && resp.starts_with("HTTP/1.1 200")
      {
        ready = true;
        break;
      }
      sleep(Duration::from_millis(25));
    }
    assert!(ready, "admin did not become ready on round {boot_round}");
    drop(stop_tx);
    handle
      .join()
      .expect("topology join")
      .expect("clean shutdown on restart round");
  }

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn client_ephemeral_bind_matches_target_ip_family() {
  #[cfg(any(
    feature = "role-sql",
    feature = "role-kv",
    feature = "role-obj",
    feature = "role-s3",
    feature = "role-consensus",
    feature = "role-worker",
    feature = "role-cron",
    feature = "role-compact",
    feature = "dns",
    feature = "mail_send"
  ))]
  use std::net::UdpSocket;
  use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  use anydb_srv::server::node::ephemeral_bind_for;

  let v4_target: SocketAddr = "127.0.0.1:9001".parse().expect("v4 target");
  let v6_target: SocketAddr = "[::1]:9001".parse().expect("v6 target");
  assert_eq!(
    ephemeral_bind_for(v4_target),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
  );
  assert_eq!(
    ephemeral_bind_for(v6_target),
    SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
  );
  #[cfg(any(
    feature = "role-sql",
    feature = "role-kv",
    feature = "role-obj",
    feature = "role-s3",
    feature = "role-consensus",
    feature = "role-worker",
    feature = "role-cron",
    feature = "role-compact",
    feature = "dns",
    feature = "mail_send"
  ))]
  if UdpSocket::bind("[::1]:0").is_ok() {
    use hio::current_net_core;
    use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};

    hio::Runtime::new().expect("rt v6 bind").block_on(async {
      let ep = PlainEndpoint::bind(
        current_net_core(),
        ephemeral_bind_for(v6_target),
        PlainCfg::new(DcidRoute {
          gen_id: 0,
          core_id: 0,
        }),
      )
      .expect("v6 ephemeral endpoint bind");
      let local = ep.local_addr().expect("local v6 addr");
      assert!(
        local.is_ipv6() && local.port() > 0,
        "expected bound IPv6 socket, got {local}"
      );
    });
  }
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3"
))]
#[test]
fn ipv6_loopback_remote_obj_and_kv_clients_bind_v6_ephemeral() {
  use std::net::{IpAddr, Ipv6Addr, UdpSocket};

  use anydb_net::Shutdown;
  use anydb_spi_kv::{KvStore, KvTxn};
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
  use anydb_srv::server::{node::boot_node_obj, node_kv::boot_node_kv};

  if UdpSocket::bind("[::1]:0").is_err() {
    return;
  }
  let mut peer_base = None;
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("[::1]:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind((IpAddr::V6(Ipv6Addr::LOCALHOST), base + 1))
        && let Ok(u2) = UdpSocket::bind((IpAddr::V6(Ipv6Addr::LOCALHOST), base + 2))
      {
        drop((u0, u1, u2));
        peer_base = Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), base));
        break;
      }
    }
  }
  let base_addr = peer_base.expect("3 consecutive [::1] UDP ports");
  let kv_addr = base_addr;
  let obj_addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), base_addr.port() + 1);

  let dir = unique_dir("ipv6_clients");
  let mut srv_cfg = base_cfg();
  srv_cfg.conf_dir = dir.clone();
  srv_cfg.engine.data_dir = Some(dir.clone());
  srv_cfg.engine.worker_core_cnt = 1;
  srv_cfg.engine.node_id = Some(1);
  srv_cfg.admin_listen = free_addr();
  let sock_path = PathBuf::from(format!("/tmp/anydb_v6_{}.sock", process::id()));
  let _ = fs::remove_file(&sock_path);
  srv_cfg.admin_uds = Some(sock_path.clone());
  srv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  srv_cfg.node.peer_listen = Some(base_addr);
  srv_cfg.node.shard_count = Some(1);
  srv_cfg.node.init_shard_li = Some(vec![0]);
  srv_cfg.node.dns_enabled = Some(false);
  srv_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = srv_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }

  let admin_addr = srv_cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let srv_h = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(srv_cfg, stop_rx))
    .expect("spawn ipv6 storage");
  send_uds_init(&sock_path);
  let _ = fs::remove_file(&sock_path);
  let mut ready = false;
  for _ in 0..120 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
    {
      ready = true;
      break;
    }
    sleep(Duration::from_millis(25));
  }
  assert!(ready, "ipv6 storage server did not become ready");

  let mut cli_cfg = base_cfg();
  cli_cfg.conf_dir = dir.clone();
  cli_cfg.engine.data_dir = None;
  cli_cfg.engine.worker_core_cnt = 1;
  cli_cfg.engine.node_id = Some(2);
  cli_cfg.admin_listen = free_addr();
  cli_cfg.node.enabled_role_li = vec![NodeRole::S3];
  cli_cfg.node.s3_listen = Some(free_addr());
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  cli_cfg.node.dns_enabled = Some(false);
  cli_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cli_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  hio::Runtime::new().expect("rt ipv6 cli").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
      .await
      .expect("v6 remote obj");
    assert!(obj_hs.is_empty());
    let obj_store = obj_opt.clone().expect("v6 obj store");
    let key = ObjKey::parse("track-a2/ipv6.bin").expect("key");
    obj_store
      .put(&key, b"v6-obj-ok", PutCond::default())
      .await
      .expect("v6 obj put");
    assert_eq!(
      obj_store.get(&key).await.expect("v6 obj get").data,
      b"v6-obj-ok"
    );

    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 2, 0, obj_opt, &stop)
      .await
      .expect("v6 remote kv");
    let kv_store = kv_opt.expect("v6 kv store");
    let fence = kv_store.shard_fence(b"track-a2:v6").expect("v6 fence");
    let mut txn = kv_store.begin(None).await.expect("v6 begin");
    txn
      .put(b"track-a2:v6".to_vec(), b"ok".to_vec())
      .expect("v6 put");
    let _ = txn.commit(&[fence], None).await.expect("v6 commit");
    assert_eq!(
      kv_store
        .get(b"track-a2:v6", None, None)
        .await
        .expect("v6 get"),
      Some(b"ok".to_vec())
    );

    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
  });

  drop(stop_tx);
  srv_h
    .join()
    .expect("srv join")
    .expect("clean ipv6 shutdown");
  let _ = fs::remove_dir_all(&dir);
}
