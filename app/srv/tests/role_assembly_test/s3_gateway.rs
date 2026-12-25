#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use core::time::Duration;
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use std::{
  fs,
  io::{Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpStream},
  path::PathBuf,
  process,
  thread::{Builder as ThreadBuilder, sleep},
};

#[cfg(feature = "role-s3")]
use anydb_spi_type::EngineId;
#[cfg(feature = "role-s3")]
use anydb_srv::role::{CompiledRoleMask, NodeRole, validate_node_roles};
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use anydb_srv::server::run_generic_topology_until_unpinned;
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use hio_chan::mpmc;

#[cfg(feature = "role-s3")]
use crate::common::{base_cfg, free_addr};
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use crate::common::{http_roundtrip, send_uds_init, unique_dir};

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
