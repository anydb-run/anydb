#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use core::time::Duration;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use std::{fs, net::SocketAddr, path::PathBuf, thread::JoinHandle};
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
use std::{
  io::{ErrorKind, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  thread::{Builder as ThreadBuilder, sleep},
};

#[cfg(feature = "role-s3")]
use anydb_spi_type::EngineId;
#[cfg(feature = "role-s3")]
use anydb_srv::role::{CompiledRoleMask, NodeRole, validate_node_roles};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use anydb_srv::{error::Result as SrvResult, server::run_generic_topology_until_unpinned};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use hio_chan::{CloseHandle, mpmc};

#[cfg(feature = "role-s3")]
use crate::common::{base_cfg, free_addr};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
use crate::common::{http_roundtrip, send_uds_init, unique_dir};

#[cfg(feature = "role-s3")]
#[test]
fn spawn_s3_gateway_requires_listen_kv_and_obj() {
  use anydb_net::Shutdown;
  use anydb_srv::{error::Error as SrvError, server::node::spawn_s3_gateway};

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
  hio::Runtime::new()
    .expect("rt s3 check")
    .block_on(Box::pin(async {
      let stop = Shutdown::new();
      for core_idx in [0, 1] {
        let Err(err) = spawn_s3_gateway(&cfg, roles, core_idx, None, None, &stop) else {
          panic!("missing s3_listen must fail on every core");
        };
        assert!(
          matches!(
            &err,
            SrvError::Invalid(msg) if msg.as_str() == "role-s3 requires s3_listen address"
          ),
          "unexpected missing s3_listen error on core {core_idx}: {err}"
        );
      }
      cfg.node.s3_listen = Some(free_addr());
      for core_idx in [0, 1] {
        let Err(err_kv) = spawn_s3_gateway(&cfg, roles, core_idx, None, None, &stop) else {
          panic!("missing kv must fail on every core");
        };
        assert!(
          matches!(
            &err_kv,
            SrvError::Invalid(msg)
              if msg.as_str() == "role-s3 gateway requires local role-kv or remote kv_peer_li"
          ),
          "unexpected missing kv error on core {core_idx}: {err_kv}"
        );
      }
      let mut no_s3_cfg = cfg.clone();
      no_s3_cfg.node.enabled_role_li = vec![NodeRole::Kv];
      no_s3_cfg.node.s3_enabled = false;
      no_s3_cfg.node.peer_listen = Some(free_addr());
      let no_s3_roles =
        validate_node_roles(&no_s3_cfg, CompiledRoleMask::current(), &[]).expect("no-s3 roles");
      assert!(
        spawn_s3_gateway(&no_s3_cfg, no_s3_roles, 1, None, None, &stop)
          .expect("s3 disabled noop")
          .is_empty()
      );
    }));
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact"
))]
pub(super) fn s3_sigv4_call(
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
  let sock_path = dir.join("admin.sock");

  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = admin_addr;
  cfg.admin_uds = Some(sock_path.clone());
  cfg.engine.shared.data_dir = Some(dir.clone());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::S3,
    NodeRole::Compact,
  ];
  cfg.node.peer_listen = Some(base_addr);
  cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(base_addr.ip(), base_addr.port() + 2))];
  cfg.node.cluster_id = Some(1);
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
    .stack_size(8 * 1024 * 1024)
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
    let err =
      TcpStream::connect(s3_addr).expect_err("S3 listener must not bind before boot_gate Init");
    assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
    sleep(Duration::from_millis(25));
  }

  send_uds_init(&sock_path);
  let mut ready = false;
  let mut last_probe = String::from("no healthz attempt");
  // Exceed `QUERY_GATEWAY_COVERAGE_TIMEOUT` (15s) so loaded debug runs never trip prematurely.
  for _ in 0..1000 {
    assert!(
      !handle.is_finished(),
      "generic multicore S3 node exited before becoming ready on {s3_addr}"
    );
    match http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => {
        if TcpStream::connect(s3_addr).is_ok() {
          ready = true;
          break;
        }
        last_probe = format!("healthz=200 but s3_addr connect failed; resp={resp:?}");
      }
      Ok(resp) => last_probe = format!("healthz={resp:?}"),
      Err(err) => last_probe = format!("healthz err={err}"),
    }
    sleep(Duration::from_millis(25));
  }
  assert!(
    ready,
    "hyperconverged Obj+Kv+S3+Compact did not open /healthz and {s3_addr}: {last_probe}"
  );
  assert!(
    dir.join("obj-core-0").exists(),
    "DiskObjStore directory must exist"
  );

  // Provision two tenants via live KV RPC and verify SigV4 tenant isolation on s3_addr.
  let mut cli_cfg = base_cfg();
  cli_cfg.conf_dir = dir.clone();
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.engine.shared.worker_core_cnt = 1;
  cli_cfg.engine.shared.node_id = Some(2);
  cli_cfg.admin_listen = free_addr();
  cli_cfg.node.enabled_role_li = vec![NodeRole::S3];
  cli_cfg.node.s3_listen = Some(free_addr());
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  cli_cfg.node.kv_peer_li = vec![base_addr];
  cli_cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(base_addr.ip(), base_addr.port() + 2))];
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
  let (t1_cred, t2_cred) = {
    // Drive each startup future directly on the same reactor as the tenant requests.
    let rt = hio::Runtime::new().expect("rt seed");
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = rt
      .block_on(Box::pin(boot_node_obj(&cli_cfg, cli_roles, 0, &stop)))
      .expect("cli obj");
    let (kv_opt, kv_hs) = rt
      .block_on(Box::pin(boot_node_kv(
        &cli_cfg, cli_roles, 2, 0, obj_opt, &stop,
      )))
      .expect("cli kv");
    let plane = rt
      .block_on(Box::pin(async {
        TenantPlane::new(kv_opt.expect("cli kv store"))
      }))
      .expect("plane");
    let mut creds = Vec::new();
    for (name, sk) in [
      ("t1", b"t1-secret-key".as_slice()),
      ("t2", b"t2-secret-key".as_slice()),
    ] {
      let meta = rt
        .block_on(Box::pin(plane.create_tenant(
          TenantId::ROOT,
          TenantId::ROOT,
          name,
          Some(name),
        )))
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
      let p = rt
        .block_on(Box::pin(plane.create_principal(
          &admin,
          &format!("{name}-rw"),
          CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
        )))
        .expect("principal");
      let (ak, _) = rt
        .block_on(Box::pin(provision_s3_credential(
          &plane,
          &admin,
          p.principal_id,
          sk,
        )))
        .expect("cred");
      creds.push((ak, sk.to_vec()));
    }
    rt.block_on(Box::pin(async move {
      stop.trigger();
      for h in kv_hs.into_iter().chain(obj_hs) {
        let _ = h.await;
      }
      drop(plane);
      (creds[0].clone(), creds[1].clone())
    }))
  };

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

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
struct BackingStorage {
  kv_peer: SocketAddr,
  obj_peer: SocketAddr,
  dir: PathBuf,
  stop_tx: Option<CloseHandle<mpmc::Null>>,
  handle: Option<JoinHandle<SrvResult<()>>>,
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
impl BackingStorage {
  fn spawn(tag: &str) -> Self {
    use core::time::Duration;
    use std::{
      net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
      thread::{Builder as ThreadBuilder, sleep},
    };

    let mut peer_base = None;
    for _ in 0..32 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65_000
          && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1)).is_ok()
          && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 2)).is_ok()
        {
          peer_base = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
          break;
        }
      }
    }
    let kv_peer = peer_base.expect("3 consecutive v4 UDP ports");
    let obj_peer = SocketAddr::new(kv_peer.ip(), kv_peer.port() + 1);
    let dir = unique_dir(tag);
    let sock_path = dir.join("admin.sock");
    let _ = fs::remove_file(&sock_path);
    let admin_addr = free_addr();
    let mut cfg = base_cfg();
    cfg.conf_dir = dir.clone();
    cfg.admin_listen = admin_addr;
    cfg.admin_uds = Some(sock_path.clone());
    cfg.engine.shared.data_dir = Some(dir.clone());
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(1);
    cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
    cfg.node.peer_listen = Some(kv_peer);
    cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(kv_peer.ip(), kv_peer.port() + 2))];
    cfg.node.cluster_id = Some(1);
    cfg.node.shard_count = Some(1);
    cfg.node.init_shard_li = Some(vec![0]);
    cfg.node.s3_enabled = false;
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    let (stop_tx, stop_rx) = mpmc::null_async();
    let handle = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .name(format!("anydb_bk_{tag}"))
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
      .expect("spawn backing storage");
    send_uds_init(&sock_path);
    let _ = fs::remove_file(&sock_path);
    let mut ready = false;
    let mut last_probe = String::from("no healthz attempt");
    for _ in 0..1000 {
      match http_roundtrip(
        admin_addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
      ) {
        Ok(resp) if resp.starts_with("HTTP/1.1 200") => {
          ready = true;
          break;
        }
        Ok(resp) => last_probe = format!("healthz={resp:?}"),
        Err(err) => last_probe = format!("healthz err={err}"),
      }
      sleep(Duration::from_millis(25));
    }
    assert!(
      ready,
      "backing storage failed to become ready: {last_probe}"
    );
    Self {
      kv_peer,
      obj_peer,
      dir,
      stop_tx: Some(stop_tx),
      handle: Some(handle),
    }
  }
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
impl Drop for BackingStorage {
  fn drop(&mut self) {
    drop(self.stop_tx.take());
    if let Some(h) = self.handle.take() {
      let _ = h.join();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
#[test]
fn multicore_spawn_s3_gateway_binds_reuseport_and_drains() {
  use core::str::from_utf8;
  use std::net::{Ipv4Addr, TcpListener as StdTcpListener};

  use anydb_net::Shutdown;
  use anydb_srv::server::{
    node::{boot_node_obj, spawn_s3_gateway},
    node_kv::boot_node_kv,
  };
  use hio::{buf::LocalBuf, current_net_core, rt::run_each_unpinned_with, tcp::TcpStream};
  use hio_trait::{AsyncReadRent, AsyncWriteRent};

  let backing = BackingStorage::spawn("mc_s3_drain");
  let probe = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("probe s3 port");
  let s3_addr = probe.local_addr().expect("probe addr");
  drop(probe);

  let mut cfg = base_cfg();
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.engine.shared.node_id = Some(2);
  cfg.node.enabled_role_li = vec![NodeRole::S3];
  cfg.node.kv_peer_li = vec![backing.kv_peer];
  cfg.node.obj_peer_li = vec![backing.obj_peer];
  cfg.node.consensus_peer_li = vec![(
    1,
    SocketAddr::new(backing.kv_peer.ip(), backing.kv_peer.port() + 2),
  )];
  cfg.node.s3_enabled = true;
  cfg.node.s3_listen = Some(s3_addr);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let (c1_ready_tx, c1_ready_rx) = mpmc::one_async::<()>();
  let (done_tx, done_rx) = mpmc::one_async::<()>();

  let outcomes = run_each_unpinned_with(
    2,
    |_idx, _cpu, builder| builder,
    move |ctx| {
      let cfg = cfg.clone();
      let ready_tx = (ctx.core_idx == 1).then(|| c1_ready_tx.clone());
      let ready_rx = (ctx.core_idx == 0).then(|| c1_ready_rx.clone());
      let done_tx = (ctx.core_idx == 0).then(|| done_tx.clone());
      let done_rx = (ctx.core_idx == 1).then(|| done_rx.clone());
      async move {
        let stop = Shutdown::new();
        let (obj_opt, obj_hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop)
          .await
          .expect("boot obj");
        let (kv_opt, kv_hs) = boot_node_kv(&cfg, roles, 2, ctx.core_idx, obj_opt.clone(), &stop)
          .await
          .expect("boot kv");
        let s3_hs = spawn_s3_gateway(&cfg, roles, ctx.core_idx, kv_opt.as_ref(), obj_opt, &stop)
          .expect("spawn multicore s3");
        assert_eq!(s3_hs.len(), 1);
        if ctx.core_idx == 0 {
          if let Some(rx) = ready_rx {
            let _ = rx.recv().await;
          }
          let mut stream = TcpStream::connect(current_net_core(), s3_addr)
            .await
            .expect("connect multicore s3");
          let req = format!("GET / HTTP/1.1\r\nHost: {s3_addr}\r\nConnection: close\r\n\r\n");
          let (wr, _) = stream.write(LocalBuf::from_vec(req.into_bytes())).await;
          wr.expect("write s3 req");
          let (rr, buf) = stream.read(vec![0u8; 4096]).await;
          let n = rr.expect("read s3 resp");
          let text = from_utf8(&buf[..n]).expect("utf8 resp");
          assert!(text.starts_with("HTTP/1.1 403"), "{text}");
          assert!(
            text.contains("x-amz-request-id: req-0000-")
              || text.contains("x-amz-request-id: req-0001-"),
            "{text}"
          );
          let _ = stream.close().await;
          if let Some(tx) = done_tx {
            let _ = tx.try_send(());
          }
        } else {
          if let Some(tx) = ready_tx {
            let _ = tx.try_send(());
          }
          if let Some(rx) = done_rx {
            let _ = rx.recv().await;
          }
        }
        stop.trigger();
        for h in s3_hs {
          h.await.expect("s3 join").expect("s3 task ok");
        }
        for h in kv_hs {
          h.await.expect("kv join").expect("kv task ok");
        }
        for h in obj_hs {
          h.await.expect("obj join").expect("obj task ok");
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run_each_unpinned_with");
  for outcome in outcomes {
    outcome.expect("multicore s3 worker ok");
  }
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
#[test]
fn generic_topology_multicore_s3_routes_across_cores() {
  let (req_cnt, core_cnt) = check_generic_multicore_s3(2);
  assert_eq!(req_cnt, 120);
  assert_eq!(core_cnt, 2);
}

#[cfg(all(
  target_vendor = "apple",
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3"
))]
#[test]
fn ul1_33_generic_topology_routes_s3_across_three_cores() {
  let (req_cnt, core_cnt) = check_generic_multicore_s3(3);
  assert_eq!(req_cnt, 120);
  assert_eq!(core_cnt, 3);
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]
fn check_generic_multicore_s3(workers: usize) -> (usize, usize) {
  use core::time::Duration;
  use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    net::{Shutdown as StdShutdown, TcpStream},
    thread::{Builder as ThreadBuilder, sleep},
  };

  let backing = BackingStorage::spawn("generic_mc_s3_bk");
  let dir = unique_dir("generic_mc_s3");
  let s3_addr = free_addr();
  let admin_addr = free_addr();
  let mut cfg = base_cfg();
  cfg.conf_dir = dir.clone();
  cfg.admin_listen = admin_addr;
  cfg.engine.shared.data_dir = None;
  cfg.engine.shared.worker_core_cnt = workers;
  cfg.engine.shared.node_id = Some(3);
  cfg.node.enabled_role_li = vec![NodeRole::S3];
  cfg.node.kv_peer_li = vec![backing.kv_peer];
  cfg.node.obj_peer_li = vec![backing.obj_peer];
  cfg.node.consensus_peer_li = vec![(
    1,
    SocketAddr::new(backing.kv_peer.ip(), backing.kv_peer.port() + 2),
  )];
  cfg.node.s3_listen = Some(s3_addr);
  cfg.node.s3_enabled = true;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("anydb_generic_mc_s3"))
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn generic multicore s3");

  let mut ready = false;
  let mut last_probe = String::from("no healthz attempt");
  // Exceed `QUERY_GATEWAY_COVERAGE_TIMEOUT` (15s) across multi-core QUIC boot and readiness barrier.
  for _ in 0..1000 {
    assert!(
      !handle.is_finished(),
      "generic multicore S3 node exited before becoming ready on {s3_addr}"
    );
    match http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => {
        if TcpStream::connect(s3_addr).is_ok() {
          ready = true;
          break;
        }
        last_probe = format!("healthz=200 but s3_addr connect failed; resp={resp:?}");
      }
      Ok(resp) => last_probe = format!("healthz={resp:?}"),
      Err(err) => last_probe = format!("healthz err={err}"),
    }
    sleep(Duration::from_millis(25));
  }
  assert!(
    ready,
    "generic multicore S3 node did not become ready on {s3_addr}: {last_probe}"
  );

  let mut req_ids = BTreeSet::new();
  let mut core_prefixes = BTreeSet::new();
  let raw_req = format!("GET / HTTP/1.1\r\nHost: {s3_addr}\r\nConnection: close\r\n\r\n");
  for _ in 0..120 {
    let mut stream = TcpStream::connect(s3_addr).expect("connect generic multicore s3");
    stream
      .set_read_timeout(Some(Duration::from_secs(5)))
      .expect("timeout");
    stream.write_all(raw_req.as_bytes()).expect("write");
    let _ = stream.shutdown(StdShutdown::Write);
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    assert!(resp.starts_with("HTTP/1.1 403"), "{resp}");
    let req_id_line = resp
      .lines()
      .find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
          .eq_ignore_ascii_case("x-amz-request-id")
          .then(|| v.trim().to_owned())
      })
      .expect("x-amz-request-id");
    if let Some(rest) = req_id_line.strip_prefix("req-")
      && let Some((core_hex, _)) = rest.split_once('-')
    {
      core_prefixes.insert(core_hex.to_owned());
    } else {
      panic!("missing worker core in request ID {req_id_line}");
    }
    assert!(req_ids.insert(req_id_line), "duplicate x-amz-request-id");
  }
  assert_eq!(req_ids.len(), 120);
  assert_eq!(
    core_prefixes.len(),
    workers,
    "expected all {workers} generic worker cores to serve S3 requests, saw {core_prefixes:?}"
  );

  for core in 0..workers {
    assert!(
      core_prefixes.contains(&format!("{core:04x}")),
      "missing core {core} in {core_prefixes:?}"
    );
  }

  drop(stop_tx);
  handle
    .join()
    .expect("join generic multicore s3")
    .expect("clean generic shutdown");
  assert!(
    TcpStream::connect(s3_addr).is_err(),
    "S3 listener survived shutdown"
  );
  let _ = fs::remove_dir_all(&dir);
  (req_ids.len(), core_prefixes.len())
}
