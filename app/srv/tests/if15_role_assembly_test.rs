#![recursion_limit = "256"]
#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]

use core::{future::Future, pin::Pin, time::Duration};
use std::{
  env, fs,
  io::{BufRead, BufReader, Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cron_sched::KvCronStore;
use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_net::Shutdown;
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronRunStatus, CronStore};
use anydb_spi_type::{EngineId, JobId, TenantId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node_kv::boot_node_kv,
    node_obj::boot_node_obj,
    run_generic_topology_until_unpinned,
  },
};
use anydb_worker_trigger::{KvTriggerOutbox, TriggerErr, TriggerOutbox};
use clap_args::clap::Command;
use hio::Runtime;
use hio_chan::{CloseHandle, mpmc};

// Type-erase backend futures so `block_on` coroutines stay shallow under default recursion limits.
fn boxed<'a, T>(fut: impl Future<Output = T> + 'a) -> Pin<Box<dyn Future<Output = T> + 'a>> {
  Box::pin(fut)
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = free_tcp_port();
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if15-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("tcp")
    .local_addr()
    .unwrap()
    .port()
}

fn free_udp_port() -> u16 {
  UdpSocket::bind("127.0.0.1:0")
    .expect("udp")
    .local_addr()
    .unwrap()
    .port()
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to reserve peer block");
}

fn base_cfg(dir: &Path, roles: Vec<NodeRole>, cores: usize) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = cores;
  cfg.engine.shared.node_id = Some(1);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg.node.cluster_id = roles.contains(&NodeRole::Consensus).then_some(1);
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn send_uds_init(sock: &Path) {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr).unwrap();
  let ch_len = decode_uds_frame_len(hdr).unwrap();
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf).unwrap();
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).unwrap();
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).unwrap();
  conn.write_all(&frame).unwrap();
  conn.flush().unwrap();
  conn.read_exact(&mut hdr).unwrap();
  let resp_len = decode_uds_frame_len(hdr).unwrap();
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf).unwrap();
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).unwrap();
  assert!(resp.ok, "UDS Init failed: {resp:?}");
}

fn wait_healthz(admin: SocketAddr) {
  for _ in 0..120 {
    if let Ok(mut s) = TcpStream::connect(admin) {
      let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
      let _ = s.write_all(
        format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n").as_bytes(),
      );
      let _ = s.shutdown(StdShutdown::Write);
      let mut out = String::new();
      let _ = s.read_to_string(&mut out);
      if out.starts_with("HTTP/1.1 200") {
        return;
      }
    }
    std_sleep(Duration::from_millis(40));
  }
  panic!("admin /healthz on {admin} did not become ready");
}

fn dns_query_a(port: u16, owner: &[&str], expected_ip: [u8; 4]) {
  let mut pkt = vec![
    0x15, 0x77, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  ];
  for lbl in owner {
    pkt.push(u8::try_from(lbl.len()).unwrap());
    pkt.extend_from_slice(lbl.as_bytes());
  }
  pkt.extend_from_slice(&[0x00, 0x00, 0x01, 0x00, 0x01]);
  let cli = UdpSocket::bind("127.0.0.1:0").expect("udp cli");
  cli
    .set_read_timeout(Some(Duration::from_millis(200)))
    .unwrap();
  let mut buf = [0_u8; 512];
  let mut got = 0;
  for _ in 0..60 {
    let _ = cli.send_to(&pkt, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    if let Ok((n, _)) = cli.recv_from(&mut buf)
      && n >= 16
      && buf[0] == 0x15
      && buf[1] == 0x77
    {
      got = n;
      break;
    }
    std_sleep(Duration::from_millis(40));
  }
  assert!(got >= 16 && (buf[3] & 0x0F) == 0 && u16::from_be_bytes([buf[6], buf[7]]) >= 1);
  assert!(buf[..got].windows(4).any(|w| w == expected_ip));
}

fn check_smtp_greeting(port: u16) {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  for _ in 0..60 {
    if let Ok(s) = TcpStream::connect(addr) {
      s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
      let mut w = s.try_clone().unwrap();
      let mut r = BufReader::new(s);
      let mut line = String::new();
      r.read_line(&mut line).unwrap();
      assert!(line.starts_with("220 "), "{line}");
      let _ = w.write_all(b"QUIT\r\n");
      return;
    }
    std_sleep(Duration::from_millis(40));
  }
  panic!("SMTP port {port} did not become reachable");
}

fn seed_remote_dns(kv_addr: SocketAddr) {
  let dir = unique_dir("seed_cli");
  let mut cli_cfg = base_cfg(&dir, vec![NodeRole::Dns], 1);
  cli_cfg.engine.shared.node_id = Some(99);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  let roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("seed cli roles");

  Runtime::new().expect("rt seed").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boxed(boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop))
      .await
      .expect("seed kv");
    let kv = kv_opt.expect("kv");

    let dns = DnsPlane::new(kv).expect("dns plane");
    let z = boxed(dns.create_zone(TenantId::ROOT, "example.test", false, 1))
      .await
      .expect("zone");
    boxed(dns.put_record(&RecordReq {
      tenant_id: TenantId::ROOT,
      zone_id: z.zone_id,
      owner_name: "a.example.test",
      rtype: 1,
      ttl: 60,
      rdata_wire: &[192, 0, 2, 15],
      now_ms: 2,
    }))
    .await
    .expect("A record");

    stop.trigger();
    for h in kv_hs {
      let _ = boxed(h).await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

type NodeHandle = (
  SocketAddr,
  SocketAddr,
  CloseHandle<mpmc::Null>,
  JoinHandle<SrvResult<()>>,
);

fn start_dual_core_node(mut cfg: DaemonCfg) -> NodeHandle {
  let peer_base = cfg.node.peer_listen.expect("peer_listen");
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let admin = cfg.admin_listen;
  let sock_path = PathBuf::from(format!(
    "/tmp/anydb-if15-{}-{}.sock",
    process::id(),
    admin.port()
  ));
  let _ = fs::remove_file(&sock_path);
  cfg.admin_uds = Some(sock_path.clone());
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn dual core node");
  send_uds_init(&sock_path);
  let _ = fs::remove_file(&sock_path);
  wait_healthz(admin);
  (peer_base, obj_addr, stop_tx, h)
}

#[test]
fn if15_dual_core_dns_only_ignores_poisoned_mail_config() {
  let dir = unique_dir("dns_only");
  let dns_port = free_udp_port();
  let unused_mail_port = free_tcp_port();
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: example.test\n"
    ),
  )
  .unwrap();
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .unwrap();
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .unwrap();
  fs::write(dir.join("mail.nt"), ":::poisoned_mail_nt:::[[\n").unwrap();

  let mut cfg = base_cfg(
    &dir,
    vec![
      NodeRole::Obj,
      NodeRole::Kv,
      NodeRole::Consensus,
      NodeRole::Dns,
    ],
    2,
  );
  cfg.node.dns_enabled = Some(true);
  let (kv_addr, _obj_addr, stop_tx, h) = start_dual_core_node(cfg);
  seed_remote_dns(kv_addr);

  dns_query_a(dns_port, &["a", "example", "test"], [192, 0, 2, 15]);
  let mail_probe = TcpListener::bind((Ipv4Addr::LOCALHOST, unused_mail_port))
    .expect("unused mail port must remain unbound");
  drop(mail_probe);

  drop(stop_tx);
  h.join().unwrap().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_dual_core_mail_only_ignores_poisoned_dns_config() {
  let dir = unique_dir("mail_only");
  let smtp_port = free_tcp_port();
  let unused_dns_port = free_udp_port();
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx.example.test\nbucket_resource_id: 1\nports:\n  - {smtp_port}\n"),
  )
  .unwrap();
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .unwrap();
  fs::write(dir.join("dns.nt"), ":::poisoned_dns_nt:::[[\n").unwrap();

  let mut cfg = base_cfg(
    &dir,
    vec![
      NodeRole::Obj,
      NodeRole::Kv,
      NodeRole::Consensus,
      NodeRole::Mail,
    ],
    2,
  );
  cfg.node.mail_enabled = Some(true);
  let (_kv_addr, _obj_addr, stop_tx, h) = start_dual_core_node(cfg);

  check_smtp_greeting(smtp_port);
  let dns_probe = UdpSocket::bind((Ipv4Addr::LOCALHOST, unused_dns_port))
    .expect("unused dns port must remain unbound");
  drop(dns_probe);

  drop(stop_tx);
  h.join().unwrap().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_dual_core_combined_dns_and_mail_both_serve() {
  let dir = unique_dir("combined");
  let dns_port = free_udp_port();
  let smtp_port = free_tcp_port();
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: example.test\n"
    ),
  )
  .unwrap();
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .unwrap();
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx.example.test\nbucket_resource_id: 1\nports:\n  - {smtp_port}\n"),
  )
  .unwrap();
  fs::write(
    dir.join("dkim.nt"),
    "v1: 1111111111111111111111111111111111111111111111111111111111111111\n",
  )
  .unwrap();

  let mut cfg = base_cfg(
    &dir,
    vec![
      NodeRole::Obj,
      NodeRole::Kv,
      NodeRole::Consensus,
      NodeRole::Dns,
      NodeRole::Mail,
    ],
    2,
  );
  cfg.node.dns_enabled = Some(true);
  cfg.node.mail_enabled = Some(true);
  let (kv_addr, _obj_addr, stop_tx, h) = start_dual_core_node(cfg);
  seed_remote_dns(kv_addr);

  dns_query_a(dns_port, &["a", "example", "test"], [192, 0, 2, 15]);
  check_smtp_greeting(smtp_port);

  drop(stop_tx);
  h.join().unwrap().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_dual_core_all_disabled_ignores_poisoned_configs_and_spawns_zero_services() {
  let dir = unique_dir("all_disabled");
  fs::write(dir.join("dns.nt"), ":::poisoned_dns_nt:::[[\n").unwrap();
  fs::write(dir.join("mail.nt"), ":::poisoned_mail_nt:::[[\n").unwrap();

  let cfg = base_cfg(
    &dir,
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
    2,
  );
  let (_kv_addr, _obj_addr, stop_tx, h) = start_dual_core_node(cfg);

  drop(stop_tx);
  h.join().unwrap().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

fn is_transient_lock_err(msg: &str) -> bool {
  msg.contains("key locked") || msg.contains("transaction conflict")
}

// Boot a short-lived KV client, upsert one already-due cron job, then shut the client down.
async fn seed_due_cron_job(cli_cfg: &DaemonCfg, cli_roles: ResolvedRoles) {
  let stop = Shutdown::new();
  let (kv_opt, kv_hs) = boxed(boot_node_kv(cli_cfg, cli_roles, 98, 0, None, &stop))
    .await
    .expect("kv");
  let kv = kv_opt.expect("kv");
  let cron_store = KvCronStore::new(kv);
  let now_sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap()
    .as_secs() as i64;
  boxed(cron_store.upsert_job(CronJobMeta {
    job_id: JobId::new(1).unwrap(),
    tenant_id: TenantId::ROOT,
    username: Box::from(""),
    name: Box::from("if15-job"),
    expr: Box::from("* * * * *"),
    tz_offset_sec: 0,
    action: CronAction::WorkerFn {
      target: Box::from("ops/__scheduled"),
      payload: b"if15-payload".to_vec(),
    },
    enabled: true,
    next_fire_sec: now_sec.saturating_sub(60),
  }))
  .await
  .expect("upsert due job");
  stop.trigger();
  for h in kv_hs {
    let _ = boxed(h).await;
  }
}

// Phase 1: Concurrent sampling tolerates transient 2PC intent lock conflicts while failing fast on real storage errors.
async fn sample_cron_completion(cli_cfg: &DaemonCfg, cli_roles: ResolvedRoles) {
  let stop = Shutdown::new();
  let (kv_opt, kv_hs) = boxed(boot_node_kv(cli_cfg, cli_roles, 98, 0, None, &stop))
    .await
    .expect("kv");
  let kv = kv_opt.expect("kv");
  let cron_store = KvCronStore::new(kv.clone());
  let outbox = KvTriggerOutbox::new(kv);
  let mut completed = false;
  for _ in 0..80 {
    let runs_ready =
      match boxed(cron_store.list_run(TenantId::ROOT, JobId::new(1).unwrap(), None, 10)).await {
        Ok(runs) => runs.iter().any(|r| r.status == CronRunStatus::Succeeded),
        Err(CronErr::KeyLocked) => false,
        Err(CronErr::Store(msg)) if is_transient_lock_err(&msg) => false,
        Err(err) => panic!("unexpected cron list_run storage error during sampling: {err}"),
      };
    let outbox_ready = match boxed(outbox.poll_ready(u64::MAX, 10)).await {
      Ok(items) => items.iter().any(|it| {
        it.event.source_path.as_ref() == "cron/schedule" && it.event.payload == b"if15-payload"
      }),
      Err(TriggerErr::Store(msg)) if is_transient_lock_err(&msg) => false,
      Err(err) => panic!("unexpected outbox poll_ready storage error during sampling: {err}"),
    };
    if runs_ready && outbox_ready {
      completed = true;
      break;
    }
    if !outbox_ready {
      outbox.refresh_tenants();
    }
    boxed(hio_exec::sleep(Duration::from_millis(50))).await;
  }
  assert!(
    completed,
    "pure cron-without-PG node must claim, complete, and stage WorkerFn to outbox"
  );
  stop.trigger();
  for h in kv_hs {
    let _ = boxed(h).await;
  }
}

// Phase 2: Post-commit final verification with strict error propagation.
async fn verify_cron_final_state(cli_cfg: &DaemonCfg, cli_roles: ResolvedRoles) {
  let stop = Shutdown::new();
  let (kv_opt, kv_hs) = boxed(boot_node_kv(cli_cfg, cli_roles, 98, 0, None, &stop))
    .await
    .expect("kv");
  let kv = kv_opt.expect("kv");
  let runs =
    boxed(KvCronStore::new(kv.clone()).list_run(TenantId::ROOT, JobId::new(1).unwrap(), None, 10))
      .await
      .expect("final list_run");
  assert!(
    runs.iter().any(|r| r.status == CronRunStatus::Succeeded),
    "expected succeeded cron run in final state, got {runs:?}"
  );
  let items = boxed(KvTriggerOutbox::new(kv).poll_ready(u64::MAX, 10))
    .await
    .expect("final poll_ready");
  assert!(
    items
      .iter()
      .any(|it| it.event.source_path.as_ref() == "cron/schedule"
        && it.event.payload == b"if15-payload"),
    "expected staged WorkerFn outbox item in final state, got {items:?}"
  );
  stop.trigger();
  for h in kv_hs {
    let _ = boxed(h).await;
  }
}

// Assert zero worker deployment objects exist in ObjStore.
async fn assert_no_worker_objects(obj_chk: &DaemonCfg, obj_roles: ResolvedRoles) {
  use anydb_spi_obj::{ListPageReq, ObjStore};
  let stop = Shutdown::new();
  let (obj_opt, _) = boxed(boot_node_obj(obj_chk, obj_roles, 0, &stop))
    .await
    .expect("obj");
  let page = boxed(obj_opt.unwrap().list_page(&ListPageReq {
    prefix: Box::from("worker/"),
    start_after: None,
    limit: 10,
  }))
  .await
  .expect("list");
  assert!(
    page.item_li.is_empty(),
    "compiled-but-disabled worker must open 0 worker objects"
  );
}

#[cfg(feature = "worker_workerd")]
async fn assert_zero_cron_runs(cli_cfg: &DaemonCfg, cli_roles: ResolvedRoles) {
  let stop = Shutdown::new();
  let (kv_opt, kv_hs) = boxed(boot_node_kv(cli_cfg, cli_roles, 98, 0, None, &stop))
    .await
    .expect("kv");
  let kv = kv_opt.expect("kv");
  let runs = boxed(KvCronStore::new(kv).list_run(TenantId::ROOT, JobId::new(1).unwrap(), None, 10))
    .await
    .expect("list_run");
  assert!(
    runs.is_empty(),
    "worker-only without role-cron must never poll/claim cron jobs: {runs:?}"
  );
  stop.trigger();
  for h in kv_hs {
    let _ = boxed(h).await;
  }
}

#[test]
fn if15_worker_role_requires_compiled_impl() {
  let dir = unique_dir("worker_role_gate");
  let mut worker_cfg = base_cfg(&dir, vec![NodeRole::Worker], 1);
  worker_cfg.engine.shared.data_dir = None;
  worker_cfg.node.peer_listen = None;
  worker_cfg.node.kv_peer_li = vec![free_peer_block()];
  worker_cfg.node.obj_peer_li = vec![free_peer_block()];

  let no_worker_mask = CompiledRoleMask {
    worker: false,
    ..CompiledRoleMask::current()
  };
  let err = validate_node_roles(&worker_cfg, no_worker_mask, &[])
    .expect_err("missing worker impl must reject Worker role");
  assert!(
    err.to_string().contains("worker") || err.to_string().contains("role-worker"),
    "{err}"
  );

  #[cfg(not(feature = "worker_workerd"))]
  {
    let current = CompiledRoleMask::current();
    assert!(
      !current.worker,
      "build without worker_workerd must not expose CompiledRoleMask::worker"
    );
    let missing_err = validate_node_roles(&worker_cfg, current, &[])
      .expect_err("build without worker_workerd must reject Worker role");
    assert!(
      missing_err.to_string().contains("worker") || missing_err.to_string().contains("role-worker"),
      "{missing_err}"
    );
  }

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_pure_cron_without_pg_completes_job_and_skips_worker_obj() {
  let dir = unique_dir("pure_cron_role");
  let storage_cfg = base_cfg(
    &dir,
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
    1,
  );
  let (kv_addr, obj_addr, st_stop, st_h) = start_dual_core_node(storage_cfg);

  let seed_dir = unique_dir("pure_cron_seed");
  let mut cli_cfg = base_cfg(&seed_dir, vec![NodeRole::Cron], 1);
  cli_cfg.engine.shared.node_id = Some(98);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
  assert!(cli_roles.cron && !cli_roles.worker);

  Runtime::new()
    .expect("rt cron seed")
    .block_on(boxed(seed_due_cron_job(&cli_cfg, cli_roles)));

  // Pure Cron node (NO PG, NO Worker) claims & completes cron job into outbox.
  let cron_dir = unique_dir("pure_cron");
  let mut cron_cfg = base_cfg(&cron_dir, vec![NodeRole::Cron], 1);
  cron_cfg.engine.shared.node_id = Some(96);
  cron_cfg.engine.shared.data_dir = None;
  cron_cfg.node.peer_listen = None;
  cron_cfg.node.kv_peer_li = vec![kv_addr];
  let cron_admin = cron_cfg.admin_listen;
  let (c_stop, c_rx) = mpmc::null_async();
  let c_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cron_cfg, c_rx))
    .unwrap();
  wait_healthz(cron_admin);

  Runtime::new()
    .expect("rt sample cron")
    .block_on(boxed(sample_cron_completion(&cli_cfg, cli_roles)));

  // Stop background cron writer before post-commit final verification so zero concurrent 2PC locks remain.
  drop(c_stop);
  c_h.join().unwrap().unwrap();

  Runtime::new()
    .expect("rt verify cron")
    .block_on(boxed(verify_cron_final_state(&cli_cfg, cli_roles)));

  // Assert zero worker deployment objects exist in ObjStore (worker disabled on storage + cron nodes).
  let mut obj_chk = base_cfg(&seed_dir, vec![NodeRole::S3], 1);
  obj_chk.engine.shared.data_dir = None;
  obj_chk.node.peer_listen = None;
  obj_chk.node.obj_peer_li = vec![obj_addr];
  obj_chk.node.kv_peer_li = vec![kv_addr];
  obj_chk.node.s3_listen = Some(SocketAddr::new(
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    free_tcp_port(),
  ));
  let obj_roles =
    validate_node_roles(&obj_chk, CompiledRoleMask::current(), &[]).expect("obj roles");
  Runtime::new()
    .expect("rt chk obj")
    .block_on(boxed(assert_no_worker_objects(&obj_chk, obj_roles)));

  drop(st_stop);
  st_h.join().unwrap().unwrap();
  for d in [dir, seed_dir, cron_dir] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[cfg(feature = "worker_workerd")]
#[test]
fn if15_worker_only_role_skips_cron_polling() {
  let dir = unique_dir("worker_role");
  let mut worker_cfg = base_cfg(&dir, vec![NodeRole::Worker], 1);
  worker_cfg.engine.shared.data_dir = None;
  worker_cfg.node.peer_listen = None;
  worker_cfg.node.kv_peer_li = vec![free_peer_block()];
  worker_cfg.node.obj_peer_li = vec![free_peer_block()];

  let worker_roles =
    validate_node_roles(&worker_cfg, CompiledRoleMask::current(), &[]).expect("worker roles");
  assert!(worker_roles.worker && !worker_roles.cron);

  let storage_cfg = base_cfg(
    &dir,
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus],
    1,
  );
  let (kv_addr, obj_addr, st_stop, st_h) = start_dual_core_node(storage_cfg);

  let seed_dir = unique_dir("worker_cron_seed");
  let mut cli_cfg = base_cfg(&seed_dir, vec![NodeRole::Cron], 1);
  cli_cfg.engine.shared.node_id = Some(98);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  Runtime::new()
    .expect("rt worker seed")
    .block_on(boxed(seed_due_cron_job(&cli_cfg, cli_roles)));

  // Worker-only node without Cron role runs for 500ms -> 0 cron runs claimed or polled.
  let w_dir = unique_dir("worker_only");
  let mut w_only_cfg = base_cfg(&w_dir, vec![NodeRole::Worker], 1);
  w_only_cfg.engine.shared.node_id = Some(97);
  w_only_cfg.engine.shared.data_dir = None;
  w_only_cfg.node.peer_listen = None;
  w_only_cfg.node.kv_peer_li = vec![kv_addr];
  w_only_cfg.node.obj_peer_li = vec![obj_addr];
  let w_admin = w_only_cfg.admin_listen;
  let (w_stop, w_rx) = mpmc::null_async();
  let w_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(w_only_cfg, w_rx))
    .unwrap();
  wait_healthz(w_admin);
  std_sleep(Duration::from_millis(500));
  drop(w_stop);
  w_h.join().unwrap().unwrap();

  Runtime::new()
    .expect("rt check 0 runs")
    .block_on(boxed(assert_zero_cron_runs(&cli_cfg, cli_roles)));

  drop(st_stop);
  st_h.join().unwrap().unwrap();
  for d in [dir, seed_dir, w_dir] {
    let _ = fs::remove_dir_all(&d);
  }
}
