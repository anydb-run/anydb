#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use std::{
  env, fs,
  io::{BufRead, BufReader, Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  os::unix::net::UnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_type::EngineId;
#[cfg(all(
  feature = "role-sql",
  feature = "role-cron",
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
use anydb_srv::server::run_topology_until_unpinned;
#[cfg(not(feature = "worker_workerd"))]
use anydb_srv::{app::ServerApp, server::run_generic_topology};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
};
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use anydb_srv::{
  error::Result as SrvResult,
  role::ResolvedRoles,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node_kv::boot_node_kv,
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
use hio_chan::{CloseHandle, mpmc};

fn free_tcp_port() -> u16 {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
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

fn base_cfg_without_dir(roles: Vec<NodeRole>) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

#[test]
fn if123_uncompiled_worker_role_is_rejected_at_startup() {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker]);
  cfg.engine.data_dir = None;
  cfg.node.peer_listen = None;
  cfg.node.kv_peer_li = vec![free_peer_block()];
  cfg.node.obj_peer_li = vec![free_peer_block()];

  let no_worker_mask = CompiledRoleMask {
    worker: false,
    ..CompiledRoleMask::current()
  };
  let mask_err = validate_node_roles(&cfg, no_worker_mask, &[])
    .expect_err("uncompiled worker role must fail validation");
  assert!(mask_err.to_string().contains("worker"), "{mask_err}");

  #[cfg(not(feature = "worker_workerd"))]
  {
    assert!(!CompiledRoleMask::current().worker);
    let err = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])
      .expect_err("missing worker runtime must fail validate_node_roles");
    assert!(err.to_string().contains("worker"), "{err}");

    let app_err = ServerApp::empty()
      .with_config(cfg.clone())
      .run()
      .expect_err("ServerApp::run must reject worker role without compiled runtime");
    assert!(app_err.to_string().contains("worker"), "{app_err}");

    let gen_err = run_generic_topology(cfg)
      .expect_err("generic topology must reject worker role without compiled runtime");
    assert!(gen_err.to_string().contains("worker"), "{gen_err}");
  }
}

#[test]
fn if123_worker_role_requires_kv_and_obj_backends() {
  let mut cfg = base_cfg_without_dir(vec![NodeRole::Worker]);
  cfg.engine.data_dir = None;
  cfg.node.peer_listen = None;
  let mask = CompiledRoleMask {
    worker: true,
    kv: true,
    obj: true,
    ..CompiledRoleMask::current()
  };

  let err_no_backends =
    validate_node_roles(&cfg, mask, &[]).expect_err("worker role without KV and Obj must fail");
  assert!(
    err_no_backends.to_string().contains("KV"),
    "{err_no_backends}"
  );

  cfg.node.kv_peer_li = vec![free_peer_block()];
  let err_no_obj =
    validate_node_roles(&cfg, mask, &[]).expect_err("worker role without Obj backend must fail");
  assert!(err_no_obj.to_string().contains("Object"), "{err_no_obj}");

  cfg.node.obj_peer_li = vec![free_peer_block()];
  let roles = validate_node_roles(&cfg, mask, &[]).expect("worker with kv+obj peers valid");
  assert!(roles.worker && !roles.sql && !roles.cron);
}

#[cfg(feature = "role-consensus")]
const TEST_ADMIN_TOKEN: &str = "anydb-rl10-07-test-admin-token";

#[cfg(feature = "role-consensus")]
fn admin_token() -> String {
  std::env::var("ANYDB_ADMIN_TOKEN")
    .ok()
    .filter(|v| !v.is_empty())
    .unwrap_or_else(|| String::from(TEST_ADMIN_TOKEN))
}

#[cfg(feature = "role-consensus")]
fn with_admin_token_env(test_name: &str, body: impl FnOnce()) {
  if std::env::var("ANYDB_ADMIN_TOKEN").is_ok_and(|v| !v.is_empty()) {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
    if let Ok(done_path) = std::env::var("ANYDB_RL10_07_DONE") {
      let _ = std::fs::write(&done_path, if res.is_ok() { "ok" } else { "panic" });
    }
    if let Err(payload) = res {
      std::panic::resume_unwind(payload);
    }
    return;
  }

  let exe = std::env::current_exe().expect("current_exe");
  let nonce = std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let safe_tag: String = test_name
    .chars()
    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
    .collect();
  let done_file = std::env::temp_dir().join(format!(
    "anydb_rl10_07_{safe_tag}_{}_{nonce}.done",
    std::process::id()
  ));
  let _ = std::fs::remove_file(&done_file);
  let rt = hio::Runtime::new().expect("hio runtime");
  rt.block_on(async {
    use hio::proc::{ProcSpawnDriver, SpawnOpt, StdioMode};
    use hio_trait::PathView;

    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(test_name.as_bytes()),
    ];
    let env_li = [
      (
        PathView::new(b"ANYDB_ADMIN_TOKEN"),
        PathView::new(TEST_ADMIN_TOKEN.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_RL10_07_DONE"),
        PathView::from(done_file.as_path()),
      ),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Inherit)
      .with_stderr(StdioMode::Inherit);
    let _child = hio::current_driver()
      .proc_spawn(PathView::from(exe.as_path()), &opt, &[])
      .expect("spawn child test");
  });
  let mut outcome = None;
  for _ in 0..3600 {
    if let Ok(raw) = std::fs::read_to_string(&done_file) {
      outcome = Some(raw);
      break;
    }
    std::thread::sleep(core::time::Duration::from_millis(50));
  }
  let _ = std::fs::remove_file(&done_file);
  assert_eq!(
    outcome.as_deref(),
    Some("ok"),
    "test {test_name} with ANYDB_ADMIN_TOKEN failed: outcome={outcome:?}"
  );
}

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
mod assembly {
  #[cfg(all(feature = "role-sql", feature = "role-cron"))]
  use anydb_cron_sched::KvCronStore;
  use anydb_net::Shutdown;
  #[cfg(all(feature = "role-sql", feature = "role-cron"))]
  use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronRunStatus, CronStore};
  #[cfg(feature = "worker_workerd")]
  use anydb_spi_kv::{KvStore, KvTxn};
  #[cfg(feature = "worker_workerd")]
  use anydb_spi_obj::{ObjKey, ObjStore};
  #[cfg(feature = "worker_workerd")]
  use anydb_spi_type::TenantId;
  #[cfg(all(feature = "role-sql", feature = "role-cron"))]
  use anydb_spi_type::{JobId, TenantId as CronTenantId};
  #[cfg(any(
    feature = "worker_workerd",
    all(feature = "role-sql", feature = "role-cron")
  ))]
  use anydb_worker_trigger::{KvTriggerOutbox, TriggerErr, TriggerOutbox};

  use super::*;

  fn unique_dir(tag: &str) -> PathBuf {
    let seq = free_tcp_port();
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!(
      "anydb-if122-123-{tag}-{}-{nonce}-{seq}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
  }

  fn node_cfg(dir: &Path, roles: Vec<NodeRole>) -> DaemonCfg {
    let mut cfg = base_cfg_without_dir(roles);
    cfg.conf_dir = dir.to_path_buf();
    cfg.engine.data_dir = Some(dir.to_path_buf());
    cfg.node.peer_listen = Some(free_peer_block());
    cfg
  }

  fn send_uds_init(sock: &Path, h: &JoinHandle<SrvResult<()>>) {
    let mut stream = None;
    for _ in 0..200 {
      assert!(
        !h.is_finished(),
        "node thread exited early before creating admin UDS {}",
        sock.display()
      );
      if let Ok(conn) = UnixStream::connect(sock) {
        stream = Some(conn);
        break;
      }
      std_sleep(Duration::from_millis(25));
    }
    let conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
    conn
      .set_read_timeout(Some(Duration::from_secs(3)))
      .expect("uds timeout");
    let mut writer = conn.try_clone().expect("clone uds");
    let mut reader = BufReader::new(conn);
    let mut challenge_line = String::new();
    reader
      .read_line(&mut challenge_line)
      .expect("read challenge");
    let _challenge: AdminUdsChallenge =
      sonic_rs::from_str(challenge_line.trim()).expect("decode challenge");
    let req = AdminUdsRequest::Init {
      admin_user: String::from("admin"),
      password: String::from("TestPassw0rd!"),
      engine_mask: u64::MAX,
    };
    let mut payload = sonic_rs::to_string(&req).expect("encode init");
    payload.push('\n');
    writer.write_all(payload.as_bytes()).expect("write init");
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).expect("read init resp");
    let resp: AdminUdsResponse = sonic_rs::from_str(resp_line.trim()).expect("decode init resp");
    assert!(resp.ok, "UDS Init failed: {resp:?}");
  }

  fn http_req(addr: SocketAddr, raw: &str) -> Result<String, IoError> {
    let mut s = TcpStream::connect(addr)?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.write_all(raw.as_bytes())?;
    let _ = s.shutdown(StdShutdown::Write);
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    Ok(out)
  }

  fn wait_healthz(admin: SocketAddr) {
    for _ in 0..120 {
      if let Ok(out) = http_req(
        admin,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
      ) && out.starts_with("HTTP/1.1 200")
      {
        return;
      }
      std_sleep(Duration::from_millis(40));
    }
    panic!("admin /healthz on {admin} did not become ready");
  }

  type StorageNodeHandle = (
    SocketAddr,
    SocketAddr,
    SocketAddr,
    CloseHandle<mpmc::Null>,
    JoinHandle<SrvResult<()>>,
  );

  fn start_storage_node(dir: &Path) -> StorageNodeHandle {
    let mut cfg = node_cfg(dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]);
    let peer_base = cfg.node.peer_listen.expect("peer_listen");
    let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
    let admin = cfg.admin_listen;
    let sock_path = PathBuf::from(format!(
      "/tmp/anydb-if122-{}-{}.sock",
      process::id(),
      admin.port()
    ));
    let _ = fs::remove_file(&sock_path);
    cfg.admin_uds = Some(sock_path.clone());
    let (stop_tx, stop_rx) = mpmc::null_async();
    let h = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
      .expect("spawn storage");
    send_uds_init(&sock_path, &h);
    let _ = fs::remove_file(&sock_path);
    wait_healthz(admin);
    (peer_base, obj_addr, admin, stop_tx, h)
  }

  #[cfg(feature = "worker_workerd")]
  fn deploy_worker_http(admin: SocketAddr, body: &str) -> String {
    let tok = admin_token();
    let req = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
      body.len()
    );
    let resp = http_req(admin, &req).expect("deploy http");
    assert!(
      resp.starts_with("HTTP/1.1 200 OK") && resp.contains("\"ok\":true"),
      "{resp}"
    );
    resp
  }

  #[cfg(feature = "worker_workerd")]
  fn b64_encode(raw: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
    for chunk in raw.chunks(3) {
      let first = u32::from(chunk[0]);
      let second = u32::from(*chunk.get(1).unwrap_or(&0));
      let third = u32::from(*chunk.get(2).unwrap_or(&0));
      let triple = (first << 16) | (second << 8) | third;
      out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
      out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
      out.push(if chunk.len() > 1 {
        TABLE[((triple >> 6) & 0x3f) as usize] as char
      } else {
        '='
      });
      out.push(if chunk.len() > 2 {
        TABLE[(triple & 0x3f) as usize] as char
      } else {
        '='
      });
    }
    out
  }

  #[cfg(feature = "worker_workerd")]
  fn worker_bundle_json(tenant_id: u64, cron_li: &str) -> String {
    const JS_CODE: &[u8] = b"export default {\n  async scheduled(ctrl, env) {\n    await env.ASSETS.put('sched.txt', 'cron-ok');\n  },\n  async trigger(event, env) {\n    await env.ASSETS.put('pure.txt', 'worker-ok:' + event.payload);\n    return { status: 'ack' };\n  },\n};\n";
    let js_b64 = b64_encode(JS_CODE);
    format!(
      "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
       \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
       \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
       \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
       \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{js_b64}\"}}]}}",
      JS_CODE.len()
    )
  }

  #[test]
  fn if123_disabled_worker_exposes_zero_deploy_channel() {
    with_admin_token_env(
      "assembly::if123_disabled_worker_exposes_zero_deploy_channel",
      || {
        let dir = unique_dir("disabled_worker");
        let (_kv_addr, _obj_addr, admin, st_stop, st_h) = start_storage_node(&dir);
        let body = "{}";
        let tok = admin_token();
        let req = format!(
          "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
          body.len()
        );
        let resp = http_req(admin, &req).expect("deploy disabled");
        assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
        assert!(resp.contains("worker feature disabled"), "{resp}");
        drop(st_stop);
        st_h.join().unwrap().unwrap();
        let _ = fs::remove_dir_all(&dir);
      },
    );
  }

  #[cfg(all(feature = "role-sql", feature = "role-cron"))]
  fn is_transient_lock_err(msg: &str) -> bool {
    msg.contains("key locked") || msg.contains("transaction conflict")
  }

  #[cfg(all(feature = "role-sql", feature = "role-cron"))]
  #[test]
  fn if122_sql_plus_cron_without_workerd_claims_enqueues_and_rejects_unexecutable_action() {
    let storage_dir = unique_dir("if122_store");
    let (kv_addr, _obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

    let seed_dir = unique_dir("if122_seed");
    let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::Cron]);
    cli_cfg.engine.node_id = Some(98);
    cli_cfg.engine.data_dir = None;
    cli_cfg.node.peer_listen = None;
    cli_cfg.node.kv_peer_li = vec![kv_addr];
    let cli_roles = ResolvedRoles {
      cron: true,
      ..ResolvedRoles::default()
    };

    let job_ok = JobId::new(101).unwrap();
    let job_bad = JobId::new(102).unwrap();
    let job_idle = JobId::new(103).unwrap();

    // 1. SQL + Cron node (no worker role) claims due WorkerFn once, writes outbox, and marks DbCmd Failed.
    hio::Runtime::new().expect("rt seed").block_on(async {
      let stop = Shutdown::new();
      let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
        .await
        .expect("kv");
      let kv = kv_opt.expect("kv");
      let cron_store = KvCronStore::new(kv);
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
      cron_store
        .upsert_job(CronJobMeta {
          job_id: job_ok,
          tenant_id: CronTenantId::ROOT,
          name: Box::from("if122-sql-cron-ok"),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from("ops/__scheduled"),
            payload: b"if122-sql-payload".to_vec(),
          },
          enabled: true,
          next_fire_sec: now_sec.saturating_sub(60),
        })
        .await
        .expect("upsert ok job");
      cron_store
        .upsert_job(CronJobMeta {
          job_id: job_bad,
          tenant_id: CronTenantId::ROOT,
          name: Box::from("if122-sql-cron-bad"),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::DbCmd {
            db_name: Box::from("postgres"),
            cmd: Box::from("SELECT 1"),
          },
          enabled: true,
          next_fire_sec: now_sec.saturating_sub(60),
        })
        .await
        .expect("upsert bad job");
      stop.trigger();
      for h in kv_hs {
        let _ = h.await;
      }
    });

    let sql_dir = unique_dir("if122_sql_cron");
    let pg_port = free_tcp_port();
    let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), pg_port);
    let mut sql_cfg = node_cfg(&sql_dir, vec![NodeRole::Sql, NodeRole::Cron]);
    sql_cfg.engine.node_id = Some(95);
    sql_cfg.engine.data_dir = None;
    sql_cfg.engine.worker_core_cnt = 2;
    sql_cfg.node.peer_listen = None;
    sql_cfg.node.kv_peer_li = vec![kv_addr];
    sql_cfg.engine.plain_listen = Some(pg_listen);
    if let Some(pg) = sql_cfg
      .engine_li
      .iter_mut()
      .find(|e| e.kind == EngineId::PG)
    {
      pg.enabled = true;
      pg.plain_listen = pg_listen;
    }
    let sql_admin = sql_cfg.admin_listen;
    let (sql_stop, sql_rx) = mpmc::null_async();
    let sql_h = ThreadBuilder::new()
      .spawn(move || run_topology_until_unpinned(sql_cfg, sql_rx))
      .expect("spawn sql+cron");
    wait_healthz(sql_admin);
    assert!(
      TcpStream::connect(pg_listen).is_ok(),
      "PG listener must be active on sql+cron node"
    );

    hio::Runtime::new().expect("rt sample").block_on(async {
      let stop = Shutdown::new();
      let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
        .await
        .expect("kv");
      let kv = kv_opt.expect("kv");
      let cron_store = KvCronStore::new(kv.clone());
      let outbox = KvTriggerOutbox::new(kv);
      let mut done = false;
      for _ in 0..80 {
        let ok_runs = match cron_store
          .list_run(CronTenantId::ROOT, job_ok, None, 10)
          .await
        {
          Ok(r) => r,
          Err(CronErr::KeyLocked) => continue,
          Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
          Err(e) => panic!("list_run ok err: {e}"),
        };
        let bad_runs = match cron_store
          .list_run(CronTenantId::ROOT, job_bad, None, 10)
          .await
        {
          Ok(r) => r,
          Err(CronErr::KeyLocked) => continue,
          Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
          Err(e) => panic!("list_run bad err: {e}"),
        };
        let out_items = match outbox.poll_ready(u64::MAX, 10).await {
          Ok(it) => it,
          Err(TriggerErr::Store(m)) if is_transient_lock_err(&m) => continue,
          Err(e) => panic!("poll_ready err: {e}"),
        };
        let out_matched = out_items
          .iter()
          .any(|it| it.event.payload == b"if122-sql-payload");
        if ok_runs.iter().any(|r| r.status == CronRunStatus::Succeeded)
          && bad_runs.iter().any(|r| r.status == CronRunStatus::Failed)
          && out_matched
        {
          done = true;
          break;
        }
        if !out_matched {
          outbox.refresh_tenants();
        }
        hio_exec::sleep(Duration::from_millis(50)).await;
      }
      assert!(
        done,
        "sql+cron node must claim WorkerFn once into outbox and mark unexecutable DbCmd failed"
      );
      stop.trigger();
      for h in kv_hs {
        let _ = h.await;
      }
    });

    drop(sql_stop);
    sql_h.join().unwrap().unwrap();

    // Verify exact single run & single outbox delivery after background node drained.
    hio::Runtime::new().expect("rt verify").block_on(async {
      let stop = Shutdown::new();
      let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
        .await
        .expect("kv");
      let kv = kv_opt.expect("kv");
      let cron_store = KvCronStore::new(kv.clone());
      let ok_runs = cron_store
        .list_run(CronTenantId::ROOT, job_ok, None, 10)
        .await
        .expect("ok runs");
      assert_eq!(
        ok_runs.len(),
        1,
        "expected exactly 1 run for due job: {ok_runs:?}"
      );
      assert_eq!(ok_runs[0].status, CronRunStatus::Succeeded);

      let bad_runs = cron_store
        .list_run(CronTenantId::ROOT, job_bad, None, 10)
        .await
        .expect("bad runs");
      assert_eq!(
        bad_runs.len(),
        1,
        "expected 1 run for bad job: {bad_runs:?}"
      );
      assert_eq!(bad_runs[0].status, CronRunStatus::Failed);

      let items = KvTriggerOutbox::new(kv)
        .poll_ready(u64::MAX, 10)
        .await
        .expect("outbox");
      let matched: Vec<_> = items
        .iter()
        .filter(|it| it.event.payload == b"if122-sql-payload")
        .collect();
      assert_eq!(
        matched.len(),
        1,
        "expected exactly 1 outbox item: {matched:?}"
      );
      assert_eq!(matched[0].event.source_path.as_ref(), "cron/schedule");

      // 2. SQL without Cron role must perform 0 cron polls.
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
      cron_store
        .upsert_job(CronJobMeta {
          job_id: job_idle,
          tenant_id: CronTenantId::ROOT,
          name: Box::from("if122-sql-no-cron"),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from("ops/__scheduled"),
            payload: b"idle".to_vec(),
          },
          enabled: true,
          next_fire_sec: now_sec.saturating_sub(60),
        })
        .await
        .expect("upsert idle job");
      stop.trigger();
      for h in kv_hs {
        let _ = h.await;
      }
    });

    let nocron_dir = unique_dir("if122_sql_nocron");
    let nocron_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
    let mut nocron_cfg = node_cfg(&nocron_dir, vec![NodeRole::Sql]);
    nocron_cfg.engine.node_id = Some(94);
    nocron_cfg.engine.data_dir = None;
    nocron_cfg.node.peer_listen = None;
    nocron_cfg.node.kv_peer_li = vec![kv_addr];
    nocron_cfg.engine.plain_listen = Some(nocron_pg);
    if let Some(pg) = nocron_cfg
      .engine_li
      .iter_mut()
      .find(|e| e.kind == EngineId::PG)
    {
      pg.enabled = true;
      pg.plain_listen = nocron_pg;
    }
    let nocron_admin = nocron_cfg.admin_listen;
    let (nc_stop, nc_rx) = mpmc::null_async();
    let nc_h = ThreadBuilder::new()
      .spawn(move || run_topology_until_unpinned(nocron_cfg, nc_rx))
      .expect("spawn sql nocron");
    wait_healthz(nocron_admin);
    std_sleep(Duration::from_millis(500));
    drop(nc_stop);
    nc_h.join().unwrap().unwrap();

    hio::Runtime::new()
      .expect("rt verify nocron")
      .block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
          .await
          .expect("kv");
        let kv = kv_opt.expect("kv");
        let runs = KvCronStore::new(kv)
          .list_run(CronTenantId::ROOT, job_idle, None, 10)
          .await
          .expect("list idle");
        assert!(
          runs.is_empty(),
          "sql without cron role must not poll cron jobs: {runs:?}"
        );
        stop.trigger();
        for h in kv_hs {
          let _ = h.await;
        }
      });

    drop(st_stop);
    st_h.join().unwrap().unwrap();
    for d in [storage_dir, seed_dir, sql_dir, nocron_dir] {
      let _ = fs::remove_dir_all(&d);
    }
  }

  #[cfg(feature = "worker_workerd")]
  #[test]
  fn if123_pure_worker_without_sql_deploys_executes_and_drains() {
    with_admin_token_env(
      "assembly::if123_pure_worker_without_sql_deploys_executes_and_drains",
      || {
        use anydb_spi_worker::{FnPath, TriggerEvent};
        use anydb_srv::server::node::boot_node_obj;
        use anydb_worker_trigger::OutboxItem;
        use hlc_clock::HlcTs;

        let storage_dir = unique_dir("if123_pure_store");
        let (kv_addr, obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

        let w_dir = unique_dir("if123_pure_worker");
        let unused_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
        let mut w_cfg = node_cfg(&w_dir, vec![NodeRole::Worker]);
        w_cfg.engine.node_id = Some(92);
        w_cfg.engine.data_dir = None;
        w_cfg.node.peer_listen = None;
        w_cfg.node.kv_peer_li = vec![kv_addr];
        w_cfg.node.obj_peer_li = vec![obj_addr];
        w_cfg.engine.plain_listen = Some(unused_pg);
        let w_admin = w_cfg.admin_listen;
        let (w_stop, w_rx) = mpmc::null_async();
        let w_h = ThreadBuilder::new()
          .spawn(move || run_generic_topology_until_unpinned(w_cfg, w_rx))
          .expect("spawn pure worker");
        wait_healthz(w_admin);
        assert!(
          TcpStream::connect(unused_pg).is_err(),
          "pure worker node must open 0 PG listeners"
        );

        let deploy_resp = deploy_worker_http(w_admin, &worker_bundle_json(7, "[]"));
        assert!(deploy_resp.contains("\"etag\":\""), "{deploy_resp}");

        let seed_dir = unique_dir("if123_pure_seed");
        let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3]);
        cli_cfg.engine.node_id = Some(91);
        cli_cfg.engine.data_dir = None;
        cli_cfg.node.peer_listen = None;
        cli_cfg.node.kv_peer_li = vec![kv_addr];
        cli_cfg.node.obj_peer_li = vec![obj_addr];
        cli_cfg.node.s3_listen = Some(SocketAddr::new(
          IpAddr::V4(Ipv4Addr::LOCALHOST),
          free_tcp_port(),
        ));
        let cli_roles = ResolvedRoles {
          s3: true,
          ..ResolvedRoles::default()
        };

        hio::Runtime::new().expect("rt trigger").block_on(async {
          let stop = Shutdown::new();
          let (obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
            .await
            .expect("obj");
          let obj = obj_opt.expect("obj store");
          let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 91, 0, Some(obj.clone()), &stop)
            .await
            .expect("kv");
          let kv = kv_opt.expect("kv");

          let t7 = TenantId::new(7).unwrap();
          let mut txn = kv.begin(None).await.expect("txn");
          let outbox = KvTriggerOutbox::new(kv.clone());
          outbox
            .enqueue_in_txn(
              &mut txn,
              &OutboxItem {
                event: TriggerEvent {
                  event_id: 77,
                  source: EngineId::WORKER,
                  origin_tenant_id: t7,
                  runner_tenant_id: t7,
                  trace_id: 77,
                  hop_depth: 0,
                  truncated: false,
                  locator: None,
                  source_path: Box::from("manual/if123"),
                  event_kind: Box::from("test"),
                  ts: HlcTs::new(1_000, 0),
                  attempt: 1,
                  payload: b"v1".to_vec(),
                },
                tenant_id: t7,
                target_path: FnPath::parse_single(t7, "ops", None).unwrap(),
                is_alert_rule: false,
                next_attempt_ms: 1_000,
                max_attempts: 3,
                base_backoff_ms: 100,
              },
            )
            .expect("enqueue");
          let mut probe = vec![b's', 8];
          probe.extend_from_slice(&7_u64.to_be_bytes());
          let fence = kv.shard_fence(&probe).expect("fence");
          txn.commit(&[fence], None).await.expect("commit");

          let key = ObjKey::parse("tenant/7/certs/pure.txt").unwrap();
          let mut executed = false;
          for _ in 0..80 {
            if let Ok(data) = obj.get(&key).await
              && data.data == b"worker-ok:v1"
            {
              executed = true;
              break;
            }
            hio_exec::sleep(Duration::from_millis(50)).await;
          }
          assert!(
            executed,
            "pure role-worker without role-sql must execute JS worker bundle"
          );
          stop.trigger();
          for h in kv_hs {
            let _ = h.await;
          }
        });

        drop(w_stop);
        w_h.join().unwrap().unwrap();
        assert!(
          http_req(
            w_admin,
            "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
          )
          .is_err()
        );

        drop(st_stop);
        st_h.join().unwrap().unwrap();
        for d in [storage_dir, w_dir, seed_dir] {
          let _ = fs::remove_dir_all(&d);
        }
      },
    );
  }

  #[cfg(all(
    feature = "worker_workerd",
    feature = "role-sql",
    feature = "role-cron"
  ))]
  #[test]
  fn if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled() {
    with_admin_token_env(
      "assembly::if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled",
      || {
        use anydb_spi_obj::{ObjKey, ObjStore};
        use anydb_srv::server::node::boot_node_obj;

        let storage_dir = unique_dir("if122_coloc_store");
        let (kv_addr, obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

        let sql_dir = unique_dir("if122_coloc_sql");
        let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
        let mut cfg = node_cfg(
          &sql_dir,
          vec![NodeRole::Sql, NodeRole::Cron, NodeRole::Worker],
        );
        cfg.engine.node_id = Some(90);
        cfg.engine.data_dir = None;
        cfg.engine.worker_core_cnt = 2;
        cfg.node.peer_listen = None;
        cfg.node.kv_peer_li = vec![kv_addr];
        cfg.node.obj_peer_li = vec![obj_addr];
        cfg.engine.plain_listen = Some(pg_listen);
        if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
          pg.enabled = true;
          pg.plain_listen = pg_listen;
        }
        let admin = cfg.admin_listen;
        let (stop_tx, stop_rx) = mpmc::null_async();
        let h = ThreadBuilder::new()
          .spawn(move || run_topology_until_unpinned(cfg, stop_rx))
          .expect("spawn colocated sql+cron+worker");
        wait_healthz(admin);
        assert!(TcpStream::connect(pg_listen).is_ok());

        deploy_worker_http(admin, &worker_bundle_json(7, "[]"));

        let seed_dir = unique_dir("if122_coloc_chk");
        let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3]);
        cli_cfg.engine.node_id = Some(89);
        cli_cfg.engine.data_dir = None;
        cli_cfg.node.peer_listen = None;
        cli_cfg.node.kv_peer_li = vec![kv_addr];
        cli_cfg.node.obj_peer_li = vec![obj_addr];
        cli_cfg.node.s3_listen = Some(SocketAddr::new(
          IpAddr::V4(Ipv4Addr::LOCALHOST),
          free_tcp_port(),
        ));
        let cli_roles = ResolvedRoles {
          s3: true,
          ..ResolvedRoles::default()
        };
        let job_coloc = JobId::new(201).unwrap();
        let tid7 = CronTenantId::new(7).unwrap();

        hio::Runtime::new().expect("rt check").block_on(async {
          let stop = Shutdown::new();
          let (obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
            .await
            .expect("obj");
          let obj = obj_opt.expect("obj");
          let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 89, 0, Some(obj.clone()), &stop)
            .await
            .expect("kv");
          let kv = kv_opt.expect("kv");
          let cron_store = KvCronStore::new(kv);
          let now_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
          cron_store
            .upsert_job(CronJobMeta {
              job_id: job_coloc,
              tenant_id: tid7,
              name: Box::from("if122-coloc-job"),
              expr: Box::from("* * * * *"),
              tz_offset_sec: 0,
              action: CronAction::WorkerFn {
                target: Box::from("ops/__scheduled"),
                payload: Vec::new(),
              },
              enabled: true,
              next_fire_sec: now_sec.saturating_sub(60),
            })
            .await
            .expect("upsert coloc cron");

          let key = ObjKey::parse("tenant/7/certs/sched.txt").unwrap();
          let mut ran = false;
          for _ in 0..80 {
            if let Ok(data) = obj.get(&key).await
              && data.data == b"cron-ok"
            {
              ran = true;
              break;
            }
            hio_exec::sleep(Duration::from_millis(50)).await;
          }
          assert!(
            ran,
            "colocated sql+cron+worker must execute scheduled handler"
          );
          let runs = cron_store
            .list_run(tid7, job_coloc, None, 10)
            .await
            .expect("list coloc runs");
          assert_eq!(
            runs.len(),
            1,
            "expected exactly 1 run on multi-core colocated node: {runs:?}"
          );
          assert_eq!(runs[0].status, CronRunStatus::Succeeded);
          stop.trigger();
          for kh in kv_hs {
            let _ = kh.await;
          }
        });

        drop(stop_tx);
        h.join().unwrap().unwrap();
        drop(st_stop);
        st_h.join().unwrap().unwrap();
        for d in [storage_dir, sql_dir, seed_dir] {
          let _ = fs::remove_dir_all(&d);
        }
      },
    );
  }
}

#[cfg(feature = "role-consensus")]
#[test]
fn if122_pure_consensus_mounts_witness_http_status() {
  with_admin_token_env("if122_pure_consensus_mounts_witness_http_status", || {
    use core::time::Duration;
    use std::{
      env, fs,
      io::{Read, Write},
      net::{Shutdown as StdShutdown, TcpStream},
      process,
      thread::{Builder as ThreadBuilder, sleep as std_sleep},
      time::{SystemTime, UNIX_EPOCH},
    };

    use anydb_srv::server::run_generic_topology_until_unpinned;
    use hio_chan::mpmc;

    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!(
      "anydb-pure-cons-{}-{nonce}-{}",
      process::id(),
      free_tcp_port()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    let mut cfg = base_cfg_without_dir(vec![NodeRole::Consensus]);
    cfg.conf_dir = dir.clone();
    cfg.engine.data_dir = Some(dir.clone());
    cfg.node.peer_listen = Some(free_peer_block());
    let admin = cfg.admin_listen;
    let (stop_tx, stop_rx) = mpmc::null_async();
    let h = ThreadBuilder::new()
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
      .expect("spawn");
    let mut body = String::new();
    for _ in 0..120 {
      assert!(!h.is_finished(), "pure consensus node exited early");
      if let Ok(mut s) = TcpStream::connect(admin) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
        let tok = admin_token();
        let _ = s.write_all(
        format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        )
        .as_bytes(),
      );
        let _ = s.shutdown(StdShutdown::Write);
        let mut out = String::new();
        if s.read_to_string(&mut out).is_ok() && !out.is_empty() {
          body = out;
          if body.starts_with("HTTP/1.1 200") {
            break;
          }
        }
      }
      std_sleep(Duration::from_millis(40));
    }
    assert!(
      body.starts_with("HTTP/1.1 200"),
      "pure role-consensus /api/v1/witness/status failed: {body}"
    );
    drop(stop_tx);
    h.join().unwrap().unwrap();
    let _ = fs::remove_dir_all(&dir);
  });
}

#[cfg(feature = "role-kv")]
#[test]
fn if185_cache_budget_probes_once_in_startup_plan_and_caps_total() {
  use core::cell::Cell;

  use anydb_srv::server::node_kv::{KvNodeMesh, plan_cache_budget};

  const MIB: usize = 1024 * 1024;
  const GIB: u64 = 1024 * 1024 * 1024;

  // 1, 4, 64 selected cores each run the probe at most once during planning.
  for cores in [1_usize, 4, 64] {
    let probe_cnt = Cell::new(0_usize);
    let mesh = KvNodeMesh::new_with_mem_probe(cores, cores as u32, || {
      probe_cnt.set(probe_cnt.get() + 1);
      Some(4 * GIB)
    });
    assert_eq!(
      probe_cnt.get(),
      1,
      "planning must probe memory at most once for {cores} cores"
    );
    let budget = mesh
      .cache_budget()
      .expect("4 GiB across selected cores is valid");
    let total_dram = budget.dram_cap.saturating_mul(cores);
    assert!(
      total_dram <= usize::try_from(GIB).unwrap(),
      "total DRAM budget {total_dram} exceeded 1 GiB for {cores} cores"
    );
  }

  // Simulated 4 GiB / 64 cores yields 16 MiB/core (1 GiB total), never inflated to 64 MiB/core (4 GiB total).
  let b64 = plan_cache_budget(64, Some(4 * GIB)).expect("4 GiB / 64 cores valid");
  assert_eq!(b64.dram_cap, 16 * MIB);
  assert_eq!(b64.dram_cap * 64, 1024 * MIB);

  // Insufficient total memory for 64 cores returns diagnosable error instead of exceeding total/4.
  let err_low = plan_cache_budget(64, Some(512 * 1024 * 1024))
    .expect_err("512 MiB across 64 cores below minimum per-core cache budget must reject");
  assert!(
    err_low.contains("below minimum KV cache budget"),
    "{err_low}"
  );

  // Probe failure refuses silent budget expansion.
  let probe_fail_cnt = Cell::new(0_usize);
  let fail_mesh = KvNodeMesh::new_with_mem_probe(4, 4, || {
    probe_fail_cnt.set(probe_fail_cnt.get() + 1);
    None
  });
  assert_eq!(probe_fail_cnt.get(), 1);
  let err_probe = fail_mesh
    .cache_budget()
    .expect_err("probe failure must not silently expand budget");
  assert!(
    err_probe.to_string().contains("memory probe failed"),
    "{err_probe}"
  );
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn if185_worker_core_kv_boot_performs_zero_sync_probes_and_propagates_budget_error() {
  use core::cell::Cell;
  use std::{
    env, fs,
    path::PathBuf,
    process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_net::Shutdown;
  use anydb_srv::server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::boot_node_witness_with_relay,
  };
  use hio::rt::run_each_unpinned_with;

  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir: PathBuf = env::temp_dir().join(format!(
    "anydb-if185-boot-{}-{nonce}-{}",
    process::id(),
    free_tcp_port()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");

  let mut cfg = base_cfg_without_dir(vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]);
  cfg.conf_dir = dir.clone();
  cfg.engine.data_dir = Some(dir.clone());
  cfg.engine.worker_core_cnt = 2;
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  // Failed probe rejects worker core KV boot cleanly before opening region cache.
  let fail_mesh = KvNodeMesh::new_with_mem_probe(1, 2, || None);
  let fail_cfg = cfg.clone();
  hio::Runtime::new().expect("rt fail").block_on(async {
    let stop = Shutdown::new();
    let res = boot_node_kv_with_mesh(
      &fail_cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: None,
        mesh: Some(fail_mesh),
      },
      &stop,
    )
    .await;
    assert!(res.is_err(), "failed memory probe must reject KV boot");
  });

  // 2-core boot consumes the single startup-planned budget with 0 probes inside worker cores.
  let probe_cnt = Cell::new(0_usize);
  let mesh = KvNodeMesh::new_with_mem_probe(2, 2, || {
    probe_cnt.set(probe_cnt.get() + 1);
    Some(4 * 1024 * 1024 * 1024)
  });
  assert_eq!(probe_cnt.get(), 1);

  let out_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        if let Some(wh) =
          boot_node_witness_with_relay(&c, roles, 1, ctx.core_idx, Some(m.witness().clone()), &stop)
            .await
            .map_err(|e| e.to_string())?
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &c,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt,
            mesh: Some(m),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        assert!(kv_opt.is_some());
        hs.extend(khs);
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2-core boot");
  for res in out_li {
    res.expect("worker core kv boot succeeded");
  }
  assert_eq!(probe_cnt.get(), 1);
  let _ = fs::remove_dir_all(&dir);
}
