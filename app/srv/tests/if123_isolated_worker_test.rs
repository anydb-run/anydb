#![cfg(all(
  feature = "worker_workerd",
  not(feature = "role-sql"),
  not(feature = "role-s3")
))]
//! Isolated trimmed-role regression for a pure worker deployment (`IF123`).
//!
//! The worker node runs with only `worker_workerd` compiled in and connects to
//! independently started KV and Object RPC endpoints. It must deploy two script
//! versions, execute pinned and current triggers, read back each script write,
//! expose no query listeners, and drain every pending request and deploy channel.

#[path = "if123_isolated_worker_test/support.rs"]
mod support;

use core::time::Duration;
use std::{
  env, fs,
  io::{Error as IoError, ErrorKind, Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::{Error as SrvError, Result as SrvResult},
  role::{CompiledRoleMask, NodeRole, ResolvedRoles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use clap_args::clap::Command;
use hio_chan::{CloseHandle, mpmc};
use hlc_clock::HlcTs;
use support::{
  Client, TestResult, join_thread, spawn_kv_service, spawn_obj_service, test_ctx, test_err,
};

fn test_some<T>(opt: Option<T>, what: &str) -> TestResult<T> {
  opt.ok_or_else(|| test_err(what, "missing value"))
}

fn unique_dir(tag: &str) -> TestResult<PathBuf> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-if123-isolated-{tag}-{}-{nonce}",
    process::id()
  ));
  fs::create_dir(&dir).map_err(|err| test_err("create temp dir", err))?;
  Ok(dir)
}

fn free_tcp_port() -> TestResult<u16> {
  let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| test_err("bind tcp", err))?;
  let addr = listener
    .local_addr()
    .map_err(|err| test_err("tcp addr", err))?;
  Ok(addr.port())
}

fn node_cfg(dir: &Path, roles: Vec<NodeRole>) -> TestResult<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .map_err(|err| test_err("default matches", err))?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())
    .map_err(|err| test_err("default daemon cfg", err))?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.admin_uds = None;
  cfg.node_key = None;
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  cfg.node.cluster_id = roles.contains(&NodeRole::Consensus).then_some(1);
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.shard_count = Some(1);
  cfg.node.init_shard_li = Some(vec![0]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.s3_enabled = false;
  cfg.node.s3_listen = None;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn http_req(addr: SocketAddr, raw: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(5)))?;
  stream.write_all(raw.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

fn send_uds_init(sock: &Path, h: &JoinHandle<SrvResult<()>>) -> TestResult<String> {
  let mut conn = None;
  for _ in 0..480 {
    if h.is_finished() {
      return Err(test_err("uds init", "worker exited before admin UDS init"));
    }
    if let Ok(stream) = StdUnixStream::connect(sock) {
      conn = Some(stream);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut s = conn.ok_or_else(|| test_err("uds init", "connect admin UDS failed"))?;
  s.set_read_timeout(Some(Duration::from_secs(12)))
    .map_err(|err| test_err("uds init", err))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  s.read_exact(&mut hdr)
    .map_err(|err| test_err("uds init", err))?;
  let ch_len = decode_uds_frame_len(hdr).map_err(|err| test_err("uds init", err))?;
  let mut ch_buf = vec![0_u8; ch_len];
  s.read_exact(&mut ch_buf)
    .map_err(|err| test_err("uds init", err))?;
  let _challenge: AdminUdsChallenge =
    decode_uds_payload(&ch_buf).map_err(|err| test_err("uds init", err))?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).map_err(|err| test_err("uds init", err))?;
  s.write_all(&frame)
    .map_err(|err| test_err("uds init", err))?;
  s.flush().map_err(|err| test_err("uds init", err))?;
  s.read_exact(&mut hdr)
    .map_err(|err| test_err("uds init", err))?;
  let resp_len = decode_uds_frame_len(hdr).map_err(|err| test_err("uds init", err))?;
  let mut resp_buf = vec![0_u8; resp_len];
  s.read_exact(&mut resp_buf)
    .map_err(|err| test_err("uds init", err))?;
  let parsed: AdminUdsResponse =
    decode_uds_payload(&resp_buf).map_err(|err| test_err("uds init", err))?;
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  test_some(parsed.api_token, "uds init api_token")
}
/// Integration test name executed by the isolated child process.
const TEST_NAME: &str = "if123_isolated_worker_workerd_build_deploys_two_versions_and_drains";
/// Marker env var telling the child process to run the scenario directly.
const CHILD_MARKER: &str = "ANYDB_IF123_ISOLATED_CHILD";
/// Env var carrying the completion marker path written by the child process.
const CHILD_DONE_ENV: &str = "ANYDB_IF123_ISOLATED_DONE";

fn assert_port_closed(addr: SocketAddr) -> TestResult {
  let err = match TcpStream::connect(addr) {
    Ok(_) => {
      return Err(test_err(
        "listener probe",
        format!("{addr} must stay closed"),
      ));
    }
    Err(err) => err,
  };
  assert_eq!(err.kind(), ErrorKind::ConnectionRefused, "{addr}: {err}");
  Ok(())
}

type WorkerNode = (CloseHandle<mpmc::Null>, JoinHandle<SrvResult<()>>);

fn startup_error((stop, handle): WorkerNode, fallback: SrvError) -> SrvError {
  drop(stop);
  match handle.join() {
    Ok(Err(err)) => err,
    Ok(Ok(())) => fallback,
    Err(_) => SrvError::Server(String::from("worker thread failed")),
  }
}

fn wait_healthz(admin: SocketAddr, node: WorkerNode) -> SrvResult<WorkerNode> {
  for _ in 0..120 {
    if node.1.is_finished() {
      break;
    }
    if let Ok(out) = http_req(
      admin,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
    ) && out.starts_with("HTTP/1.1 200")
    {
      return Ok(node);
    }
    std_sleep(Duration::from_millis(40));
  }
  Err(startup_error(
    node,
    SrvError::Server(format!("admin /healthz on {admin} did not become ready")),
  ))
}

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let first = u32::from(chunk[0]);
    let second = match chunk.get(1) {
      Some(byte) => u32::from(*byte),
      None => 0,
    };
    let third = match chunk.get(2) {
      Some(byte) => u32::from(*byte),
      None => 0,
    };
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

fn worker_version_bundle_json(tenant_id: u64, tag: &str) -> String {
  let js = format!(
    "export default {{\n  async trigger(event, env) {{\n    await env.ASSETS.put('pure-{tag}.txt', 'worker-{tag}:' + event.payload);\n    return {{ status: 'ack' }};\n  }},\n}};\n"
  );
  let js_b64 = b64_encode(js.as_bytes());
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{js_b64}\"}}]}}",
    js.len()
  )
}

fn extract_deploy_etag(resp: &str) -> TestResult<&str> {
  let Some(start) = resp.find("\"etag\":\"") else {
    return Err(test_err(
      "deploy etag",
      "deploy response must carry an etag field",
    ));
  };
  let rest = &resp[start + 8..];
  let Some(end) = rest.find('"') else {
    return Err(test_err("deploy etag", "deploy etag must be terminated"));
  };
  let etag = &rest[..end];
  assert!(!etag.is_empty(), "deploy etag must not be empty: {resp}");
  Ok(etag)
}

fn deploy_worker_http(admin: SocketAddr, body: &str, tok: &str) -> TestResult<String> {
  let req = format!(
    "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  let resp = test_ctx(http_req(admin, &req), "deploy http")?;
  assert!(
    resp.starts_with("HTTP/1.1 200 OK") && resp.contains("\"ok\":true"),
    "{resp}"
  );
  Ok(resp)
}

fn run_isolated_child() -> TestResult {
  let marker_dir = unique_dir("marker")?;
  let done_path = marker_dir.join("done");
  let exe = env::current_exe().map_err(|err| test_err("current_exe", err))?;
  let mut child = process::Command::new(exe)
    .arg("--exact")
    .arg(TEST_NAME)
    .env(CHILD_MARKER, "1")
    .env(CHILD_DONE_ENV, &done_path)
    .spawn()
    .map_err(|err| test_err("spawn isolated worker child", err))?;
  let deadline = Instant::now() + Duration::from_secs(300);
  let status = loop {
    match child
      .try_wait()
      .map_err(|err| test_err("wait isolated worker child", err))?
    {
      Some(status) => break status,
      None if Instant::now() >= deadline => {
        let _ = child.kill();
        let _ = child.wait();
        let _ = fs::remove_dir_all(&marker_dir);
        return Err(test_err("isolated worker child", "timed out"));
      }
      None => std_sleep(Duration::from_millis(50)),
    }
  };
  let done = done_path.is_file();
  let _ = fs::remove_dir_all(&marker_dir);
  if !status.success() {
    return Err(test_err("isolated worker child", format!("{status:?}")));
  }
  if !done {
    return Err(test_err(
      "isolated worker child",
      "exited without running the isolated scenario",
    ));
  }
  Ok(())
}

#[test]
fn if123_isolated_worker_workerd_build_deploys_two_versions_and_drains() -> TestResult {
  if env::var_os(CHILD_MARKER).is_some() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.len() != 2 || args[0] != "--exact" || args[1] != TEST_NAME {
      return Err(test_err("isolated worker child", "unexpected invocation"));
    }
    let Some(done_path) = env::var_os(CHILD_DONE_ENV) else {
      return Err(test_err(
        "isolated worker child",
        "missing completion marker",
      ));
    };
    let res = run_isolated_scenario();
    if res.is_ok() {
      fs::write(&done_path, b"ok").map_err(|err| test_err("write completion marker", err))?;
    }
    return res;
  }
  run_isolated_child()
}

fn run_isolated_scenario() -> TestResult {
  let compiled = CompiledRoleMask::current();
  assert!(
    !compiled.sql && !compiled.s3,
    "trimmed worker build must not compile role-sql or role-s3: {compiled:?}"
  );
  assert!(
    compiled.worker,
    "trimmed worker build must expose the worker role: {compiled:?}"
  );
  let (kv_addr, kv_stop, kv_h) = spawn_kv_service()?;
  let (obj_addr, obj_stop, obj_h) = spawn_obj_service()?;

  let worker_dir = unique_dir("worker")?;
  let mut worker_cfg = node_cfg(&worker_dir, vec![NodeRole::Worker])?;
  worker_cfg.engine.shared.node_id = Some(92);
  worker_cfg.engine.shared.data_dir = None;
  worker_cfg.node.peer_listen = None;
  worker_cfg.node.kv_peer_li = vec![kv_addr];
  worker_cfg.node.obj_peer_li = vec![obj_addr];
  let worker_uds = worker_dir.join("admin.sock");
  worker_cfg.admin_uds = Some(worker_uds.clone());
  let worker_admin = worker_cfg.admin_listen;

  let mut closed_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  while closed_pg == worker_admin {
    closed_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  }
  let mut closed_s3 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  while closed_s3 == worker_admin || closed_s3 == closed_pg {
    closed_s3 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  }
  if let Some(pg) = worker_cfg
    .engine_li
    .iter_mut()
    .find(|engine| engine.kind == EngineId::PG)
  {
    pg.enabled = false;
    pg.plain_listen = closed_pg;
    pg.tls_listen = None;
  }
  worker_cfg.node.s3_enabled = false;
  worker_cfg.node.s3_listen = Some(closed_s3);
  let (w_stop, w_rx) = mpmc::null_async();
  let w_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(worker_cfg, w_rx))
    .map_err(|err| test_err("spawn worker node", err))?;
  let tok = send_uds_init(&worker_uds, &w_h)?;
  let (w_stop, w_h) = test_ctx(wait_healthz(worker_admin, (w_stop, w_h)), "worker healthz")?;

  assert_port_closed(closed_pg)?;
  assert_port_closed(closed_s3)?;

  let deploy_v1 = deploy_worker_http(worker_admin, &worker_version_bundle_json(7, "v1"), &tok)?;
  let etag1 = extract_deploy_etag(&deploy_v1)?.to_owned();
  let deploy_v2 = deploy_worker_http(worker_admin, &worker_version_bundle_json(7, "v2"), &tok)?;
  let etag2 = extract_deploy_etag(&deploy_v2)?.to_owned();
  assert_ne!(etag1, etag2, "each deploy must mint a distinct etag");

  let seed_dir = unique_dir("seed")?;
  let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::Worker])?;
  cli_cfg.engine.shared.node_id = Some(91);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  let cli_roles = ResolvedRoles {
    s3: true,
    ..ResolvedRoles::default()
  };

  let mut client = Client::new("rt trigger")?;
  let obj = client.obj(&cli_cfg, cli_roles)?;
  let kv = client.kv(&cli_cfg, cli_roles, 91, Some(obj.clone()))?;
  let tenant = test_some(TenantId::new(7), "tenant")?;
  let mut txn = test_ctx(client.rt.block_on(Box::pin(kv.begin(None))), "txn")?;
  let outbox = KvTriggerOutbox::new(kv.clone());
  let specs = [
    (77_u64, b"r1".as_slice(), Some(etag1.as_str())),
    (78, b"r2".as_slice(), None),
  ];
  for (event_id, payload, version) in specs {
    let target_path = test_ctx(FnPath::parse_single(tenant, "ops", version), "target path")?;
    outbox.enqueue_in_txn(
      &mut txn,
      &OutboxItem {
        event: TriggerEvent {
          event_id,
          source: EngineId::WORKER,
          origin_tenant_id: tenant,
          runner_tenant_id: tenant,
          trace_id: event_id,
          hop_depth: 0,
          truncated: false,
          locator: None,
          source_path: Box::from("manual/if123"),
          event_kind: Box::from("test"),
          ts: HlcTs::new(1_000, 0),
          attempt: 1,
          payload: payload.to_vec(),
        },
        tenant_id: tenant,
        target_path,
        is_alert_rule: false,
        next_attempt_ms: 1_000,
        max_attempts: 3,
        base_backoff_ms: 100,
      },
    )?;
  }
  let mut probe = vec![b's', 8];
  probe.extend_from_slice(&7_u64.to_be_bytes());
  let fence = client
    .rt
    .block_on(Box::pin(async { kv.shard_fence(&probe) }))?;
  client.rt.block_on(Box::pin(txn.commit(&[fence], None)))?;

  let key_v1 = test_ctx(ObjKey::parse("tenant/7/certs/pure-v1.txt"), "key v1")?;
  let key_v2 = test_ctx(ObjKey::parse("tenant/7/certs/pure-v2.txt"), "key v2")?;
  let mut executed = false;
  for _ in 0..80 {
    let got_v1 = client.rt.block_on(Box::pin(obj.get(&key_v1)));
    let got_v2 = client.rt.block_on(Box::pin(obj.get(&key_v2)));
    let pending = client
      .rt
      .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)));
    let ok_v1 = matches!(got_v1, Ok(data) if data.data == b"worker-v1:r1");
    let ok_v2 = matches!(got_v2, Ok(data) if data.data == b"worker-v2:r2");
    if ok_v1 && ok_v2 && matches!(pending, Ok(ref item_li) if item_li.is_empty()) {
      executed = true;
      break;
    }
    outbox.refresh_tenants();
    client
      .rt
      .block_on(Box::pin(hio_exec::sleep(Duration::from_millis(50))));
  }
  assert!(
    executed,
    "isolated pure worker must run pinned v1 and current v2 scripts and read back each write"
  );

  let pending = client
    .rt
    .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)))?;
  assert!(
    pending.is_empty(),
    "no unfinished trigger requests before shutdown: {pending:?}"
  );
  let metrics = http_req(
    worker_admin,
    &format!("GET /metrics HTTP/1.1\r\nHost: {worker_admin}\r\nConnection: close\r\n\r\n"),
  )?;
  assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
  assert!(
    metrics.contains("anydb_conn{state=\"active\"} 0")
      && metrics.contains("anydb_conn{state=\"idle\"} 0"),
    "every connection gauge must read zero before shutdown:\n{metrics}"
  );

  drop(w_stop);
  join_thread(w_h, "join worker")??;

  let deploy_req = format!(
    "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: 2\r\nConnection: close\r\n\r\n{{}}"
  );
  for req in [
    "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".to_owned(),
    deploy_req,
  ] {
    let err = match http_req(worker_admin, &req) {
      Ok(_) => {
        return Err(test_err("admin listener", "must stop after shutdown"));
      }
      Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
  }
  let pending = client
    .rt
    .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)))?;
  assert!(
    pending.is_empty(),
    "no unfinished trigger requests after shutdown: {pending:?}"
  );
  client.drain((outbox, kv, obj))?;

  drop(kv_stop);
  match join_thread(kv_h, "kv service thread")? {
    Ok(()) => {}
    Err(err) => return Err(test_err("kv service", err)),
  }
  drop(obj_stop);
  match join_thread(obj_h, "obj service thread")? {
    Ok(()) => {}
    Err(err) => return Err(test_err("obj service", err)),
  }
  for dir in [worker_dir, seed_dir] {
    let _ = fs::remove_dir_all(&dir);
  }
  Ok(())
}
