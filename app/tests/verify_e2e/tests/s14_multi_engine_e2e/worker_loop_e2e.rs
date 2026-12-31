//! Live `route_slug` public-read/CORS checks, S3 notification projection, and `ANYDB_INIT_PASSWORD_FILE` restart checks (`S14`).

use core::{fmt::Display, time::Duration};
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process::{self, Command},
  rc::Rc,
  thread::{self, JoinHandle},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{
  OrgId, RoleId,
  crypto::{hmac_sha256, sha256},
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_pg_engine::{
  AnyDbConfig as PgConfig, CreateRoleSpec, EngineCtx, PgOrgAuth, SharedEngineCfg,
};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret, random_salt};
use anydb_runtime_meta::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, TenantErr, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  DaemonCfg,
  config::EngineCfg,
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    admin_uds::ensure_startup_bootstrap, kv_adapter::NodeKvBackend, node::boot_node_obj,
    node_kv::boot_node_kv, serve,
  },
  service::OutboxEntry,
};
use anydb_tenant::TenantPlane;
use anydb_verify_e2e::{TestResult, VerifyError, message};
use hio::{Runtime, select, signal::ShutdownFlag, spawn_local};
use hio_exec::cold_pin;
use hio_sync::AbortSource;

use super::{pg_wire::PgConn, s3_http};

const LIVE_STACK_BYTE: usize = 16 * 1024 * 1024;
const CAP_S3_READ: u64 = 1;
const INIT_CHILD_ENV: &str = "ANYDB_S14_INIT_CHILD";
const LARGE_OBJECT_BYTE: usize = 20 * 1024;

fn es(err: impl Display) -> String {
  err.to_string()
}

fn decode_bytea_hex(raw: &str) -> Result<Vec<u8>, VerifyError> {
  let hex = raw
    .strip_prefix("\\x")
    .ok_or_else(|| message("bytea cell missing hex prefix"))?;
  let bytes = hex.as_bytes();
  if bytes.len() % 2 != 0 {
    return Err(message("bytea hex has odd length"));
  }
  let nibble = |byte: u8| -> Result<u8, VerifyError> {
    match byte {
      b'0'..=b'9' => Ok(byte - b'0'),
      b'a'..=b'f' => Ok(byte - b'a' + 10),
      b'A'..=b'F' => Ok(byte - b'A' + 10),
      _ => Err(message("invalid bytea hex nibble")),
    }
  };
  let mut out = Vec::with_capacity(bytes.len() / 2);
  let mut idx = 0_usize;
  while idx < bytes.len() {
    let hi = nibble(bytes[idx])?;
    let lo = nibble(bytes[idx + 1])?;
    out.push((hi << 4) | lo);
    idx += 2;
  }
  Ok(out)
}

fn run_with_stack<T, F>(name: &str, f: F) -> Result<T, VerifyError>
where
  T: Send + 'static,
  F: FnOnce() -> Result<T, String> + Send + 'static,
{
  let h = thread::Builder::new()
    .name(String::from(name))
    .stack_size(LIVE_STACK_BYTE)
    .spawn(f)
    .map_err(|e| message(format!("spawn {name}: {e}")))?;
  h.join()
    .map_err(|_| message(format!("{name} panicked")))?
    .map_err(message)
}

struct LiveNode {
  dir: PathBuf,
  flag: ShutdownFlag,
  join: Option<JoinHandle<Result<(), String>>>,
}

impl LiveNode {
  fn shutdown(&mut self) -> Result<(), VerifyError> {
    self.flag.set();
    let Some(join) = self.join.take() else {
      return Ok(());
    };
    match join.join() {
      Ok(Ok(())) => Ok(()),
      Ok(Err(err)) => Err(message(err)),
      Err(_) => Err(message("live node thread panicked during shutdown")),
    }
  }
}

impl Drop for LiveNode {
  fn drop(&mut self) {
    self.flag.set();
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

fn free_tcp_addr() -> Result<SocketAddr, VerifyError> {
  let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| message(format!("bind tcp: {e}")))?;
  listener
    .local_addr()
    .map_err(|e| message(format!("tcp addr: {e}")))
}

fn free_peer_block() -> Result<SocketAddr, VerifyError> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0")
      && let Ok(local) = u0.local_addr()
    {
      let base = local.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err(message("failed to allocate 3 consecutive UDP ports"))
}

fn unique_dir(tag: &str) -> Result<PathBuf, VerifyError> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-s14-wloop-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).map_err(|e| message(e.to_string()))?;
  Ok(dir)
}

fn daemon_cfg(
  dir: &Path,
  data_dir: Option<PathBuf>,
  id: u32,
  pg: Option<SocketAddr>,
  admin: SocketAddr,
  node: NodeRoleCfg,
) -> Result<DaemonCfg, VerifyError> {
  let plain_listen = match pg {
    Some(addr) => addr,
    None => free_tcp_addr()?,
  };
  Ok(DaemonCfg {
    engine: RuntimeAnyDbConfig {
      shared: SharedEngineCfg {
        data_dir,
        node_id: Some(id),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..RuntimeAnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: pg.is_some(),
      plain_listen,
      tls_listen: None,
    }],
    admin_listen: admin,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: dir.to_path_buf(),
    shutdown_grace_ms: 1_000,
    node,
    dir_services: Default::default(),
  })
}

fn spawn_live_node(
  dir: PathBuf,
  pg_addr: SocketAddr,
  s3_addr: SocketAddr,
  admin_addr: SocketAddr,
  peer_addr: SocketAddr,
) -> Result<LiveNode, VerifyError> {
  let node = NodeRoleCfg {
    enabled_role_li: vec![
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::Consensus,
      NodeRole::S3,
      NodeRole::Compact,
    ],
    peer_listen: Some(peer_addr),
    consensus_peer_li: vec![(1, SocketAddr::new(peer_addr.ip(), peer_addr.port() + 2))],
    cluster_id: Some(1),
    s3_listen: Some(s3_addr),
    s3_enabled: true,
    dns_enabled: Some(false),
    mail_enabled: Some(false),
    shard_count: Some(1),
    init_shard_li: Some(vec![0]),
    ..NodeRoleCfg::default()
  };
  let cfg = daemon_cfg(&dir, Some(dir.clone()), 1, Some(pg_addr), admin_addr, node)?;
  let flag = ShutdownFlag::new();
  let thread_flag = flag.clone();
  let join = thread::Builder::new()
    .name(String::from("s14_wloop_node"))
    .stack_size(LIVE_STACK_BYTE)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(es)?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let b_stop = stop.clone();
        let bridge = spawn_local(async move {
          select(b_stop.wait(), thread_flag.wait()).await;
          b_stop.trigger();
        });
        let res = cold_pin(|| serve(cfg, stop.clone())).await;
        stop.trigger();
        let _ = bridge.await;
        res.map_err(es)
      }))
    })
    .map_err(|e| message(format!("spawn live node: {e}")))?;
  Ok(LiveNode {
    dir,
    flag,
    join: Some(join),
  })
}

fn wait_until(
  deadline: Instant,
  what: &str,
  mut check: impl FnMut() -> bool,
) -> Result<(), VerifyError> {
  while !check() {
    if Instant::now() >= deadline {
      return Err(message(format!("timed out waiting for {what}")));
    }
    thread::sleep(Duration::from_millis(100));
  }
  Ok(())
}

fn wait_node_ready(
  admin_addr: SocketAddr,
  pg_addr: SocketAddr,
  s3_addr: SocketAddr,
) -> Result<(), VerifyError> {
  let deadline = Instant::now() + Duration::from_secs(60);
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n");
  wait_until(deadline, "healthz", || {
    s3_http::http_raw(admin_addr, &req)
      .ok()
      .is_some_and(|(s, _)| s == 200)
  })?;
  wait_until(deadline, "PG", || {
    PgConn::connect(pg_addr, "anydb", "secret", "anydb").is_ok()
  })?;
  wait_until(deadline, "S3", || TcpStream::connect(s3_addr).is_ok())
}

fn amz_date_now() -> (String, String) {
  let sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_i64, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
  let (days, rem) = (sec.div_euclid(86_400), sec.rem_euclid(86_400) as u32);
  let z = days + 719_468;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let m = if mp < 10 { mp + 3 } else { mp - 9 };
  let date = format!(
    "{:04}{m:02}{:02}",
    yoe + era * 400 + i64::from(m <= 2),
    doy - (153 * mp + 2) / 5 + 1
  );
  let amz = format!(
    "{date}T{:02}{:02}{:02}Z",
    rem / 3_600,
    (rem % 3_600) / 60,
    rem % 60
  );
  (date, amz)
}

fn http_raw_with_head(
  addr: SocketAddr,
  raw_request: &str,
) -> Result<(u16, String, String), String> {
  let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).map_err(es)?;
  stream
    .set_read_timeout(Some(Duration::from_secs(20)))
    .map_err(es)?;
  stream.write_all(raw_request.as_bytes()).map_err(es)?;
  stream.flush().map_err(es)?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  stream.read_to_end(&mut raw).map_err(es)?;
  let text = String::from_utf8_lossy(&raw);
  let (head, body) = text
    .split_once("\r\n\r\n")
    .ok_or_else(|| String::from("missing HTTP header end"))?;
  let status = head
    .lines()
    .next()
    .and_then(|l| l.split_whitespace().nth(1))
    .and_then(|c| c.parse::<u16>().ok())
    .ok_or_else(|| String::from("bad HTTP status"))?;
  Ok((status, head.to_ascii_lowercase(), body.to_owned()))
}

fn sigv4_host_get(
  addr: SocketAddr,
  host_hdr: &str,
  tenant_hdr: Option<&str>,
  (ak, sk): (&str, &[u8]),
  target: &str,
) -> Result<(u16, String), VerifyError> {
  let to_hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
  let (date, amz_date) = amz_date_now();
  let empty_hash = to_hex(&sha256(b""));
  let signed = "host;x-amz-content-sha256;x-amz-date";
  let canon_req = format!(
    "GET\n{target}\n\nhost:{host_hdr}\nx-amz-content-sha256:{empty_hash}\nx-amz-date:{amz_date}\n\n{signed}\n{empty_hash}"
  );
  let scope = format!("{date}/us-east-1/s3/aws4_request");
  let sts = format!(
    "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
    to_hex(&sha256(canon_req.as_bytes()))
  );
  let k_sec = [b"AWS4".as_slice(), sk].concat();
  let k1 = hmac_sha256(&hmac_sha256(&k_sec, date.as_bytes()), b"us-east-1");
  let k_sig = hmac_sha256(&hmac_sha256(&k1, b"s3"), b"aws4_request");
  let sig = to_hex(&hmac_sha256(&k_sig, sts.as_bytes()));
  let mut raw_req = format!(
    "GET {target} HTTP/1.1\r\nHost: {host_hdr}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={signed}, Signature={sig}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {empty_hash}\r\n"
  );
  if let Some(t) = tenant_hdr {
    raw_req.push_str(&format!("x-anydb-tenant: {t}\r\n"));
  }
  raw_req.push_str("Connection: close\r\n\r\n");
  let (status, _, body) = http_raw_with_head(addr, &raw_req).map_err(message)?;
  Ok((status, body))
}

fn seed_live_route_tenants(
  dir: &Path,
  kv_addr: SocketAddr,
  obj_addr: SocketAddr,
) -> Result<TenantId, VerifyError> {
  let dir = dir.to_path_buf();
  run_with_stack("s14_seed_route_notif", move || {
    let rt = Runtime::new().map_err(es)?;
    rt.block_on(cold_pin(|| async {
      let node = NodeRoleCfg {
        enabled_role_li: vec![NodeRole::S3],
        s3_listen: Some(free_tcp_addr().map_err(es)?),
        kv_peer_li: vec![kv_addr],
        obj_peer_li: vec![obj_addr],
        consensus_peer_li: vec![(1, SocketAddr::new(kv_addr.ip(), kv_addr.port() + 2))],
        dns_enabled: Some(false),
        mail_enabled: Some(false),
        ..NodeRoleCfg::default()
      };
      let cfg = daemon_cfg(&dir, None, 2, None, free_tcp_addr().map_err(es)?, node).map_err(es)?;
      let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(es)?;
      let stop = Shutdown::new();
      let (obj_opt, obj_hs) = cold_pin(|| boot_node_obj(&cfg, roles, 0, &stop))
        .await
        .map_err(es)?;
      let (kv_opt, kv_hs) = cold_pin(|| boot_node_kv(&cfg, roles, 2, 0, obj_opt, &stop))
        .await
        .map_err(es)?;
      let kv = kv_opt.ok_or_else(|| String::from("no kv client"))?;
      let plane = Rc::new(TenantPlane::new(kv.clone()).map_err(es)?);
      let engine: Rc<EngineCtx<NodeKvBackend, TenantPlane<NodeKvBackend>>> =
        Rc::new(EngineCtx::from_backend_with_plane(kv, plane, &PgConfig::default()).map_err(es)?);
      let res = async {
        let plane = engine.tenant_plane();
        plane
          .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |m| {
            m.engine_mask = EngineMask::ALL.raw()
          })
          .await
          .map_err(es)?;
        for (name, slug) in [("s14_route", "s14-route"), ("s14_other", "s14-other")] {
          plane
            .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
            .await
            .map_err(es)?;
        }
        let tid = plane
          .resolve_tenant_name("s14-route")
          .await
          .map_err(es)?
          .ok_or_else(|| String::from("missing s14-route"))?;
        let org_id = OrgId::new(tid.get());
        let salt = random_salt().map_err(es)?;
        let secret =
          ServerSecret::from_password(b"pg-r", &salt, SCRAM_DEFAULT_ITERATION).map_err(es)?;
        let adm = engine
          .create_role(CreateRoleSpec {
            org_id,
            allowed_db_id: None,
            name: "adm_route",
            superuser: true,
            inherit: true,
            cap_mask: CapMask::ALL,
            can_login: true,
            can_create_db: true,
            can_create_role: true,
            bypass_rls: true,
            can_replicate: true,
            scram_verifier: Some(secret.encode().into_bytes()),
          })
          .await
          .map_err(es)?;
        engine
          .ensure_database(org_id, "db_route", RoleId::new(adm.role_id.get()))
          .await
          .map_err(es)?;
        let caller = AuthSession {
          tenant_id: tid,
          principal_id: PrincipalId::new(adm.role_id.get())
            .ok_or_else(|| String::from("zero pid"))?,
          engine_id: EngineId::PG,
          cap_mask: CapMask::ALL,
          trigger_ctx: TriggerCtx::new(0),
          is_system: false,
        };
        plane
          .bind_credential(&caller, adm.role_id.get(), EngineId::S3, 1, b"sk-adm-route")
          .await
          .map_err(es)?;
        let reader = plane
          .create_principal(&caller, "pub_reader", CapMask::from_raw(CAP_S3_READ))
          .await
          .map_err(es)?;
        plane
          .bind_credential(
            &caller,
            reader.principal_id,
            EngineId::S3,
            1,
            b"sk-pub-reader",
          )
          .await
          .map_err(es)?;
        Ok::<TenantId, String>(tid)
      }
      .await;
      stop.trigger();
      for h in kv_hs.into_iter().chain(obj_hs) {
        let _ = h.await;
      }
      res
    }))
  })
}

#[test]
fn s14_live_route_slug_public_read_cors_and_s3_notification() -> TestResult {
  let dir = unique_dir("route_notif")?;
  let (pg_addr, s3_addr, admin_addr, peer_addr) = (
    free_tcp_addr()?,
    free_tcp_addr()?,
    free_tcp_addr()?,
    free_peer_block()?,
  );
  let obj_addr = SocketAddr::new(peer_addr.ip(), peer_addr.port() + 1);
  let mut node = spawn_live_node(dir.clone(), pg_addr, s3_addr, admin_addr, peer_addr)?;
  wait_node_ready(admin_addr, pg_addr, s3_addr)?;
  let _route_tid = seed_live_route_tenants(&dir, peer_addr, obj_addr)?;

  let (adm, adm_sk, reader, reader_sk) = (
    "adm_route@s14-route",
    b"sk-adm-route",
    "pub_reader@s14-route",
    b"sk-pub-reader",
  );
  let s3_put = |path: &str, body: &[u8], want: u16| -> Result<(), VerifyError> {
    let (got, resp) =
      s3_http::sigv4_call(s3_addr, "PUT", path, adm, adm_sk, body).map_err(message)?;
    (got == want)
      .then_some(())
      .ok_or_else(|| message(format!("PUT {path} returned {got} (want {want}): {resp}")))
  };
  let raw_head = |req: &str| http_raw_with_head(s3_addr, req).map_err(message);
  s3_put("/pub-bkt", b"", 200)?;
  s3_put("/pub-bkt/doc.txt", b"public-doc", 200)?;
  let pub_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pub-bkt/*"}]}"#;
  s3_put("/pub-bkt?policy", pub_pol, 204)?;
  let cors_xml = b"<CORSConfiguration><CORSRule><AllowedOrigin>https://app.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
  s3_put("/pub-bkt?cors", cors_xml, 200)?;

  // Unrouted anonymous GET is rejected, while unique-bucket CORS preflight
  // without tenant routing resolves the only CORS-configured bucket to 200.
  let unrouted_get =
    format!("GET /pub-bkt/doc.txt HTTP/1.1\r\nHost: {s3_addr}\r\nConnection: close\r\n\r\n");
  assert_eq!(raw_head(&unrouted_get)?.0, 403);
  let unrouted_opt = format!(
    "OPTIONS /pub-bkt/doc.txt HTTP/1.1\r\nHost: {s3_addr}\r\nOrigin: https://app.example\r\nAccess-Control-Request-Method: GET\r\nConnection: close\r\n\r\n"
  );
  let (unrouted_opt_status, unrouted_opt_head, _) = raw_head(&unrouted_opt)?;
  assert_eq!(unrouted_opt_status, 200);
  assert!(unrouted_opt_head.contains("access-control-allow-origin: https://app.example"));

  // Anonymous CORS preflight routed via `route_slug` virtual host succeeds.
  let vhost = format!("pub-bkt.s14-route.localhost:{}", s3_addr.port());
  let routed_opt = format!(
    "OPTIONS /doc.txt HTTP/1.1\r\nHost: {vhost}\r\nOrigin: https://app.example\r\nAccess-Control-Request-Method: GET\r\nConnection: close\r\n\r\n"
  );
  let (opt_status, opt_head, _) = raw_head(&routed_opt)?;
  assert_eq!(opt_status, 200);
  assert!(opt_head.contains("access-control-allow-origin: https://app.example"));

  // Ungranted reader allowed via public-read policy when `route_slug` matches; mismatched slug rejected.
  assert_eq!(
    sigv4_host_get(s3_addr, &vhost, None, (reader, reader_sk), "/doc.txt")?,
    (200, String::from("public-doc"))
  );
  let wrong_vhost = format!("pub-bkt.s14-other.localhost:{}", s3_addr.port());
  assert_eq!(
    sigv4_host_get(s3_addr, &wrong_vhost, None, (reader, reader_sk), "/doc.txt")?.0,
    403
  );

  // Live S3 PutBucketNotification projects rule into `anydb.trigger_rule` and stages `anydb.outbox`.
  s3_put("/notif-bkt", b"", 200)?;
  let notify_xml = br#"<NotificationConfiguration><CloudFunctionConfiguration><Id>n1</Id><Event>s3:ObjectCreated:*</Event><CloudFunction>/ops/s3-hook</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>"#;
  s3_put("/notif-bkt?notification", notify_xml, 200)?;
  s3_put("/notif-bkt/ev.txt", b"hello-s3-event", 200)?;

  let mut pg = PgConn::connect(pg_addr, adm, "pg-r", "db_route").map_err(message)?;
  let rules = pg
    .query("SELECT target_path FROM anydb.trigger_rule WHERE target_path = 'ops/s3-hook'")
    .map_err(message)?;
  assert!(!rules.is_empty(), "PutBucketNotification must project rule");
  let outbox = pg
    .query("SELECT rule_id, hop_depth, truncated FROM anydb.outbox ORDER BY event_id")
    .map_err(message)?;
  assert_eq!(outbox.len(), 1, "PutObject must stage one S3 outbox row");
  assert_ne!(outbox[0][0].as_deref(), Some("0"));
  assert_eq!(outbox[0][1].as_deref(), Some("1"));
  assert_eq!(outbox[0][2].as_deref(), Some("f"));

  let _ = pg.close();
  node.shutdown()?;
  Ok(())
}

#[test]
fn s14_init_password_file_and_restart_ignores_lingering_env() -> TestResult {
  if env::var_os(INIT_CHILD_ENV).is_none() {
    let dir = unique_dir("init_pass_file")?;
    let pass_path = dir.join("init.pass");
    fs::write(&pass_path, b"init-pass-1\n").map_err(|e| message(e.to_string()))?;
    let out = Command::new(env::current_exe().map_err(|e| message(e.to_string()))?)
      .args([
        "worker_loop_e2e::s14_init_password_file_and_restart_ignores_lingering_env",
        "--exact",
        "--nocapture",
      ])
      .env(INIT_CHILD_ENV, "1")
      .env("ANYDB_INIT_USER", "root")
      .env("ANYDB_INIT_PASSWORD_FILE", &pass_path)
      .env("ANYDB_INIT_PASSWORD", "literal-ignored-pass")
      .output()
      .map_err(|e| message(e.to_string()))?;
    let _ = fs::remove_dir_all(&dir);
    if !out.status.success() {
      return Err(message(format!(
        "init child failed ({}): {}{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
      )));
    }
    return Ok(());
  }

  let pass_path = PathBuf::from(
    env::var_os("ANYDB_INIT_PASSWORD_FILE")
      .ok_or_else(|| message("missing ANYDB_INIT_PASSWORD_FILE"))?,
  );
  run_with_stack("s14_init_file_child", move || {
    let rt = Runtime::new().map_err(es)?;
    rt.block_on(cold_pin(|| async {
      let cluster = MockKvCluster::new();
      let sys_ks = cluster.register_keyspace("anydb_sys_s14_u04").map_err(es)?;
      let pg_ks = cluster.register_keyspace("anydb_pg_s14_u04").map_err(es)?;
      let pg_cfg = PgConfig {
        keyspace: String::from("anydb_pg_s14_u04"),
        ..PgConfig::default()
      };
      let login_req = EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: "root@root",
        database_name: "postgres",
        tenant_hint: None,
        sni_host: None,
        is_tls: false,
        default_tenant: Some("root"),
      };
      let abort = AbortSource::new();
      let tok = abort.token();
      let open_ctx = || {
        let sys_store = cluster.scoped(sys_ks.clone());
        let plane = Rc::new(TenantPlane::new(sys_store.clone()).map_err(es)?);
        EngineCtx::from_backends_with_keyspace_and_plane(
          cluster.scoped(pg_ks.clone()),
          pg_ks.clone(),
          sys_store,
          sys_ks.clone(),
          plane,
          &pg_cfg,
        )
        .map(Rc::new)
        .map_err(es)
      };
      let e1 = open_ctx()?;
      let a1 = PgOrgAuth::new(Rc::clone(&e1), None);
      let r0 = a1.resolve_auth(&login_req, None, &tok).await;
      assert_eq!(r0, Err(TenantErr::InvalidCredential));
      assert!(
        ensure_startup_bootstrap(e1.tenant_plane().as_ref())
          .await
          .map_err(es)?
      );
      let r1 = a1.resolve_auth(&login_req, None, &tok).await.map_err(es)?;
      assert_eq!(r1.scram_verifier(), Some(b"init-pass-1".as_slice()));

      fs::write(&pass_path, b"restart-overwrite-pass\n").map_err(es)?;
      let e2 = open_ctx()?;
      assert!(
        ensure_startup_bootstrap(e2.tenant_plane().as_ref())
          .await
          .map_err(es)?
      );
      let a2 = PgOrgAuth::new(e2, None);
      let r2 = a2.resolve_auth(&login_req, None, &tok).await.map_err(es)?;
      assert_eq!(r2.scram_verifier(), Some(b"init-pass-1".as_slice()));
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn s14_live_s3_large_object_and_hot_bucket_outbox_behavior() -> TestResult {
  let dir = unique_dir("s3_large_hot")?;
  let (pg_addr, s3_addr, admin_addr, peer_addr) = (
    free_tcp_addr()?,
    free_tcp_addr()?,
    free_tcp_addr()?,
    free_peer_block()?,
  );
  let obj_addr = SocketAddr::new(peer_addr.ip(), peer_addr.port() + 1);
  let mut node = spawn_live_node(dir.clone(), pg_addr, s3_addr, admin_addr, peer_addr)?;
  wait_node_ready(admin_addr, pg_addr, s3_addr)?;
  let tid = seed_live_route_tenants(&dir, peer_addr, obj_addr)?;
  let adm = "adm_route@s14-route";
  let adm_sk = b"sk-adm-route".as_slice();
  let s3_put = |path: &str, body: &[u8]| -> Result<(), VerifyError> {
    let (status, resp) =
      s3_http::sigv4_call(s3_addr, "PUT", path, adm, adm_sk, body).map_err(message)?;
    (status == 200)
      .then_some(())
      .ok_or_else(|| message(format!("PUT {path} failed with status {status}: {resp}")))
  };
  let s3_get = |path: &str| -> Result<(u16, String), VerifyError> {
    s3_http::sigv4_call(s3_addr, "GET", path, adm, adm_sk, b"").map_err(message)
  };
  let large_body = vec![b'B'; LARGE_OBJECT_BYTE];

  // A hot bucket without any S3 rule accepts the real HTTP PUT without staging outbox rows.
  s3_put("/hot-bkt", b"")?;
  s3_put("/hot-bkt/hot.bin", &large_body)?;
  assert_eq!(
    s3_get("/hot-bkt/hot.bin")?,
    (200, String::from_utf8_lossy(&large_body).into_owned())
  );

  let mut pg = PgConn::connect(pg_addr, adm, "pg-r", "db_route").map_err(message)?;
  assert_eq!(
    pg.query("SELECT COUNT(*) FROM anydb.outbox")
      .map_err(message)?,
    vec![vec![Some(String::from("0"))]],
    "rule-less hot bucket must stage zero outbox rows"
  );

  // The notification bucket stages compact metadata for a >16 KiB object PUT.
  s3_put("/big-bkt", b"")?;
  let notify_xml = br#"<NotificationConfiguration><CloudFunctionConfiguration><Id>n-large</Id><Event>s3:ObjectCreated:*</Event><CloudFunction>/ops/s3-hook</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>"#;
  s3_put("/big-bkt?notification", notify_xml)?;
  s3_put("/big-bkt/big.bin", &large_body)?;
  let (get_status, get_body) = s3_get("/big-bkt/big.bin")?;
  assert_eq!(get_status, 200);
  assert_eq!(get_body.len(), LARGE_OBJECT_BYTE);
  assert!(get_body.bytes().all(|byte| byte == b'B'));

  let rows = pg
    .query("SELECT rule_id, hop_depth, truncated, payload FROM anydb.outbox ORDER BY event_id")
    .map_err(message)?;
  assert_eq!(
    rows.len(),
    1,
    "only the notification bucket may stage an outbox row"
  );
  let row = rows
    .first()
    .ok_or_else(|| message("missing S3 outbox row"))?;
  let rule_id = row
    .first()
    .and_then(|cell| cell.as_deref())
    .ok_or_else(|| message("missing outbox rule_id"))?;
  assert_ne!(rule_id, "0", "notification event must reference its rule");
  assert_eq!(row.get(1).and_then(|cell| cell.as_deref()), Some("1"));
  assert_eq!(row.get(2).and_then(|cell| cell.as_deref()), Some("f"));
  let payload_text = row
    .get(3)
    .and_then(|cell| cell.as_deref())
    .ok_or_else(|| message("missing outbox payload"))?;
  let payload = decode_bytea_hex(payload_text)?;
  let entry = OutboxEntry {
    payload,
    ..OutboxEntry::default()
  };
  let env = entry
    .decode_envelope()
    .map_err(|err| message(format!("decode S3 outbox envelope: {err}")))?;
  assert_eq!(env.runner_tenant_id, tid.get());
  assert_eq!(env.engine_id, EngineId::S3.get());
  assert_eq!(env.source_path, "s3/big-bkt/big.bin");
  assert_eq!(env.event_kind, "put");
  assert_eq!(env.target_module, "ops/s3-hook");
  assert!(!entry.truncated, "compact S3 metadata stays inline");
  assert!(env.locator.is_empty());
  assert!(
    env.inline_payload.len() < 1024,
    "S3 event payload must stay compact metadata for >16 KiB objects"
  );
  let inline = String::from_utf8_lossy(&env.inline_payload);
  assert!(inline.contains("\"bucket\":\"big-bkt\""));
  assert!(inline.contains("\"key\":\"big.bin\""));
  assert!(inline.contains("\"size\":20480"));
  let body_marker = String::from_utf8_lossy(&large_body[..64]).into_owned();
  assert!(
    !inline.contains(body_marker.as_str()),
    "large object body must not be inlined into the outbox payload"
  );
  assert!(env.trace_id > 0);

  // A later rule-mismatched hot bucket PUT still adds no outbox row.
  s3_put("/hot-bkt/hot2.bin", &large_body)?;
  assert_eq!(
    pg.query("SELECT COUNT(*) FROM anydb.outbox")
      .map_err(message)?,
    vec![vec![Some(String::from("1"))]]
  );

  let _ = pg.close();
  node.shutdown()?;
  Ok(())
}
