//! Live hyperconverged PG wire plus S3 HTTP mutual visibility and tenant isolation checks.

use core::time::Duration;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{self, JoinHandle},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, RoleId};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig as PgConfig, CreateRoleSpec, EngineCtx, SharedEngineCfg};
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret, random_salt};
use anydb_runtime_meta::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  DaemonCfg,
  config::EngineCfg,
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    ListenerHandle, kv_adapter::NodeKvBackend, node::boot_node_obj, node_kv::boot_node_kv, serve,
  },
};
use anydb_tenant::TenantPlane;
use anydb_verify_e2e::{TestResult, VerifyError, message};
use hio::{Runtime, select, signal::ShutdownFlag, spawn_local};
use hio_exec::cold_pin;

use super::{pg_wire::PgConn, s3_http};

const LIVE_STACK_BYTE: usize = 16 * 1024 * 1024;

type LiveEngine = EngineCtx<NodeKvBackend, TenantPlane<NodeKvBackend>>;

fn run_with_stack<T, F>(name: &str, f: F) -> Result<T, VerifyError>
where
  T: Send + 'static,
  F: FnOnce() -> Result<T, String> + Send + 'static,
{
  thread::Builder::new()
    .name(String::from(name))
    .stack_size(LIVE_STACK_BYTE)
    .spawn(f)
    .map_err(|err| message(format!("spawn {name} thread: {err}")))?
    .join()
    .map_err(|_| message(format!("{name} thread panicked")))?
    .map_err(message)
}

pub(super) struct LiveNode {
  dir: PathBuf,
  flag: ShutdownFlag,
  join: Option<JoinHandle<Result<(), String>>>,
}

impl LiveNode {
  pub(super) fn shutdown(&mut self) -> Result<(), VerifyError> {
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

pub(super) fn free_tcp_addr() -> Result<SocketAddr, VerifyError> {
  let listener =
    TcpListener::bind("127.0.0.1:0").map_err(|err| message(format!("bind TCP: {err}")))?;
  listener
    .local_addr()
    .map_err(|err| message(format!("read TCP address: {err}")))
}

pub(super) fn free_peer_block() -> Result<SocketAddr, VerifyError> {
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

pub(super) fn peer_offset_addr(base: SocketAddr, offset: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port().saturating_add(offset))
}

pub(super) fn unique_dir(tag: &str) -> Result<PathBuf, VerifyError> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-s14-live-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).map_err(|err| message(err.to_string()))?;
  Ok(dir)
}

pub(super) fn main_node_cfg(
  dir: &Path,
  pg_addr: SocketAddr,
  s3_addr: SocketAddr,
  admin_addr: SocketAddr,
  peer_addr: SocketAddr,
) -> DaemonCfg {
  DaemonCfg {
    engine: RuntimeAnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: Some(dir.to_path_buf()),
        node_id: Some(1),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..RuntimeAnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: true,
      plain_listen: pg_addr,
      tls_listen: None,
    }],
    admin_listen: admin_addr,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: dir.to_path_buf(),
    shutdown_grace_ms: 1_500,
    node: NodeRoleCfg {
      enabled_role_li: vec![
        NodeRole::Sql,
        NodeRole::Kv,
        NodeRole::Obj,
        NodeRole::Consensus,
        NodeRole::S3,
        NodeRole::Compact,
      ],
      peer_listen: Some(peer_addr),
      consensus_peer_li: vec![(1, peer_offset_addr(peer_addr, 2))],
      cluster_id: Some(1),
      s3_listen: Some(s3_addr),
      s3_enabled: true,
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      shard_count: Some(1),
      init_shard_li: Some(vec![0]),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  }
}

fn client_cfg(
  dir: &Path,
  kv_addr: SocketAddr,
  obj_addr: SocketAddr,
) -> Result<DaemonCfg, VerifyError> {
  Ok(DaemonCfg {
    engine: RuntimeAnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: None,
        node_id: Some(2),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..RuntimeAnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: false,
      plain_listen: free_tcp_addr()?,
      tls_listen: None,
    }],
    admin_listen: free_tcp_addr()?,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: dir.to_path_buf(),
    shutdown_grace_ms: 500,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::S3],
      s3_listen: Some(free_tcp_addr()?),
      kv_peer_li: vec![kv_addr],
      // The colocated object RPC server listens one port above `peer_listen`,
      // and the colocated witness RPC server listens two ports above it.
      obj_peer_li: vec![obj_addr],
      consensus_peer_li: vec![(1, SocketAddr::new(kv_addr.ip(), kv_addr.port() + 2))],
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  })
}

pub(super) fn spawn_live_node(dir: PathBuf, cfg: DaemonCfg) -> Result<LiveNode, VerifyError> {
  let flag = ShutdownFlag::new();
  let thread_flag = flag.clone();
  let join = thread::Builder::new()
    .name(format!(
      "s14_live_node_{}",
      cfg.engine.shared.node_id.unwrap_or(0)
    ))
    .stack_size(LIVE_STACK_BYTE)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let bridge_stop = stop.clone();
        let bridge = spawn_local(async move {
          select(bridge_stop.wait(), thread_flag.wait()).await;
          bridge_stop.trigger();
        });
        let serve_res = cold_pin(|| serve(cfg, stop.clone())).await;
        stop.trigger();
        let _ = bridge.await;
        serve_res.map_err(|err| err.to_string())
      }))
    })
    .map_err(|err| message(format!("spawn s14 live node thread: {err}")))?;
  Ok(LiveNode {
    dir,
    flag,
    join: Some(join),
  })
}

async fn boot_client(
  dir: &Path,
  kv_addr: SocketAddr,
  obj_addr: SocketAddr,
) -> Result<
  (
    LiveEngine,
    Shutdown,
    Vec<ListenerHandle>,
    Vec<ListenerHandle>,
  ),
  String,
> {
  let cfg = client_cfg(dir, kv_addr, obj_addr).map_err(|err| err.to_string())?;
  let roles =
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(|err| err.to_string())?;
  let stop = Shutdown::new();
  let (obj_opt, obj_hs) = cold_pin(|| boot_node_obj(&cfg, roles, 0, &stop))
    .await
    .map_err(|err| err.to_string())?;
  let (kv_opt, kv_hs) = cold_pin(|| boot_node_kv(&cfg, roles, 2, 0, obj_opt, &stop))
    .await
    .map_err(|err| err.to_string())?;
  let kv = kv_opt.ok_or_else(|| String::from("live KV RPC client returned no backend"))?;
  let plane = Rc::new(TenantPlane::new(kv.clone()).map_err(|err| err.to_string())?);
  let engine = EngineCtx::from_backend_with_plane(kv, plane, &PgConfig::default())
    .map_err(|err| err.to_string())?;
  Ok((engine, stop, kv_hs, obj_hs))
}

async fn stop_client(stop: &Shutdown, kv_hs: Vec<ListenerHandle>, obj_hs: Vec<ListenerHandle>) {
  stop.trigger();
  for handle in kv_hs.into_iter().chain(obj_hs) {
    let _ = handle.await;
  }
}

pub(super) fn provision_tenants(
  dir: &Path,
  kv_addr: SocketAddr,
  obj_addr: SocketAddr,
) -> Result<(TenantId, u64, TenantId, u64), VerifyError> {
  let dir = dir.to_path_buf();
  run_with_stack("s14_provision_tenants", move || {
    let rt = Runtime::new().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let (engine, stop, kv_hs, obj_hs) = boot_client(&dir, kv_addr, obj_addr)
        .await
        .map_err(message)?;
      let result = async {
        let plane = engine.tenant_plane();
        plane
          .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |meta| {
            meta.engine_mask = EngineMask::ALL.raw();
          })
          .await
          .map_err(|err| message(err.to_string()))?;
        type TenantSeedSpec<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str, &'a [u8]);
        let specs: [TenantSeedSpec<'_>; 2] = [
          (
            "s14_alpha",
            "s14-alpha",
            "db_alpha",
            "adm_alpha",
            "pg-alpha",
            b"sk-alpha-secret",
          ),
          (
            "s14_beta",
            "s14-beta",
            "db_beta",
            "adm_beta",
            "pg-beta",
            b"sk-beta-secret",
          ),
        ];
        let mut out = Vec::with_capacity(2);
        for (name, slug, db_name, role_name, password, s3_secret) in specs {
          let meta = plane
            .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
            .await
            .map_err(|err| message(err.to_string()))?;
          let tid = TenantId::new(meta.tenant_id).ok_or_else(|| message("zero tenant id"))?;
          let org_id = OrgId::new(tid.get());
          let salt = random_salt().map_err(|err| message(err.to_string()))?;
          let secret =
            ServerSecret::from_password(password.as_bytes(), &salt, SCRAM_DEFAULT_ITERATION)
              .map_err(|err| message(err.to_string()))?;
          // One admin role owns the database, logs into PG, and carries the S3 credential binding.
          // `allowed_db_id` stays unset so the role is created once instead of being duplicated.
          let role = engine
            .create_role(CreateRoleSpec {
              org_id,
              allowed_db_id: None,
              name: role_name,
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
            .map_err(|err| message(err.to_string()))?;
          engine
            .ensure_database(org_id, db_name, RoleId::new(role.role_id.get()))
            .await
            .map_err(|err| message(err.to_string()))?;
          let caller = AuthSession {
            tenant_id: tid,
            principal_id: PrincipalId::new(role.role_id.get())
              .ok_or_else(|| message("zero role id"))?,
            engine_id: EngineId::PG,
            cap_mask: CapMask::ALL,
            trigger_ctx: TriggerCtx::new(0),
            is_system: false,
          };
          plane
            .bind_credential(&caller, role.role_id.get(), EngineId::S3, 1, s3_secret)
            .await
            .map_err(|err| message(err.to_string()))?;
          out.push((tid, role.role_id.get()));
        }
        let first = out
          .first()
          .copied()
          .ok_or_else(|| message("missing s14_alpha seed"))?;
        let second = out
          .get(1)
          .copied()
          .ok_or_else(|| message("missing s14_beta seed"))?;
        Ok::<_, VerifyError>((first.0, first.1, second.0, second.1))
      }
      .await;
      stop_client(&stop, kv_hs, obj_hs).await;
      result
    }))
    .map_err(|err| err.to_string())
  })
}

fn bind_cross_credential(
  dir: &Path,
  kv_addr: SocketAddr,
  obj_addr: SocketAddr,
  tid: TenantId,
  caller_principal: u64,
  target_principal: u64,
  bucket_resource_id: u64,
) -> Result<(), VerifyError> {
  let dir = dir.to_path_buf();
  run_with_stack("s14_bind_cross_cred", move || {
    let rt = Runtime::new().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let (engine, stop, kv_hs, obj_hs) = boot_client(&dir, kv_addr, obj_addr)
        .await
        .map_err(message)?;
      let plane = engine.tenant_plane();
      let caller = AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(caller_principal)
          .ok_or_else(|| message("zero caller principal id"))?,
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let mut result = plane
        .bind_credential(&caller, target_principal, EngineId::S3, 1, b"sk-cross-live")
        .await
        .map(|_| ())
        .map_err(|err| message(err.to_string()));
      if result.is_ok() {
        result = plane
          .create_grant(&caller, bucket_resource_id, target_principal, CapMask::ALL)
          .await
          .map(|_| ())
          .map_err(|err| message(err.to_string()));
      }
      stop_client(&stop, kv_hs, obj_hs).await;
      result
    }))
    .map_err(|err| err.to_string())
  })
}

fn healthz_status(addr: SocketAddr) -> Option<u16> {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  s3_http::http_raw(addr, &req).ok().map(|(status, _)| status)
}

pub(super) fn wait_node_ready(
  admin_addr: SocketAddr,
  pg_addr: SocketAddr,
  s3_addr: SocketAddr,
) -> Result<(), VerifyError> {
  let deadline = Instant::now() + Duration::from_secs(60);
  loop {
    if healthz_status(admin_addr) == Some(200) {
      break;
    }
    if Instant::now() >= deadline {
      return Err(message(format!(
        "timed out waiting for /healthz on {admin_addr}"
      )));
    }
    thread::sleep(Duration::from_millis(100));
  }
  loop {
    if PgConn::connect(pg_addr, "anydb", "secret", "anydb").is_ok() {
      break;
    }
    if Instant::now() >= deadline {
      return Err(message(format!(
        "timed out waiting for PG listener on {pg_addr}"
      )));
    }
    thread::sleep(Duration::from_millis(100));
  }
  loop {
    if TcpStream::connect(s3_addr).is_ok() {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(message(format!(
        "timed out waiting for S3 listener on {s3_addr}"
      )));
    }
    thread::sleep(Duration::from_millis(100));
  }
}

pub(super) fn sigv4(
  s3_addr: SocketAddr,
  method: &str,
  target: &str,
  access_key: &str,
  secret: &[u8],
  body: &[u8],
) -> Result<(u16, String), VerifyError> {
  s3_http::sigv4_call(s3_addr, method, target, access_key, secret, body).map_err(message)
}

pub(super) fn pg_connect(
  pg_addr: SocketAddr,
  user: &str,
  password: &str,
  database: &str,
) -> Result<PgConn, VerifyError> {
  PgConn::connect(pg_addr, user, password, database).map_err(message)
}

pub(super) fn pg_scalar(pg: &mut PgConn, sql: &str) -> Result<Option<String>, VerifyError> {
  pg.scalar(sql).map_err(message)
}

pub(super) fn pg_query(pg: &mut PgConn, sql: &str) -> Result<(), VerifyError> {
  pg.query(sql).map(|_| ()).map_err(message)
}

fn assert_ok_status((status, body): (u16, String), what: &str) -> Result<(), VerifyError> {
  if status == 200 {
    Ok(())
  } else {
    Err(message(format!(
      "{what} failed with status {status}: {body}"
    )))
  }
}

fn assert_delete_status((status, body): (u16, String), what: &str) -> Result<(), VerifyError> {
  if status == 200 || status == 204 {
    Ok(())
  } else {
    Err(message(format!(
      "{what} failed with status {status}: {body}"
    )))
  }
}

#[test]
fn s14_live_pg_and_s3_http_mutual_visibility_and_isolation() -> TestResult {
  let dir = unique_dir("live_pg_s3")?;
  let pg_addr = free_tcp_addr()?;
  let s3_addr = free_tcp_addr()?;
  let admin_addr = free_tcp_addr()?;
  let peer_addr = free_peer_block()?;
  let obj_addr = peer_offset_addr(peer_addr, 1);
  let cfg = main_node_cfg(&dir, pg_addr, s3_addr, admin_addr, peer_addr);
  let mut node = spawn_live_node(dir.clone(), cfg)?;
  wait_node_ready(admin_addr, pg_addr, s3_addr)?;

  let (tid_a, admin_a, _tid_b, _admin_b) = provision_tenants(&dir, peer_addr, obj_addr)?;

  let alpha = "adm_alpha@s14-alpha";
  let alpha_secret = b"sk-alpha-secret".as_slice();
  let beta = "adm_beta@s14-beta";
  let beta_secret = b"sk-beta-secret".as_slice();

  let s3_ok = |m: &str, p: &str, u: &str, s: &[u8], b: &[u8]| -> Result<(), VerifyError> {
    assert_ok_status(sigv4(s3_addr, m, p, u, s, b)?, p)
  };
  let s3_get = |p: &str, u: &str, s: &[u8]| sigv4(s3_addr, "GET", p, u, s, b"");

  // (a) Anonymous S3 GET on a non-existent bucket without tenant routing returns 404 NoSuchBucket.
  let anon_req = format!("GET /assets/k1 HTTP/1.1\r\nHost: {s3_addr}\r\nConnection: close\r\n\r\n");
  let (anon_status, anon_body) = s3_http::http_raw(s3_addr, &anon_req).map_err(message)?;
  assert!(
    anon_status == 404 && anon_body.contains("NoSuchBucket"),
    "anonymous S3 GET must return 404 NoSuchBucket, got {anon_status}: {anon_body}"
  );

  // (b) S3 bucket creation is immediately visible to the owning PG session only.
  s3_ok("PUT", "/from-s3", alpha, alpha_secret, b"")?;
  let mut pg_a = pg_connect(pg_addr, alpha, "pg-alpha", "db_alpha")?;
  let mut pg_b = pg_connect(pg_addr, beta, "pg-beta", "db_beta")?;
  assert_eq!(
    pg_scalar(
      &mut pg_a,
      "SELECT COUNT(*) FROM anydb.resource WHERE name = 'from-s3' AND state = 0"
    )?
    .as_deref(),
    Some("1")
  );
  assert_eq!(
    pg_scalar(
      &mut pg_b,
      "SELECT COUNT(*) FROM anydb.resource WHERE name = 'from-s3' AND state = 0"
    )?
    .as_deref(),
    Some("0")
  );

  // (c) Same bucket and key names stay isolated per tenant across S3 and PG.
  s3_ok("PUT", "/assets", alpha, alpha_secret, b"")?;
  s3_ok("PUT", "/assets", beta, beta_secret, b"")?;
  s3_ok("PUT", "/assets/k1", alpha, alpha_secret, b"alpha-obj-v1")?;
  s3_ok("PUT", "/assets/k1", beta, beta_secret, b"beta-obj-v1")?;
  assert_eq!(
    s3_get("/assets/k1", alpha, alpha_secret)?,
    (200, String::from("alpha-obj-v1"))
  );
  assert_eq!(
    s3_get("/assets/k1", beta, beta_secret)?,
    (200, String::from("beta-obj-v1"))
  );
  let id_a = pg_scalar(
    &mut pg_a,
    "SELECT resource_id FROM anydb.resource WHERE name = 'assets' AND state = 0",
  )?
  .ok_or_else(|| message("alpha assets resource missing in PG"))?;
  let id_b = pg_scalar(
    &mut pg_b,
    "SELECT resource_id FROM anydb.resource WHERE name = 'assets' AND state = 0",
  )?
  .ok_or_else(|| message("beta assets resource missing in PG"))?;
  assert_ne!(id_a, id_b);

  // (d) Non-empty bucket delete is rejected, then delete of object and bucket succeeds.
  let (busy_status, busy_body) = sigv4(s3_addr, "DELETE", "/assets", alpha, alpha_secret, b"")?;
  assert_eq!(
    busy_status, 409,
    "non-empty bucket delete must be rejected: {busy_body}"
  );
  assert_delete_status(
    sigv4(s3_addr, "DELETE", "/assets/k1", alpha, alpha_secret, b"")?,
    "alpha DELETE /assets/k1",
  )?;
  assert_delete_status(
    sigv4(s3_addr, "DELETE", "/assets", alpha, alpha_secret, b"")?,
    "alpha DELETE /assets",
  )?;
  assert_eq!(
    pg_scalar(
      &mut pg_a,
      "SELECT COUNT(*) FROM anydb.resource WHERE name = 'assets' AND state = 0"
    )?
    .as_deref(),
    Some("0")
  );
  assert_ne!(
    pg_scalar(
      &mut pg_a,
      &format!("SELECT state FROM anydb.resource WHERE resource_id = {id_a}")
    )?
    .as_deref(),
    Some("0")
  );

  // Reopening the deleted bucket allocates a new resource_id/incarnation and hides old keys.
  s3_ok("PUT", "/assets", alpha, alpha_secret, b"")?;
  let reopened_rows = pg_a
    .query(
      "SELECT resource_id, incarnation FROM anydb.resource WHERE name = 'assets' AND state = 0",
    )
    .map_err(message)?;
  assert_eq!(reopened_rows.len(), 1);
  assert_ne!(reopened_rows[0][0].as_deref(), Some(id_a.as_str()));
  assert_eq!(reopened_rows[0][1].as_deref(), Some("2"));
  assert_eq!(s3_get("/assets/k1", alpha, alpha_secret)?.0, 404);
  s3_ok("PUT", "/assets/k1", alpha, alpha_secret, b"alpha-obj-v2")?;
  assert_eq!(
    s3_get("/assets/k1", alpha, alpha_secret)?,
    (200, String::from("alpha-obj-v2"))
  );
  assert_eq!(
    s3_get("/assets/k1", beta, beta_secret)?,
    (200, String::from("beta-obj-v1"))
  );

  // A bucket created through S3 control-plane PUT is immediately visible to PG and usable via S3 HTTP.
  s3_ok("PUT", "/pg-s3-bkt", alpha, alpha_secret, b"")?;
  let bkt_id = pg_scalar(
    &mut pg_a,
    "SELECT resource_id FROM anydb.resource WHERE name = 'pg-s3-bkt' AND state = 0",
  )?
  .ok_or_else(|| message("pg-s3-bkt resource missing in PG"))?;
  assert_eq!(
    pg_scalar(
      &mut pg_a,
      &format!("SELECT COUNT(*) FROM anydb.grant WHERE resource_id = {bkt_id}")
    )?
    .as_deref(),
    Some("1")
  );
  assert!(
    pg_a
      .query(&format!(
        "INSERT INTO anydb.resource (resource_id, tenant_id, namespace, engine_id, name, incarnation, state) \
         VALUES (9901, {}, 'default', {}, 'forged', 1, 0)",
        tid_a.get(),
        EngineId::S3.get()
      ))
      .map_err(message)
      .err()
      .is_some_and(|err| err.to_string().contains("42501")),
    "direct INSERT INTO anydb.resource must be rejected with 42501"
  );
  s3_ok(
    "PUT",
    "/pg-s3-bkt/from-pg.txt",
    alpha,
    alpha_secret,
    b"pg-to-s3-ok",
  )?;
  assert_eq!(
    s3_get("/pg-s3-bkt/from-pg.txt", alpha, alpha_secret)?,
    (200, String::from("pg-to-s3-ok"))
  );
  let cross_pg_bkt = s3_get("/pg-s3-bkt/from-pg.txt", beta, beta_secret)?;
  assert!(cross_pg_bkt.0 == 403 || cross_pg_bkt.0 == 404);

  // (e) One principal spans live PG and live S3; DROP ROLE keeps the S3 credential alive.
  pg_query(
    &mut pg_a,
    "CREATE ROLE cross_live_u LOGIN PASSWORD 'pg-live-pass' SUPERUSER;",
  )?;
  let db_user_id = pg_scalar(
    &mut pg_a,
    "SELECT db_user_id FROM anydb.db_user WHERE name = 'cross_live_u'",
  )?
  .ok_or_else(|| message("cross_live_u db_user row missing"))?;
  let from_s3_id_raw = pg_scalar(
    &mut pg_a,
    "SELECT resource_id FROM anydb.resource WHERE name = 'from-s3' AND state = 0",
  )?
  .ok_or_else(|| message("from-s3 resource missing in PG"))?;
  let from_s3_id = from_s3_id_raw.parse::<u64>().map_err(|err| {
    message(format!(
      "invalid from-s3 resource_id {from_s3_id_raw}: {err}"
    ))
  })?;
  let target_principal = db_user_id
    .parse::<u64>()
    .map_err(|err| message(format!("invalid db_user_id {db_user_id}: {err}")))?;
  bind_cross_credential(
    &dir,
    peer_addr,
    obj_addr,
    tid_a,
    admin_a,
    target_principal,
    from_s3_id,
  )?;

  let cross_user = "cross_live_u@s14-alpha";
  let cross_secret = b"sk-cross-live".as_slice();
  let cross_pg = pg_connect(pg_addr, cross_user, "pg-live-pass", "db_alpha")?;
  assert_ok_status(
    sigv4(
      s3_addr,
      "PUT",
      "/from-s3/cross.txt",
      cross_user,
      cross_secret,
      b"cross-payload",
    )?,
    "cross PUT /from-s3/cross.txt",
  )?;
  assert_eq!(
    sigv4(
      s3_addr,
      "GET",
      "/from-s3/cross.txt",
      cross_user,
      cross_secret,
      b""
    )?,
    (200, String::from("cross-payload"))
  );

  pg_query(&mut pg_a, "DROP ROLE cross_live_u;")?;
  assert!(
    PgConn::connect(pg_addr, cross_user, "pg-live-pass", "db_alpha").is_err(),
    "dropped role must not authenticate on live PG"
  );
  assert_eq!(
    sigv4(
      s3_addr,
      "GET",
      "/from-s3/cross.txt",
      cross_user,
      cross_secret,
      b""
    )?,
    (200, String::from("cross-payload"))
  );

  let _ = cross_pg.close();
  let _ = pg_a.close();
  let _ = pg_b.close();
  node.shutdown()?;
  Ok(())
}
