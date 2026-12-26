#![recursion_limit = "256"]
#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-consensus",
  feature = "role-sql"
))]

use core::{cell::Cell, error::Error, future::Future, str::from_utf8, time::Duration};
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  CAP_S3_READ, CAP_S3_WRITE, SigV4SignReq, provision_s3_credential, sign_sigv4_headers,
};
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_kv::{KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, Epoch, PrincipalId, ShardId, TenantId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::{Error as SrvError, Result as SrvResult},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::{boot_node_obj, spawn_compact_worker},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_witness::boot_node_witness_with_relay,
    run_topology_until_unpinned,
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{rt::run_each_unpinned_with, time::sleep};
use hio_chan::mpmc;

type TestResult = Result<(), Box<dyn Error>>;
type ProbeKeyRes = Result<Vec<Vec<u8>>, Box<dyn Error>>;

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-sy1-41-{tag}-{}-{seq}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1))
        && let Ok(u2) = UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to reserve 3 consecutive UDP ports".into())
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

type BuildPgCfgOut = (DaemonCfg, SocketAddr);
type HttpCallOut = (u16, Vec<u8>);

fn base_daemon_cfg(
  dir: &Path,
  worker_core_cnt: usize,
  node_id: u32,
  data_dir: bool,
) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = data_dir.then(|| dir.to_path_buf());
  cfg.engine.worker_core_cnt = worker_core_cnt;
  cfg.engine.node_id = Some(node_id);
  cfg.admin_listen = free_tcp_addr()?;
  cfg.admin_uds = None;
  cfg.node.nvme_li.clear();
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn build_pg_node_cfg(
  dir: &Path,
  roles: Vec<NodeRole>,
  worker_core_cnt: usize,
  peer_listen: Option<SocketAddr>,
  shard_count: u32,
  s3_listen: Option<SocketAddr>,
) -> Result<BuildPgCfgOut, Box<dyn Error>> {
  let mut cfg = base_daemon_cfg(dir, worker_core_cnt, 1, true)?;
  let pg_addr = free_tcp_addr()?;
  cfg.node.enabled_role_li = roles.clone();
  cfg.node.peer_listen = peer_listen;
  cfg.node.shard_count = Some(shard_count);
  cfg.node.init_shard_li = Some((0..u64::from(shard_count)).collect());
  cfg.node.s3_enabled = s3_listen.is_some();
  cfg.node.s3_listen = s3_listen;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = roles.contains(&NodeRole::Sql);
    pg.plain_listen = pg_addr;
  }
  Ok((cfg, pg_addr))
}

fn build_remote_cli_cfg(dir: &Path, roles: Vec<NodeRole>) -> Result<DaemonCfg, Box<dyn Error>> {
  let mut cfg = base_daemon_cfg(dir, 1, 9, false)?;
  cfg.node.enabled_role_li = roles;
  cfg.node.peer_listen = None;
  Ok(cfg)
}

async fn stop_and_join<F: Future>(stop: &Shutdown, a: Vec<F>, b: Vec<F>) {
  stop.trigger();
  for h in a {
    let _ = h.await;
  }
  for h in b {
    let _ = h.await;
  }
}

fn wait_ready(admin: SocketAddr, extra_tcp: Option<SocketAddr>) -> Result<(), Box<dyn Error>> {
  for _ in 0..160 {
    if let Ok(mut stream) = TcpStream::connect(admin) {
      stream.set_read_timeout(Some(Duration::from_secs(2)))?;
      let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n");
      stream.write_all(req.as_bytes())?;
      let _ = stream.shutdown(StdShutdown::Write);
      let mut out = String::new();
      let _ = stream.read_to_string(&mut out);
      if out.starts_with("HTTP/1.1 200")
        && extra_tcp.is_none_or(|addr| TcpStream::connect(addr).is_ok())
      {
        return Ok(());
      }
    }
    std_sleep(Duration::from_millis(40));
  }
  Err(format!("node admin endpoint {admin} did not become ready in time").into())
}

fn assert_single_obj_dir_only(dir: &Path, max_core_idx: usize) {
  assert!(
    dir.join("obj-core-0").exists(),
    "core 0 authoritative object directory must exist"
  );
  for core_idx in 1..=max_core_idx {
    assert!(
      !dir.join(format!("obj-core-{core_idx}")).exists(),
      "split per-core directory obj-core-{core_idx} must never exist"
    );
  }
}

fn s3_sigv4_call(
  addr: SocketAddr,
  method: &str,
  target: &str,
  ak: &str,
  sk: &[u8],
  body: &[u8],
) -> Result<HttpCallOut, Box<dyn Error>> {
  let host = addr.to_string();
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
    method,
    host: &host,
    path,
    raw_query,
    access_key: ak,
    secret: sk,
    region: "us-east-1",
    body,
  })
  .map_err(|err| format!("sign sigv4 failed: {err}"))?;
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(5)))?;
  stream.write_all(head.as_bytes())?;
  stream.write_all(body)?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  let _ = stream.read_to_end(&mut raw);
  let hdr_end = raw
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .ok_or("missing HTTP header delimiter")?;
  let head_str = from_utf8(&raw[..hdr_end])?;
  let status = head_str
    .lines()
    .next()
    .and_then(|line| line.split_whitespace().nth(1))
    .and_then(|code| code.parse::<u16>().ok())
    .ok_or("missing HTTP status code")?;
  Ok((status, raw[hdr_end + 4..].to_vec()))
}

fn find_keys_for_shard<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
  want_cnt: usize,
) -> ProbeKeyRes {
  let mut out = Vec::with_capacity(want_cnt);
  for idx in 0..8192_u32 {
    let key = format!("{prefix}-s{shard_id}-{idx}").into_bytes();
    if kv
      .shard_fence(&key)
      .is_ok_and(|fence| fence.shard.0 == shard_id)
    {
      out.push(key);
      if out.len() >= want_cnt {
        return Ok(out);
      }
    }
  }
  Err(format!("failed to find {want_cnt} probe keys for shard {shard_id}").into())
}

fn find_key_for_shard<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
) -> Result<Vec<u8>, Box<dyn Error>> {
  find_keys_for_shard(kv, shard_id, prefix, 1)?
    .into_iter()
    .next()
    .ok_or_else(|| format!("failed to find probe key for shard {shard_id}").into())
}

async fn write_shard_bulk<K: KvStore>(
  kv: &K,
  shard_id: u64,
  prefix: &str,
  val_byte: usize,
  rounds: u32,
  fence: &[ShardFence],
) -> Result<(), String> {
  const BULK_KEY_CNT: usize = 48;
  let keys = find_keys_for_shard(kv, shard_id, prefix, BULK_KEY_CNT).map_err(|e| e.to_string())?;
  for round in 0..rounds {
    let val = vec![(round as u8).wrapping_add(0x41); val_byte];
    let batch: Vec<WriteItem> = keys
      .iter()
      .map(|k| WriteItem {
        key: k.clone(),
        op: WriteOp::Put(val.clone()),
        cond: WriteCond::None,
      })
      .collect();
    kv.write_batch(fence, &batch, None)
      .await
      .map_err(|e| format!("{e:?}"))?;
  }
  Ok(())
}

fn pg_client_cfg(port: u16, app: &str) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("anydb"),
    password: String::from("secret"),
    database: Some(String::from("anydb")),
    org: None,
    keyspace: None,
    application_name: String::from(app),
    ssl: SslMode::Disable,
  }
}

fn join_topology(handle: JoinHandle<SrvResult<()>>) -> Result<(), Box<dyn Error>> {
  let inner = handle
    .join()
    .map_err(|_| String::from("topology thread panicked"))?;
  inner?;
  Ok(())
}

#[test]
fn sy1_41_non_ec_multicore_requires_peer_listen_and_s3_readable_via_obj_rpc() -> TestResult {
  let dir = unique_dir("s3_rpc")?;
  let cli_dir = unique_dir("s3_rpc_cli")?;

  // 1. Sibling core boot in non-EC mode without peer_listen must fail explicitly with zero split dirs.
  let (no_peer_cfg, _) =
    build_pg_node_cfg(&dir, vec![NodeRole::Obj, NodeRole::Kv], 3, None, 4, None)?;
  let no_peer_roles = validate_node_roles(&no_peer_cfg, CompiledRoleMask::current(), &[])?;
  hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let res = boot_node_obj(&no_peer_cfg, no_peer_roles, 2, &stop).await;
    assert!(
      matches!(res, Err(SrvError::Invalid(_))),
      "multi-core non-EC role-obj without peer_listen must be rejected"
    );
    assert!(!dir.join("obj-core-2").exists());
    Ok::<(), Box<dyn Error>>(())
  })?;

  // 2. Boot 4-core (worker_core_cnt = 3, N+1 PG topology) non-EC node with Obj + Kv + S3 + Compact.
  let peer_base = free_peer_block()?;
  let obj_addr = peer_offset(peer_base, 1);
  let s3_addr = free_tcp_addr()?;
  let (cfg, _pg_addr) = build_pg_node_cfg(
    &dir,
    vec![
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::S3,
      NodeRole::Compact,
      NodeRole::Consensus,
    ],
    3,
    Some(peer_base),
    4,
    Some(s3_addr),
  )?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("sy1_41_pg_s3"))
    .spawn(move || run_topology_until_unpinned(cfg, stop_rx))?;
  wait_ready(admin_addr, Some(s3_addr))?;
  assert_single_obj_dir_only(&dir, 3);

  // 3. Provision S3 credential via remote KV, upload >16 KiB object via S3, and read it via ObjRpcServer.
  let mut cli_cfg = build_remote_cli_cfg(&cli_dir, vec![NodeRole::S3])?;
  cli_cfg.node.kv_peer_li = vec![peer_base];
  cli_cfg.node.obj_peer_li = vec![obj_addr];
  cli_cfg.node.s3_listen = Some(free_tcp_addr()?);
  let cli_roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[])?;

  let (ak, sk) = hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = Box::pin(boot_node_obj(&cli_cfg, cli_roles, 0, &stop)).await?;
    let (kv_opt, kv_hs) = Box::pin(boot_node_kv(&cli_cfg, cli_roles, 9, 0, obj_opt, &stop)).await?;
    let kv = kv_opt.ok_or("missing remote kv client")?;
    let plane = TenantPlane::new(kv)?;
    plane
      .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |m| {
        m.engine_mask = EngineMask::ALL.raw();
      })
      .await?;
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "sy141t", Some("sy141t"))
      .await?;
    let tid = TenantId::new(meta.tenant_id).ok_or("non-zero tenant id")?;
    let admin = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).ok_or("non-zero principal id")?,
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let principal = plane
      .create_principal(
        &admin,
        "sy141-rw",
        CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
      )
      .await?;
    let secret = b"sy1-41-secret-key";
    let (ak, _) = provision_s3_credential(&plane, &admin, principal.principal_id, secret).await?;
    stop_and_join(&stop, kv_hs, obj_hs).await;
    Ok::<(String, Vec<u8>), Box<dyn Error>>((ak, secret.to_vec()))
  })?;

  let payload: Vec<u8> = (0..24_576_usize)
    .map(|idx| ((idx.wrapping_mul(37).wrapping_add(11)) % 251) as u8)
    .collect();
  assert_eq!(
    s3_sigv4_call(s3_addr, "PUT", "/sy141b", &ak, &sk, b"")?.0,
    200
  );
  assert_eq!(
    s3_sigv4_call(s3_addr, "PUT", "/sy141b/blob.bin", &ak, &sk, &payload)?.0,
    200
  );
  let (get_status, get_body) = s3_sigv4_call(s3_addr, "GET", "/sy141b/blob.bin", &ak, &sk, b"")?;
  assert_eq!(get_status, 200);
  assert_eq!(get_body, payload);

  // Remote client reading directly from node's ObjRpcServer observes the exact S3 object payload.
  hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop).await?;
    let remote_obj = obj_opt.ok_or("missing remote obj client")?;
    let page = remote_obj
      .list_page(&ListPageReq {
        prefix: Box::from("tenant/"),
        start_after: None,
        limit: 64,
      })
      .await?;
    let mut matched = false;
    for meta in &page.item_li {
      let obj_data = remote_obj.get(&meta.key).await?;
      if obj_data.data == payload {
        matched = true;
        break;
      }
    }
    assert!(
      matched,
      "object written via role-s3 must be readable via node ObjRpcServer with identical content"
    );
    stop_and_join(&stop, obj_hs, Vec::new()).await;
    Ok::<(), Box<dyn Error>>(())
  })?;

  drop(stop_tx);
  join_topology(handle)?;
  assert_single_obj_dir_only(&dir, 3);
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&cli_dir);
  Ok(())
}

#[test]
fn sy1_41_worker_core2_kv_shard_objects_compacted_by_role_compact() -> TestResult {
  let dir = unique_dir("compact_core2")?;
  let peer_base = free_peer_block()?;
  let mut cfg = base_daemon_cfg(&dir, 4, 1, true)?;
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::Compact,
  ];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = Some(vec![0, 1, 2, 3]);
  cfg.node.compact_poll_ms = 40;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let mesh = KvNodeMesh::new(4, 4);
  let (done_tx, done_rx) = mpmc::bounded_async::<()>(4);

  struct DoneGuard(Option<hio_chan::MAsyncTx<mpmc::Ring<()>>>);
  impl Drop for DoneGuard {
    fn drop(&mut self) {
      if let Some(tx) = self.0.take() {
        for _ in 0..3 {
          let _ = tx.try_send(());
        }
      }
    }
  }

  let outcome_li = run_each_unpinned_with(
    4,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = (ctx.core_idx == 2).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx != 2).then(|| done_rx.clone());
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
            obj: obj_opt.clone(),
            mesh: Some(m),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let obj = obj_opt.ok_or_else(|| String::from("missing obj backend"))?;
        let kv = kv_opt.ok_or_else(|| String::from("missing kv backend"))?;

        if ctx.core_idx == 0
          && let Some(compact_h) = spawn_compact_worker(&c, roles, 0, Some(obj.clone()), &stop)
            .map_err(|e| e.to_string())?
        {
          hs.push(compact_h);
        }

        if ctx.core_idx == 2 {
          let _done_guard = DoneGuard(d_tx);
          // Shard 2 is owned by worker core 2 (`2 % 4 == 2`); write > 8*16 MiB (max_imm_layers=4) to trigger >= 2 SST flushes.
          let s2_key = find_key_for_shard(&kv, 2, "c2").map_err(|e| e.to_string())?;
          let fence = [kv.shard_fence(&s2_key).map_err(|e| format!("{e:?}"))?];
          write_shard_bulk(&kv, 2, "c2-bulk", 32_768, 92, &fence).await?;

          let mut sst_ids = Vec::new();
          for _ in 0..160 {
            let page = obj
              .list_page(&ListPageReq {
                prefix: Box::from("shard/2/sst/"),
                start_after: None,
                limit: 32,
              })
              .await
              .map_err(|e| e.to_string())?;
            sst_ids.clear();
            for meta in &page.item_li {
              if let Some(raw_id) = meta.key.as_str().strip_prefix("shard/2/sst/")
                && let Ok(id) = raw_id.parse::<u64>()
              {
                sst_ids.push(SstId(id));
              }
            }
            if sst_ids.len() >= 2 {
              break;
            }
            sleep(Duration::from_millis(25)).await;
          }
          if sst_ids.len() < 2 {
            return Err(format!(
              "expected >= 2 SSTs flushed by core 2, got {}",
              sst_ids.len()
            ));
          }

          let comp_store = CompactionsStore::new(obj.clone(), "2");
          comp_store
            .plan_job_with_meta(PlanJobOpts {
              shard: ShardId::new(2),
              input_sst_li: sst_ids.clone(),
              target_level: 6,
              fence: CompactionManifestFence {
                compactor_epoch: Epoch(1),
                manifest_ver: 1,
                min_l0_ulid_ms: 1,
              },
              tier_spec: None,
              key_range: CompactionRange::full(),
              max_output_bytes: 0,
              can_drop_tombstones: false,
              input_level_li: sst_ids.iter().map(|&id| (0_u8, id)).collect(),
              now_ms: 100,
            })
            .await
            .map_err(|e| e.to_string())?;

          let mut compacted = false;
          for _ in 0..200 {
            let st = comp_store.load_state().await.map_err(|e| e.to_string())?;
            if let Some(job) = st.job_li.first()
              && job.state == CompactionJobState::Compacted
              && let Some(&out_id) = job.output_sst_li.first()
            {
              let out_key = ObjKey::parse(&format!("shard/2/sst/{:020}", out_id.0))
                .map_err(|e| e.to_string())?;
              obj.head(&out_key).await.map_err(|e| e.to_string())?;
              compacted = true;
              break;
            }
            sleep(Duration::from_millis(25)).await;
          }
          if !compacted {
            return Err(String::from(
              "role-compact failed to discover and compact core 2 shard SSTs",
            ));
          }
        } else if let Some(rx) = d_rx {
          let _ = rx.recv().await;
        }

        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        Ok::<(), String>(())
      }
    },
  )?;
  for res in outcome_li {
    res?;
  }
  assert_single_obj_dir_only(&dir, 3);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn sy1_41_restart_worker_core_cnt_2_to_3_zero_not_found() -> TestResult {
  let dir = unique_dir("restart_2to3")?;
  let cli_dir = unique_dir("restart_cli")?;
  let roles = vec![
    NodeRole::Sql,
    NodeRole::Kv,
    NodeRole::Obj,
    NodeRole::Consensus,
  ];
  let shard_cnt = 6_u32;

  // Phase 1: Start with worker_core_cnt = 2 (total_cores = 3) and write SQL rows + KV across 6 shards.
  let peer1 = free_peer_block()?;
  let (cfg1, pg1) = build_pg_node_cfg(&dir, roles.clone(), 2, Some(peer1), shard_cnt, None)?;
  let admin1 = cfg1.admin_listen;
  let (stop_tx1, stop_rx1) = mpmc::null_async();
  let h1 = ThreadBuilder::new()
    .name(String::from("sy1_41_phase1"))
    .spawn(move || run_topology_until_unpinned(cfg1, stop_rx1))?;
  wait_ready(admin1, Some(pg1))?;
  assert_single_obj_dir_only(&dir, 2);

  hio::Runtime::new()?.block_on(async {
    let mut pg = PgClient::connect(&pg_client_cfg(pg1.port(), "sy1-41-p1"))
      .await
      .map_err(|e| format!("{e:?}"))?;
    pg.query("CREATE TABLE sy1_41_items (id INT PRIMARY KEY, payload TEXT)")
      .await
      .map_err(|e| format!("{e:?}"))?;
    for id in 1..=12_u32 {
      let sql = format!("INSERT INTO sy1_41_items (id, payload) VALUES ({id}, 'row-{id:02}')");
      pg.query(&sql).await.map_err(|e| format!("{e:?}"))?;
    }
    pg.close().await;
    Ok::<(), Box<dyn Error>>(())
  })?;

  let mut cli_cfg = build_remote_cli_cfg(&cli_dir, vec![NodeRole::Compact])?;
  cli_cfg.node.kv_peer_li = vec![peer1];
  cli_cfg.node.obj_peer_li = vec![peer_offset(peer1, 1)];
  let cli_roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[])?;

  let mut shard_keys = Vec::with_capacity(shard_cnt as usize);
  hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = Box::pin(boot_node_obj(&cli_cfg, cli_roles, 0, &stop)).await?;
    let (kv_opt, kv_hs) = Box::pin(boot_node_kv(&cli_cfg, cli_roles, 9, 0, obj_opt, &stop)).await?;
    let kv = kv_opt.ok_or("missing remote kv client in phase 1")?;

    for sid in 0..u64::from(shard_cnt) {
      let key = find_key_for_shard(&kv, sid, "r2to3")?;
      let val = format!("shard-val-{sid}").into_bytes();
      let fence = [kv.shard_fence(&key).map_err(|e| format!("{e:?}"))?];
      kv.write_batch(
        &fence,
        &[WriteItem {
          key: key.clone(),
          op: WriteOp::Put(val.clone()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .map_err(|e| format!("{e:?}"))?;
      // Flush SSTs & manifest edits on shards that change core ownership across 2 -> 3 workers.
      if sid == 2 || sid == 5 {
        write_shard_bulk(&kv, sid, "r2to3-flush", 24_576, 16, &fence).await?;
      }
      shard_keys.push((sid, key, val));
    }

    stop_and_join(&stop, kv_hs, obj_hs).await;
    Ok::<(), Box<dyn Error>>(())
  })?;

  drop(stop_tx1);
  join_topology(h1)?;
  assert_single_obj_dir_only(&dir, 2);

  // Phase 2: Restart with worker_core_cnt = 3 (total_cores = 4) against the same data_dir.
  let peer2 = free_peer_block()?;
  let (cfg2, pg2) = build_pg_node_cfg(&dir, roles, 3, Some(peer2), shard_cnt, None)?;
  let admin2 = cfg2.admin_listen;
  let (stop_tx2, stop_rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .name(String::from("sy1_41_phase2"))
    .spawn(move || run_topology_until_unpinned(cfg2, stop_rx2))?;
  wait_ready(admin2, Some(pg2))?;
  assert_single_obj_dir_only(&dir, 3);

  hio::Runtime::new()?.block_on(async {
    let mut pg = PgClient::connect(&pg_client_cfg(pg2.port(), "sy1-41-p2"))
      .await
      .map_err(|e| format!("{e:?}"))?;
    let res = pg
      .query("SELECT id, payload FROM sy1_41_items ORDER BY id")
      .await
      .map_err(|e| format!("{e:?}"))?;
    assert_eq!(res.row_cnt(), 12, "all 12 table rows must survive restart");
    for (idx, row) in res.row_li.iter().enumerate() {
      let id = idx + 1;
      assert_eq!(row[0].as_deref(), Some(format!("{id}").as_bytes()));
      assert_eq!(row[1].as_deref(), Some(format!("row-{id:02}").as_bytes()));
    }
    pg.close().await;
    Ok::<(), Box<dyn Error>>(())
  })?;

  cli_cfg.node.kv_peer_li = vec![peer2];
  cli_cfg.node.obj_peer_li = vec![peer_offset(peer2, 1)];
  hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("missing remote obj client in phase 2")?;
    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 9, 0, Some(obj.clone()), &stop).await?;
    let kv = kv_opt.ok_or("missing remote kv client in phase 2")?;

    for (sid, key, expected_val) in &shard_keys {
      let got = kv
        .get(key, None, None)
        .await
        .map_err(|e| format!("{e:?}"))?;
      assert_eq!(
        got.as_ref(),
        Some(expected_val),
        "shard {sid} key missing after 2 -> 3 worker_core_cnt restart"
      );
      let prefix = format!("shard/{sid}/");
      let page = obj
        .list_page(&ListPageReq {
          prefix: prefix.into_boxed_str(),
          start_after: None,
          limit: 64,
        })
        .await?;
      assert!(
        !page.item_li.is_empty(),
        "shard {sid} objects/manifests must remain visible in unified obj store"
      );
      for meta in &page.item_li {
        let obj_data = obj.get(&meta.key).await?;
        assert_eq!(obj_data.meta.key, meta.key);
      }
    }

    stop_and_join(&stop, kv_hs, obj_hs).await;
    Ok::<(), Box<dyn Error>>(())
  })?;

  drop(stop_tx2);
  join_topology(h2)?;
  assert_single_obj_dir_only(&dir, 3);
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&cli_dir);
  Ok(())
}
