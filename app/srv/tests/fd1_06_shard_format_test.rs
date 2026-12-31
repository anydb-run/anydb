//! `FD1_06` regression tests: the durable virtual shard count is independent of runtime core count.

#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-consensus",
  feature = "role-sql"
))]

use core::{cell::Cell, error::Error, fmt::Display, future::Future};
use std::{
  collections::BTreeSet,
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    bootstrap::ListenerHandle,
    kv_adapter::NodeKvBackend,
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::boot_node_witness_with_relay,
    run_generic_topology_until_unpinned as run_generic_node, run_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, rt::run_each_unpinned_with, spawn_local};
use hio_chan::{MAsyncTx, mpmc};

type Res<T> = Result<T, Box<dyn Error>>;
type TestResult = Res<()>;
type BootErr = String;
type TaskRes = Result<CoreOut, BootErr>;
type SigTx<'a> = Option<&'a MAsyncTx<mpmc::Ring<()>>>;
type PgRows = Vec<Vec<Option<Vec<u8>>>>;

const DEFAULT_SHARD_CNT: u32 = 64;
const ROUTE_ALG_MEMENTO_V1: u16 = 1;
const SHARD_FORMAT_KEY: &str = "sys/kv/shard_format";
// Header (12) + reserved zeros (12) + CRC32C trailer (4).
const SHARD_FORMAT_LEN: usize = 28;
const JOIN_PREFIX: &str = "fd1-06-join";

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> Res<PathBuf> {
  let seq = SEQ.with(|c| c.replace(c.get() + 1) + 1);
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-fd1-06-{tag}-{}-{seq}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_tcp_addr() -> Res<SocketAddr> {
  Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?)
}

fn free_peer_block() -> Res<SocketAddr> {
  let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
  for _ in 0..48 {
    let Ok(u0) = UdpSocket::bind("127.0.0.1:0") else {
      continue;
    };
    let base = u0.local_addr()?.port();
    let free = |off: u16| UdpSocket::bind((lo, base + off)).is_ok();
    if base < 65_000 && free(1) && free(2) {
      return Ok(SocketAddr::new(lo, base));
    }
  }
  Err("failed to reserve 3 consecutive UDP ports".into())
}

fn fixture_cfg(dir: &Path, peer_base: SocketAddr) -> Res<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.admin_listen = free_tcp_addr()?;
  cfg.admin_uds = None;
  cfg.node.nvme_li.clear();
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.s3_enabled = false;
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.enabled_role_li = vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Obj];
  cfg.node.shard_count = None;
  cfg.node.init_shard_li = None;
  cfg.node.consensus_peer_li.clear();
  cfg.node.kv_peer_li.clear();
  cfg.node.obj_peer_li.clear();
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn node_cfg(dir: &Path, node_id: u32, role_li: Vec<NodeRole>) -> Res<(DaemonCfg, SocketAddr)> {
  let peer_base = free_peer_block()?;
  let mut cfg = fixture_cfg(dir, peer_base)?;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.node.enabled_role_li = role_li;
  Ok((cfg, peer_base))
}

fn pg_seedless_cfg(dir: &Path, cores: usize, cnt: Option<u32>) -> Res<(DaemonCfg, SocketAddr)> {
  let mut cfg = fixture_cfg(dir, free_peer_block()?)?;
  cfg.engine.shared.worker_core_cnt = cores;
  cfg.node.shard_count = cnt;
  let pg_addr = free_tcp_addr()?;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = pg_addr;
  }
  Ok((cfg, pg_addr))
}

fn healthz_ok(admin: SocketAddr) -> bool {
  let Ok(mut stream) = TcpStream::connect(admin) else {
    return false;
  };
  let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n");
  if stream.write_all(req.as_bytes()).is_err() {
    return false;
  }
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  stream.read_to_string(&mut out).is_ok() && out.starts_with("HTTP/1.1 200")
}

fn wait_ready(admin: SocketAddr, extra_tcp: Option<SocketAddr>) -> TestResult {
  for _ in 0..200 {
    if healthz_ok(admin) && extra_tcp.is_none_or(|addr| TcpStream::connect(addr).is_ok()) {
      return Ok(());
    }
    std_sleep(Duration::from_millis(40));
  }
  Err(format!("node admin endpoint {admin} did not become ready in time").into())
}

fn join_topology(handle: JoinHandle<Result<(), SrvError>>) -> TestResult {
  handle.join().map_err(|_| "topology join panicked")??;
  Ok(())
}

fn block_on<T>(fut: impl Future<Output = Res<T>>) -> Res<T> {
  Runtime::new()?.block_on(Box::pin(fut))
}

async fn open_disk(dir: &Path) -> Res<DiskObjStore> {
  Ok(DiskObjStore::open_dir(DiskCfg::new(dir.join("obj-core-0"))).await?)
}

async fn list_keys(disk: &DiskObjStore, prefix: &str) -> Res<Vec<String>> {
  let (mut out, mut req) = (Vec::new(), ListPageReq::prefix(prefix, 256));
  loop {
    let page = disk.list_page(&req).await?;
    out.extend(page.item_li.iter().map(|meta| meta.key.as_str().to_owned()));
    req.start_after = page.next_cursor;
    if !page.truncated || req.start_after.is_none() {
      break;
    }
  }
  out.sort();
  Ok(out)
}

fn read_persisted_format(dir: &Path) -> Res<Option<(u32, u16)>> {
  block_on(Box::pin(async {
    let disk = open_disk(dir).await?;
    let key = ObjKey::parse(SHARD_FORMAT_KEY)?;
    match disk.get(&key).await {
      Ok(obj) => {
        let raw = &obj.data;
        if raw.len() != SHARD_FORMAT_LEN
          || raw[0..4] != *b"ADSF"
          || u16::from_le_bytes([raw[4], raw[5]]) != 1
        {
          return Err("invalid shard format record header".into());
        }
        let ver = u16::from_le_bytes([raw[6], raw[7]]);
        let cnt = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
        Ok(Some((cnt, ver)))
      }
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }))
}

fn publish_format_record(dir: &Path, cnt: u32, ver: u16) -> TestResult {
  block_on(Box::pin(async {
    let disk = open_disk(dir).await?;
    let key = ObjKey::parse(SHARD_FORMAT_KEY)?;
    let mut raw = [0_u8; SHARD_FORMAT_LEN];
    raw[0..4].copy_from_slice(b"ADSF");
    raw[4..6].copy_from_slice(&1_u16.to_le_bytes());
    raw[6..8].copy_from_slice(&ver.to_le_bytes());
    raw[8..12].copy_from_slice(&cnt.to_le_bytes());
    assert!(crc32c_simd::seal_tagged_frame(&mut raw));
    disk.put(&key, &raw, PutCond::if_absent()).await?;
    Ok(())
  }))
}

fn remove_format_record(dir: &Path) -> TestResult {
  block_on(Box::pin(async {
    let disk = open_disk(dir).await?;
    let key = ObjKey::parse(SHARD_FORMAT_KEY)?;
    disk.delete(&key, DeleteCond::any()).await?;
    Ok(())
  }))
}

fn shard_object_keys(dir: &Path) -> Res<Vec<String>> {
  block_on(Box::pin(async {
    let disk = open_disk(dir).await?;
    list_keys(&disk, "shard/").await
  }))
}

fn shard_scope_ids(dir: &Path) -> Res<BTreeSet<u64>> {
  let ids: BTreeSet<u64> = shard_object_keys(dir)?
    .iter()
    .filter_map(|key| key.split('/').nth(1).and_then(|id| id.parse().ok()))
    .collect();
  Ok(ids)
}

/// One written key with its value, virtual shard, and lease epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Recorded(Vec<u8>, Vec<u8>, u64, u64);

fn boot_err(err: impl Display) -> BootErr {
  err.to_string()
}

#[derive(Clone)]
enum CoreTask {
  Idle,
  Write {
    prefix: String,
    shard_li: Vec<u64>,
  },
  Read {
    expect_li: Vec<Recorded>,
    scan_prefix: Option<String>,
  },
}

#[derive(Debug, Clone, Default)]
struct CoreOut {
  recorded: Vec<Recorded>,
  readback: Vec<(Vec<u8>, Option<Vec<u8>>, u64)>,
  scan: Vec<(Vec<u8>, Vec<u8>)>,
}

async fn run_task(kv: &NodeKvBackend, task: &CoreTask) -> TaskRes {
  let mut out = CoreOut::default();
  match task {
    CoreTask::Idle => {}
    CoreTask::Write { prefix, shard_li } => {
      for &sid in shard_li {
        let key = (0..16_384_u32)
          .map(|idx| format!("{prefix}-s{sid}-{idx}").into_bytes())
          .find(|key| kv.shard_fence(key).is_ok_and(|fence| fence.shard.0 == sid))
          .ok_or_else(|| boot_err(format!("failed to find probe key for shard {sid}")))?;
        let val = format!("{prefix}:shard={sid}:v=1").into_bytes();
        let fence = kv.shard_fence(&key).map_err(boot_err)?;
        let op = WriteOp::Put(val.clone());
        let item = WriteItem {
          key: key.clone(),
          op,
          cond: WriteCond::None,
        };
        kv.write_batch(&[fence], &[item], None)
          .await
          .map_err(boot_err)?;
        out.recorded.push(Recorded(key, val, sid, fence.epoch.0));
      }
    }
    CoreTask::Read {
      expect_li,
      scan_prefix,
    } => {
      for exp in expect_li {
        let fence = kv.shard_fence(&exp.0).map_err(boot_err)?;
        let got = kv.get(&exp.0, None, None).await.map_err(boot_err)?;
        out.readback.push((exp.0.clone(), got, fence.shard.0));
      }
      if let Some(scan_prefix) = scan_prefix {
        let mut end = scan_prefix.as_bytes().to_vec();
        if let Some(last) = end.last_mut() {
          *last += 1;
        }
        let range = KeyRange::forward(scan_prefix.clone(), end, 256);
        let pairs = kv.scan(&range, None, None).await.map_err(boot_err)?;
        out.scan = pairs.into_iter().map(|p| (p.key, p.val)).collect();
      }
    }
  }
  Ok(out)
}

async fn shutdown_core(stop: &Shutdown, handles: Vec<ListenerHandle>, sig: SigTx<'_>) {
  if let Some(tx) = sig {
    while tx.try_send(()).is_ok() {}
  }
  stop.trigger();
  for h in handles {
    let _ = h.await;
  }
}

async fn boot_core(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  mesh: &KvNodeMesh,
  core_idx: usize,
  stop: &Shutdown,
  task: &CoreTask,
  sig: SigTx<'_>,
) -> TaskRes {
  let node_id = cfg.engine.shared.node_id.unwrap_or(1);
  let mut handles = Vec::new();
  let booted: Result<Option<NodeKvBackend>, SrvError> = async {
    let (obj_opt, obj_h) = boot_node_obj(cfg, roles, core_idx, stop).await?;
    handles.extend(obj_h);
    let relay = Some(mesh.witness().clone());
    let w_opt = boot_node_witness_with_relay(cfg, roles, node_id, core_idx, relay, stop).await?;
    handles.extend(w_opt);
    let opts = NodeKvBootOpts {
      node_id,
      core_idx,
      obj: obj_opt,
      mesh: Some(mesh.clone()),
    };
    let (kv_opt, kv_h) = boot_node_kv_with_mesh(cfg, roles, opts, stop).await?;
    handles.extend(kv_h);
    Ok(kv_opt)
  }
  .await;
  let kv_opt = match booted {
    Ok(opt) => opt,
    Err(err) => {
      shutdown_core(stop, handles, sig).await;
      return Err(boot_err(err));
    }
  };
  if core_idx != 0 {
    stop.wait().await;
    shutdown_core(stop, handles, None).await;
    return Ok(CoreOut::default());
  }
  let out = match kv_opt {
    Some(kv) => run_task(&kv, task).await,
    None => Err(boot_err("core 0 aborted before KV ready")),
  };
  shutdown_core(stop, handles, sig).await;
  out
}

fn run_node(cfg: &DaemonCfg, roles: ResolvedRoles, cores: usize, task: CoreTask) -> TaskRes {
  let mesh = KvNodeMesh::new(cores, cfg.node.shard_count.unwrap_or(DEFAULT_SHARD_CNT));
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let cfg_owned = cfg.clone();
  let (sig_tx, sig_rx) = mpmc::bounded_async::<()>(cores.max(2) * 2);
  let outcome_li = run_each_unpinned_with(
    cores,
    |_, _, b| b,
    move |ctx| {
      let core_idx = ctx.core_idx;
      let c = cfg_owned.clone();
      let m = mesh.clone();
      let t = task.clone();
      let tx_opt = (core_idx == 0).then(|| sig_tx.clone());
      let rx_opt = (core_idx != 0).then(|| sig_rx.clone());
      async move {
        let stop = Shutdown::new();
        if let Some(rx) = rx_opt {
          let st = stop.clone();
          let _watcher = spawn_local(async move {
            if rx.recv().await.is_ok() {
              st.trigger();
            }
          });
        }
        boot_core(&c, roles, &m, core_idx, &stop, &t, tx_opt.as_ref()).await
      }
    },
  );
  let mut li = outcome_li.map_err(|err| boot_err(format!("topology threads: {err}")))?;
  if li.is_empty() {
    return Err(boot_err("no cores booted"));
  }
  let core0 = li.remove(0);
  for (idx, res) in li.into_iter().enumerate() {
    res.map_err(|err| boot_err(format!("sibling core {}: {err}", idx + 1)))?;
  }
  core0
}

fn write_keys(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  cores: usize,
  prefix: &str,
  shard_li: &[u64],
) -> Res<CoreOut> {
  let task = CoreTask::Write {
    prefix: String::from(prefix),
    shard_li: shard_li.to_vec(),
  };
  Ok(run_node(cfg, roles, cores, task)?)
}

fn verify_reopen(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  cores: usize,
  prefix: &str,
  expect_li: &[Recorded],
) -> TestResult {
  let task = CoreTask::Read {
    expect_li: expect_li.to_vec(),
    scan_prefix: Some(String::from(prefix)),
  };
  let out = run_node(cfg, roles, cores, task)?;
  assert_eq!(out.readback.len(), expect_li.len(), "readback mismatch");
  for (exp, (key, got, shard)) in expect_li.iter().zip(out.readback.iter()) {
    assert_eq!(key, &exp.0);
    assert_eq!(got.as_deref(), Some(exp.1.as_slice()), "value lost");
    assert_eq!(*shard, exp.2, "key must keep its virtual shard id");
  }
  let mut scan: Vec<_> = expect_li
    .iter()
    .map(|r| (r.0.clone(), r.1.clone()))
    .collect();
  scan.sort();
  assert_eq!(out.scan, scan, "range scan must stay consistent");
  Ok(())
}

fn assert_format_conflict(err: &str, what: &str) -> TestResult {
  if !err.contains("shard format") {
    return Err(format!("shard format conflict {what}: {err}").into());
  }
  Ok(())
}

fn assert_conflict_rejected(
  dir: &Path,
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  bad_cnt: u32,
) -> TestResult {
  let before = shard_object_keys(dir)?;
  let mut bad_cfg = cfg.clone();
  bad_cfg.node.shard_count = Some(bad_cnt);
  let err = match run_node(&bad_cfg, roles, 1, CoreTask::Idle) {
    Ok(_) => {
      return Err(format!("conflicting shard_count {bad_cnt} rejected before ready").into());
    }
    Err(err) => err,
  };
  assert_format_conflict(&err, &format!("shard_count={bad_cnt}"))?;
  let after = shard_object_keys(dir)?;
  assert_eq!(after, before, "conflicting boot wrote shard objects");
  Ok(())
}

#[test]
fn fd1_06_seedless_virtual_shard_cnt_survives_core_changes() -> TestResult {
  let dir = unique_dir("seedless")?;
  let cfg = fixture_cfg(&dir, free_peer_block()?)?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  assert!(roles.kv && roles.obj && roles.sql && !roles.consensus);
  assert!(cfg.node.consensus_peer_li.is_empty() && cfg.node.kv_peer_li.is_empty());

  // Phase 1: seedless 3-core init publishes the 64-shard default format.
  let write_out = write_keys(&cfg, roles, 3, "fd1-06-s", &[0, 2, 63])?;
  let shard_set: BTreeSet<u64> = write_out.recorded.iter().map(|r| r.2).collect();
  assert_eq!(shard_set, BTreeSet::from([0, 2, 63]));
  assert!(write_out.recorded.iter().all(|r| r.3 > 0));
  let persisted = read_persisted_format(&dir)?.ok_or("shard format record missing")?;
  assert_eq!(persisted, (DEFAULT_SHARD_CNT, ROUTE_ALG_MEMENTO_V1));
  let scope1 = shard_scope_ids(&dir)?;
  assert!(scope1.iter().all(|&id| id < u64::from(DEFAULT_SHARD_CNT)));
  assert!(scope1.contains(&2), "shard 2 must own persistent objects");

  // Phase 2: drain and reopen on 2 cores; the durable format stays authoritative.
  verify_reopen(&cfg, roles, 2, "fd1-06-s", &write_out.recorded)?;
  assert_eq!(read_persisted_format(&dir)?, Some(persisted));
  assert_eq!(shard_scope_ids(&dir)?, scope1, "shrink must not add shards");

  // Phase 3: reverse expand to 4 cores; identical shard ids and readback.
  verify_reopen(&cfg, roles, 4, "fd1-06-s", &write_out.recorded)?;
  assert_eq!(shard_scope_ids(&dir)?, scope1, "expand must not add shards");

  // Explicit configuration conflicts fail before ready without takeover.
  for bad_cnt in [2_u32, 3] {
    assert_conflict_rejected(&dir, &cfg, roles, bad_cnt)?;
  }
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn fd1_06_fixed_shard_cnt_control_and_pg_seedless_restart() -> TestResult {
  // Fixed 3-shard control: an explicit shard_count survives a restart that omits it.
  let dir = unique_dir("fixed3")?;
  let mut cfg = fixture_cfg(&dir, free_peer_block()?)?;
  cfg.node.shard_count = Some(3);
  cfg.node.init_shard_li = Some(vec![0, 1, 2]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let write_out = write_keys(&cfg, roles, 3, "fd1-06-fixed", &[2])?;
  assert_eq!(write_out.recorded.len(), 1);
  assert_eq!(write_out.recorded[0].2, 2);

  let rcfg = fixture_cfg(&dir, free_peer_block()?)?;
  let reopen_roles = validate_node_roles(&rcfg, CompiledRoleMask::current(), &[])?;
  assert_eq!(
    read_persisted_format(&dir)?,
    Some((3, ROUTE_ALG_MEMENTO_V1))
  );
  verify_reopen(&rcfg, reopen_roles, 2, "fd1-06-fixed", &write_out.recorded)?;
  assert_conflict_rejected(&dir, &rcfg, reopen_roles, 2)?;
  let _ = fs::remove_dir_all(&dir);

  // PG topology seedless restart across worker_core_cnt changes.
  let pg_dir = unique_dir("pg_seedless")?;
  let create = "CREATE TABLE fd1_06_items (id INT PRIMARY KEY, payload TEXT)";
  let mut insert_li = vec![String::from(create)];
  for id in 1..=12_u32 {
    insert_li.push(format!(
      "INSERT INTO fd1_06_items (id, payload) VALUES ({id}, 'row-{id:02}')"
    ));
  }
  pg_round(&pg_dir, 2, None, "fd1-06-p1", &insert_li)?;
  assert_eq!(
    read_persisted_format(&pg_dir)?,
    Some((DEFAULT_SHARD_CNT, 1))
  );
  let select = String::from("SELECT id, payload FROM fd1_06_items ORDER BY id");
  let rows = pg_round(&pg_dir, 1, None, "fd1-06-p2", &[select])?;
  assert_eq!(rows.len(), 12, "all 12 rows must survive the core shrink");
  for (idx, row) in rows.iter().enumerate() {
    let id = idx + 1;
    assert_eq!(row[0].as_deref(), Some(format!("{id}").as_bytes()));
    assert_eq!(row[1].as_deref(), Some(format!("row-{id:02}").as_bytes()));
  }

  let (cfg3, pg3) = pg_seedless_cfg(&pg_dir, 1, Some(2))?;
  let admin3 = cfg3.admin_listen;
  let before = shard_object_keys(&pg_dir)?;
  let (_stop_tx3, stop_rx3) = mpmc::null_async();
  match run_topology_until_unpinned(cfg3, stop_rx3) {
    Err(err) => assert_format_conflict(&err.to_string(), "pg seedless")?,
    Ok(()) => assert!(
      !healthz_ok(admin3) && TcpStream::connect(pg3).is_err(),
      "conflicting shard_count node must never become ready"
    ),
  }
  assert_eq!(shard_object_keys(&pg_dir)?, before, "no new shards");
  let _ = fs::remove_dir_all(&pg_dir);
  Ok(())
}

/// Boots a seedless PG node, runs `sql` in order, and returns the last statement's rows.
fn pg_round(dir: &Path, cores: usize, cnt: Option<u32>, app: &str, sql: &[String]) -> Res<PgRows> {
  let (cfg, pg) = pg_seedless_cfg(dir, cores, cnt)?;
  let admin = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(cfg, stop_rx))?;
  wait_ready(admin, Some(pg))?;
  let cli = ClientCfg {
    host: String::from("127.0.0.1"),
    port: pg.port(),
    user: String::from("anydb"),
    password: String::from("secret"),
    database: Some(String::from("anydb")),
    org: None,
    keyspace: None,
    application_name: String::from(app),
    ssl: SslMode::Disable,
  };
  let rows = block_on(Box::pin(async {
    let mut client = PgClient::connect(&cli)
      .await
      .map_err(|e| format!("{e:?}"))?;
    let mut rows = Vec::new();
    for stmt in sql {
      rows = client
        .query(stmt)
        .await
        .map_err(|e| format!("{e:?}"))?
        .row_li;
    }
    client.close().await;
    Ok(rows)
  }))?;
  drop(stop_tx);
  join_topology(h)?;
  Ok(rows)
}

#[test]
fn fd1_06_interrupted_format_publication_and_missing_metadata_fail_closed() -> TestResult {
  for round in 0..3_u32 {
    let dir = unique_dir(&format!("interrupt{round}"))?;
    match round {
      0 => {
        // Interrupt before the first publication: empty earlier boot dirs are not KV data.
        fs::create_dir_all(dir.join("obj-core-0"))?;
        fs::create_dir_all(dir.join("witness-node-1"))?;
        let cfg = fixture_cfg(&dir, free_peer_block()?)?;
        let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
        let out = write_keys(&cfg, roles, 2, "fd1-06-r0", &[1])?;
        assert_eq!(read_persisted_format(&dir)?, Some((DEFAULT_SHARD_CNT, 1)));
        let scope = shard_scope_ids(&dir)?;
        verify_reopen(&cfg, roles, 3, "fd1-06-r0", &out.recorded)?;
        verify_reopen(&cfg, roles, 4, "fd1-06-r0", &out.recorded)?;
        assert_eq!(shard_scope_ids(&dir)?, scope);
        assert_conflict_rejected(&dir, &cfg, roles, 4)?;
      }
      1 => {
        // Interrupt right after the first publication, before any KV data exists.
        fs::create_dir_all(dir.join("obj-core-0"))?;
        publish_format_record(&dir, DEFAULT_SHARD_CNT, ROUTE_ALG_MEMENTO_V1)?;
        let mut cfg = fixture_cfg(&dir, free_peer_block()?)?;
        let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
        assert_conflict_rejected(&dir, &cfg, roles, 3)?;
        cfg.node.shard_count = None;
        let out = write_keys(&cfg, roles, 2, "fd1-06-r1", &[2])?;
        verify_reopen(&cfg, roles, 3, "fd1-06-r1", &out.recorded)?;
        assert_eq!(read_persisted_format(&dir)?, Some((DEFAULT_SHARD_CNT, 1)));
      }
      _ => {
        // Explicit consensus node exercises `M_TOPO_INIT_FORMAT` against its witness.
        let mut cfg = fixture_cfg(&dir, free_peer_block()?)?;
        cfg.node.enabled_role_li = vec![
          NodeRole::Sql,
          NodeRole::Kv,
          NodeRole::Obj,
          NodeRole::Consensus,
        ];
        let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
        assert!(roles.consensus);
        let out = write_keys(&cfg, roles, 2, "fd1-06-r2", &[3])?;
        assert_eq!(out.recorded.first().map(|r| r.2), Some(3));
        assert_eq!(read_persisted_format(&dir)?, Some((DEFAULT_SHARD_CNT, 1)));
        verify_reopen(&cfg, roles, 2, "fd1-06-r2", &out.recorded)?;
        assert_conflict_rejected(&dir, &cfg, roles, 4)?;
      }
    }
    let _ = fs::remove_dir_all(&dir);
  }

  // Existing KV data without its authoritative shard format record fails closed.
  let dir = unique_dir("missing_fmt")?;
  let cfg = fixture_cfg(&dir, free_peer_block()?)?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let out = write_keys(&cfg, roles, 2, "fd1-06-m", &[0, 5])?;
  assert_eq!(out.recorded.len(), 2);
  remove_format_record(&dir)?;
  assert!(read_persisted_format(&dir)?.is_none());
  let before = shard_object_keys(&dir)?;
  for sc in [None, Some(DEFAULT_SHARD_CNT)] {
    let mut bad = cfg.clone();
    bad.node.shard_count = sc;
    let err = match run_node(&bad, roles, 1, CoreTask::Idle) {
      Ok(_) => return Err("missing metadata must fail".into()),
      Err(err) => err,
    };
    assert_format_conflict(&err, &format!("missing metadata shard_count={sc:?}"))?;
    assert_eq!(shard_object_keys(&dir)?, before);
  }
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn fd1_06_multinode_consensus_inherits_committed_non_default_shard_cnt() -> TestResult {
  let w_dir = unique_dir("join_w")?;
  let d2 = unique_dir("join_d2")?;
  let d3 = unique_dir("join_d3")?;
  let d4 = unique_dir("join_d4")?;
  // Witness 1 has no configured shard_count, so only its committed format guards joins.
  let (mut w_cfg, w_peer) = node_cfg(&w_dir, 1, vec![NodeRole::Consensus])?;
  let w_addr = SocketAddr::new(w_peer.ip(), w_peer.port() + 2);
  w_cfg.node.consensus_peer_li = vec![(1, w_addr)];
  let w_admin = w_cfg.admin_listen;
  let (w_tx, w_rx) = mpmc::null_async();
  let w_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_node(w_cfg, w_rx))?;
  wait_ready(w_admin, None)?;

  // Node 2 commits the non-default 3-shard format and writes a key in virtual shard 2.
  let (mut cfg2, _) = node_cfg(&d2, 2, vec![NodeRole::Obj, NodeRole::Kv])?;
  cfg2.node.shard_count = Some(3);
  cfg2.node.init_shard_li = Some(vec![0, 1, 2]);
  cfg2.node.consensus_peer_li = vec![(1, w_addr)];
  let roles2 = validate_node_roles(&cfg2, CompiledRoleMask::current(), &[])?;
  let out2 = write_keys(&cfg2, roles2, 1, JOIN_PREFIX, &[2])?;
  assert_eq!(out2.recorded.len(), 1);
  assert_eq!(out2.recorded[0].2, 2);
  assert_eq!(read_persisted_format(&d2)?, Some((3, ROUTE_ALG_MEMENTO_V1)));

  // Node 3 joins with requested_shard_count = 0 and inherits the committed format
  // instead of falling back to the 64-shard default.
  let (mut cfg3, _) = node_cfg(&d3, 3, vec![NodeRole::Obj, NodeRole::Kv])?;
  cfg3.node.init_shard_li = Some(Vec::new());
  cfg3.node.consensus_peer_li = vec![(1, w_addr)];
  let roles3 = validate_node_roles(&cfg3, CompiledRoleMask::current(), &[])?;
  run_node(&cfg3, roles3, 1, CoreTask::Idle)?;
  assert_eq!(read_persisted_format(&d3)?, Some((3, ROUTE_ALG_MEMENTO_V1)));

  // Node 4 requests a conflicting format and is rejected before ready.
  let (mut cfg4, _) = node_cfg(&d4, 4, vec![NodeRole::Obj, NodeRole::Kv])?;
  cfg4.node.shard_count = Some(5);
  cfg4.node.consensus_peer_li = vec![(1, w_addr)];
  let roles4 = validate_node_roles(&cfg4, CompiledRoleMask::current(), &[])?;
  let err = match run_node(&cfg4, roles4, 1, CoreTask::Idle) {
    Ok(_) => return Err("conflicting join must fail".into()),
    Err(err) => err,
  };
  assert_format_conflict(&err, "multinode join shard_count=5")?;
  assert!(read_persisted_format(&d4)?.is_none(), "join wrote format");
  assert!(shard_object_keys(&d4)?.is_empty(), "join wrote shards");

  drop(w_tx);
  join_topology(w_h)?;
  let _ = fs::remove_dir_all(&w_dir);
  Ok(())
}

#[test]
fn fd1_06_distributed_node_without_advertise_endpoint_rejects_startup() -> TestResult {
  let dir = unique_dir("join_no_advertise")?;
  let (mut cfg, peer_base) = node_cfg(&dir, 2, vec![NodeRole::Obj, NodeRole::Kv])?;
  // Distributed seeds exist, but neither `advertise_endpoint_li` nor `peer_listen` is configured.
  cfg.node.peer_listen = None;
  cfg.dir_services.advertise_endpoint_li = None;
  cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(peer_base.ip(), peer_base.port() + 2))];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let err = match run_node(&cfg, roles, 1, CoreTask::Idle) {
    Ok(_) => return Err("distributed KV node without advertise endpoint must fail".into()),
    Err(err) => err,
  };
  if !err.contains("advertise_endpoint_li or peer_listen") {
    return Err(format!("unexpected missing advertise endpoint error: {err}").into());
  }
  assert!(
    read_persisted_format(&dir)?.is_none(),
    "rejected startup must not persist a shard format record"
  );
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
