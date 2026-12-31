//! Integration tests for SY1_44 `ec_pool` cold-start structured retry convergence,
//! attempt bounds, cancellation safety, and immediate terminal error abort via `boot_node_obj`.

#![cfg(feature = "role-obj")]

use core::{
  error::Error,
  future::Future,
  pin::pin,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  cell::RefCell,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::{FreshGroup, ObjRpcServer, PoolSlotHandle};
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineId, Epoch};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{node::boot_node_obj, obj_adapter::LocalDiskObj},
};
use clap_args::clap::Command;
use hio::{
  Either, JoinHandle, PlatDriver, Runtime, current_net_core, select, spawn_local, time::timeout,
  yield_now,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};

type TestRes = Result<(), Box<dyn Error>>;

#[path = "sy1_44_ec_pool_retry_test/corrupt_terminal.rs"]
mod corrupt_terminal;

const MAX_COLD_START_ATTEMPT: usize = 12;
const M_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
const M_TOPO_HEAD_KEY: &str = "m/sys/pool/topo/head";
const M_TOPO_GEN_KEY: &str = "m/sys/pool/topo/g/0000000000000001";
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, PartialEq, Eq)]
enum FaultOp {
  Get,
  Put,
}

#[derive(Clone, Copy)]
enum FaultKind {
  QuorumUnavailable,
  UnresolvedPrepare,
  Backend(&'static str),
}

impl FaultKind {
  fn to_obj_err(self) -> ObjErr {
    match self {
      Self::QuorumUnavailable => ObjErr::QuorumUnavailable("wal quorum unreachable"),
      Self::UnresolvedPrepare => {
        ObjErr::UnresolvedPrepare("wal prepared slot clear retry exhausted")
      }
      Self::Backend(msg) => ObjErr::Backend(msg.into()),
    }
  }
}

#[derive(Clone)]
struct FaultPlan {
  op: FaultOp,
  key: &'static str,
  skip_first: usize,
  fail_limit: usize,
  kind: FaultKind,
  stop_after_hit: Option<(usize, Shutdown)>,
}

#[derive(Default)]
struct FaultState {
  plan: Option<FaultPlan>,
  skip_seen: usize,
  hit_cnt: usize,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  vol_uuid: [u8; 16],
  state: Rc<RefCell<FaultState>>,
}

impl FaultObjStore {
  fn new(vol_uuid: [u8; 16], plan: Option<FaultPlan>) -> Self {
    Self {
      inner: MemObjStore::new(),
      vol_uuid,
      state: Rc::new(RefCell::new(FaultState {
        plan,
        skip_seen: 0,
        hit_cnt: 0,
      })),
    }
  }

  fn hit_cnt(&self) -> usize {
    self.state.borrow().hit_cnt
  }

  fn reset_plan(&self, plan: Option<FaultPlan>) {
    let mut st = self.state.borrow_mut();
    st.plan = plan;
    st.skip_seen = 0;
    st.hit_cnt = 0;
  }

  fn check_fault(&self, op: FaultOp, key: &ObjKey) -> Option<ObjErr> {
    let mut st = self.state.borrow_mut();
    let plan = st.plan.as_ref()?.clone();
    if plan.op != op || key.as_str() != plan.key {
      return None;
    }
    if st.skip_seen < plan.skip_first {
      st.skip_seen += 1;
      return None;
    }
    st.hit_cnt += 1;
    let hit = st.hit_cnt;
    if let Some((trigger_at, ref stop)) = plan.stop_after_hit
      && hit == trigger_at
    {
      stop.trigger();
    }
    if hit <= plan.fail_limit {
      return Some(plan.kind.to_obj_err());
    }
    None
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(err) = self.check_fault(FaultOp::Put, key) {
      return Err(err);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if let Some(err) = self.check_fault(FaultOp::Get, key) {
      return Err(err);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  fn cluster_identity(&self) -> Option<[u8; 16]> {
    Some(self.vol_uuid)
  }
}

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    self.inner.probe_direct_transfer(key, range).await
  }
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_dir(tag: &str) -> Result<CleanDir, Box<dyn Error>> {
  let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-sy1-44-{tag}-{}-{nanos}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(CleanDir(dir))
}

fn loopback(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn bind_ephemeral_plain_ep() -> Result<(PlainEndpoint<PlatDriver>, SocketAddr), Box<dyn Error>> {
  let cfg = PlainCfg::new(DcidRoute::new(0, 0));
  let ep = PlainEndpoint::bind(current_net_core(), loopback(0), cfg)?;
  let addr = ep.local_addr()?;
  Ok((ep, addr))
}

fn reserve_node_peer_base(
  excluded_port_li: &[u16],
) -> Result<(SocketAddr, [UdpSocket; 2]), Box<dyn Error>> {
  for _ in 0..64 {
    let Ok(sock0) = UdpSocket::bind(loopback(0)) else {
      continue;
    };
    let base = sock0.local_addr()?.port();
    if !(2..=u16::MAX - 2).contains(&base) {
      continue;
    }
    let obj_port = base + 1;
    if excluded_port_li.contains(&base) || excluded_port_li.contains(&obj_port) {
      continue;
    }
    if let Ok(sock1) = UdpSocket::bind(loopback(obj_port)) {
      return Ok((loopback(base), [sock0, sock1]));
    }
  }
  Err("failed to reserve contiguous peer_listen and obj rpc ports".into())
}

fn obj_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 1)
}

fn build_ec_cfg(
  dir: &Path,
  peer_base: SocketAddr,
  peer1: SocketAddr,
  peer2: SocketAddr,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  let drive_dir = dir.join("d0");
  fs::create_dir_all(&drive_dir)?;
  let obj_self = obj_addr(peer_base);
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.obj_peer_li = vec![obj_self, peer1, peer2];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: drive_dir,
    io_budget_cost: 2048,
    ec_k: 2,
    ec_m: 1,
  }];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

fn build_fresh_group(peer0_obj: SocketAddr, peer1: SocketAddr, peer2: SocketAddr) -> FreshGroup {
  let mut addr_li = [peer0_obj, peer1, peer2];
  addr_li.sort_by_key(|a| a.port());
  FreshGroup {
    ec_k: 2,
    ec_m: 1,
    members: addr_li.iter().map(ToString::to_string).collect(),
  }
}

async fn serve_peer(
  srv: ObjRpcServer<PlatDriver, FaultObjStore>,
  stop: Shutdown,
) -> Result<(), String> {
  let mut serve = pin!(srv.serve());
  match select(stop.wait(), &mut serve).await {
    Either::Left(()) => {
      srv.begin_drain();
      let _ = timeout(Duration::from_millis(200), serve).await;
      Ok(())
    }
    Either::Right(res) => res.map_err(|err| err.to_string()),
  }
}

struct PeerClusterHarness {
  dir: CleanDir,
  cfg: DaemonCfg,
  roles: ResolvedRoles,
  peer1: FaultObjStore,
  peer2: FaultObjStore,
  peer_stop: Shutdown,
  peer_task_li: Vec<JoinHandle<Result<(), String>>>,
}

impl PeerClusterHarness {
  fn setup(
    tag: &str,
    plan1: Option<FaultPlan>,
    plan2: Option<FaultPlan>,
  ) -> Result<Self, Box<dyn Error>> {
    let dir = unique_dir(tag)?;
    let (ep1, addr1) = bind_ephemeral_plain_ep()?;
    let (ep2, addr2) = bind_ephemeral_plain_ep()?;
    let (peer_base, reserved_sock_li) = reserve_node_peer_base(&[addr1.port(), addr2.port()])?;
    let (cfg, roles) = build_ec_cfg(&dir.0, peer_base, addr1, addr2)?;
    let fresh = build_fresh_group(obj_addr(peer_base), addr1, addr2);

    let uuid1 = [0xA1; 16];
    let uuid2 = [0xB2; 16];
    let peer1 = FaultObjStore::new(uuid1, plan1);
    let peer2 = FaultObjStore::new(uuid2, plan2);

    let srv1 = ObjRpcServer::new_multi_with_pool_handle(
      ep1,
      vec![(peer1.clone(), uuid1)],
      PoolSlotHandle::<FaultObjStore>::new(),
    )?
    .with_fresh_mount(Some(fresh.clone()));
    let srv2 = ObjRpcServer::new_multi_with_pool_handle(
      ep2,
      vec![(peer2.clone(), uuid2)],
      PoolSlotHandle::<FaultObjStore>::new(),
    )?
    .with_fresh_mount(Some(fresh));

    let peer_stop = Shutdown::new();
    let t1 = spawn_local(serve_peer(srv1, peer_stop.clone()));
    let t2 = spawn_local(serve_peer(srv2, peer_stop.clone()));
    drop(reserved_sock_li);

    Ok(Self {
      dir,
      cfg,
      roles,
      peer1,
      peer2,
      peer_stop,
      peer_task_li: vec![t1, t2],
    })
  }

  async fn shutdown(self) {
    self.peer_stop.trigger();
    for task in self.peer_task_li {
      let _ = task.await;
    }
    yield_now().await;
    drop(self.dir);
  }
}

async fn run_boot_expect_ok(
  tag: &str,
  plan1: Option<FaultPlan>,
  plan2: Option<FaultPlan>,
) -> Result<(usize, usize), Box<dyn Error>> {
  let harness = PeerClusterHarness::setup(tag, plan1, plan2)?;
  let node_stop = Shutdown::new();
  let (obj_opt, handle_li) = boot_node_obj(&harness.cfg, harness.roles, 0, &node_stop).await?;
  assert!(obj_opt.is_some(), "{tag}: expected NodeObjStore::Pool");
  let hits = (harness.peer1.hit_cnt(), harness.peer2.hit_cnt());
  drop(obj_opt);
  node_stop.trigger();
  for h in handle_li {
    let _ = h.await;
  }
  harness.shutdown().await;
  Ok(hits)
}

async fn run_boot_expect_err(
  tag: &str,
  plan1: Option<FaultPlan>,
  plan2: Option<FaultPlan>,
  stop: Shutdown,
) -> Result<(String, usize, usize), Box<dyn Error>> {
  let harness = PeerClusterHarness::setup(tag, plan1, plan2)?;
  let err = match boot_node_obj(&harness.cfg, harness.roles, 0, &stop).await {
    Ok((obj_opt, handle_li)) => {
      drop(obj_opt);
      stop.trigger();
      for h in handle_li {
        let _ = h.await;
      }
      harness.shutdown().await;
      return Err(format!("{tag}: expected boot_node_obj failure, got Ok").into());
    }
    Err(err) => err.to_string(),
  };
  let hits = (harness.peer1.hit_cnt(), harness.peer2.hit_cnt());
  harness.shutdown().await;
  Ok((err, hits.0, hits.1))
}

impl FaultPlan {
  const fn new(
    op: FaultOp,
    key: &'static str,
    skip_first: usize,
    fail_limit: usize,
    kind: FaultKind,
  ) -> Self {
    Self {
      op,
      key,
      skip_first,
      fail_limit,
      kind,
      stop_after_hit: None,
    }
  }

  fn with_stop(mut self, trigger_at: usize, stop: Shutdown) -> Self {
    self.stop_after_hit = Some((trigger_at, stop));
    self
  }
}

#[derive(Clone, Copy)]
struct OkHitExpect {
  min_hits: usize,
  commit_max_lo: usize,
  commit_max_hi: usize,
  /// When both remote peers form the 2-of-3 quorum commit and the local disk lags,
  /// `vol_owner::find_pool_layout` probes one remote peer once after commit, yielding
  /// `(commit_max_hi + 1, commit_max_hi)` (or swapped).
  allow_fallback_probe: bool,
}

impl OkHitExpect {
  const fn exact_commit(min_hits: usize, commit_max: usize) -> Self {
    Self::commit_window(min_hits, commit_max, commit_max)
  }

  const fn commit_window(min_hits: usize, commit_max_lo: usize, commit_max_hi: usize) -> Self {
    Self {
      min_hits,
      commit_max_lo,
      commit_max_hi,
      allow_fallback_probe: false,
    }
  }

  const fn with_fallback_probe(mut self) -> Self {
    self.allow_fallback_probe = true;
    self
  }
}

#[derive(Clone, Copy)]
struct FaultTarget {
  op: FaultOp,
  key: &'static str,
  skip_first: usize,
  kind: FaultKind,
}

async fn verify_transient_retry_cycle(
  tag_prefix: &str,
  target: FaultTarget,
  exhaust_subs: [&str; 2],
  expect: OkHitExpect,
) -> Result<(usize, usize, usize), Box<dyn Error>> {
  let FaultTarget {
    op,
    key,
    skip_first,
    kind,
  } = target;
  let recover = FaultPlan::new(op, key, skip_first, 3, kind);
  let (h1, h2) = run_boot_expect_ok(
    &format!("{tag_prefix}-ok"),
    Some(recover.clone()),
    Some(recover),
  )
  .await?;
  let ok_min = h1.min(h2);
  let ok_max = h1.max(h2);
  let commit_ok =
    ok_min >= expect.min_hits && (expect.commit_max_lo..=expect.commit_max_hi).contains(&ok_max);
  let fallback_ok = expect.allow_fallback_probe
    && ok_min == expect.commit_max_hi
    && ok_max == expect.commit_max_hi + 1;
  assert!(
    commit_ok || fallback_ok,
    "{tag_prefix}: expected recovery hits with min>={} and max in {}..={} (fallback_probe={}), got ({h1}, {h2})",
    expect.min_hits,
    expect.commit_max_lo,
    expect.commit_max_hi,
    expect.allow_fallback_probe
  );

  let exhaust = FaultPlan::new(op, key, skip_first, usize::MAX, kind);
  let (err, ex_h1, ex_h2) = run_boot_expect_err(
    &format!("{tag_prefix}-max"),
    Some(exhaust.clone()),
    Some(exhaust),
    Shutdown::new(),
  )
  .await?;
  assert!(
    err.contains(exhaust_subs[0]) && err.contains(exhaust_subs[1]),
    "{tag_prefix}: unexpected exhaustion error: {err}"
  );
  assert_eq!(
    (ex_h1, ex_h2),
    (MAX_COLD_START_ATTEMPT, MAX_COLD_START_ATTEMPT),
    "{tag_prefix}: expected exact MAX_COLD_START_ATTEMPT bound"
  );

  let stop = Shutdown::new();
  let cancel_p1 = FaultPlan::new(op, key, skip_first, usize::MAX, kind).with_stop(2, stop.clone());
  let cancel_p2 = FaultPlan::new(op, key, skip_first, usize::MAX, kind);
  let (err, c_h1, c_h2) = run_boot_expect_err(
    &format!("{tag_prefix}-stop"),
    Some(cancel_p1),
    Some(cancel_p2),
    stop,
  )
  .await?;
  assert!(
    err.contains("aborted on stop"),
    "{tag_prefix}: unexpected cancellation error: {err}"
  );
  assert_eq!(
    (c_h1, c_h2),
    (2, 2),
    "{tag_prefix}: cancelled backoff must not enqueue another attempt"
  );
  Ok((ok_max, ex_h1.max(ex_h2), c_h1.max(c_h2)))
}

#[test]
fn sy1_44_ec_layout_quorum_unavailable_retries_exhausts_and_cancels() -> TestRes {
  let rt = Runtime::new()?;
  let (ok_max, exhaust_hits, cancel_hits) = rt.block_on(Box::pin(verify_transient_retry_cycle(
    "layout-quorum",
    FaultTarget {
      op: FaultOp::Get,
      key: M_LAYOUT_KEY,
      skip_first: 1,
      kind: FaultKind::QuorumUnavailable,
    },
    ["read pool_layout failed", "quorum unavailable"],
    // `sync_committed_all` adds `discover_quorum` (+1) plus `repair_slot_on` (+0..=+1)
    // on remote replicas beyond the base `6..=7` commit window.
    OkHitExpect::commit_window(8, 8, 9).with_fallback_probe(),
  )))?;
  assert!((8..=10).contains(&ok_max), "unexpected ok_max: {ok_max}");
  assert_eq!(exhaust_hits, MAX_COLD_START_ATTEMPT);
  assert_eq!(cancel_hits, 2);
  Ok(())
}

#[test]
fn sy1_44_ec_layout_unresolved_prepare_retries_exhausts_and_cancels() -> TestRes {
  let rt = Runtime::new()?;
  let (ok_max, exhaust_hits, cancel_hits) = rt.block_on(Box::pin(verify_transient_retry_cycle(
    "layout-unresolved",
    FaultTarget {
      op: FaultOp::Put,
      key: M_LAYOUT_KEY,
      skip_first: 0,
      kind: FaultKind::UnresolvedPrepare,
    },
    ["read pool_layout failed", "object not found"],
    OkHitExpect::exact_commit(4, 5),
  )))?;
  assert_eq!(ok_max, 5);
  assert_eq!(exhaust_hits, MAX_COLD_START_ATTEMPT);
  assert_eq!(cancel_hits, 2);
  Ok(())
}

#[test]
fn sy1_44_ec_pool_open_quorum_unavailable_and_unresolved_prepare_retry_exhaust_and_cancel()
-> TestRes {
  let rt = Runtime::new()?;
  let (quorum, unresolved) = rt.block_on(Box::pin(async {
    let q = verify_transient_retry_cycle(
      "open-quorum",
      FaultTarget {
        op: FaultOp::Get,
        key: M_TOPO_HEAD_KEY,
        skip_first: 0,
        kind: FaultKind::QuorumUnavailable,
      },
      ["PoolCluster open failed", "quorum unavailable"],
      // `sync_committed_all` adds `discover_quorum` (+1) plus `repair_slot_on` (+0..=+1)
      // on remote replicas beyond the base `7..=8` commit window.
      OkHitExpect::commit_window(9, 9, 10),
    )
    .await?;
    let u = verify_transient_retry_cycle(
      "open-unresolved",
      FaultTarget {
        op: FaultOp::Put,
        key: M_TOPO_GEN_KEY,
        skip_first: 0,
        kind: FaultKind::UnresolvedPrepare,
      },
      ["PoolCluster open failed", "unresolved prepare"],
      OkHitExpect::exact_commit(4, 5),
    )
    .await?;
    Ok::<_, Box<dyn Error>>((q, u))
  }))?;
  assert!(
    (9..=10).contains(&quorum.0),
    "unexpected open-quorum ok_max: {}",
    quorum.0
  );
  assert_eq!((quorum.1, quorum.2), (MAX_COLD_START_ATTEMPT, 2));
  assert_eq!(unresolved, (5, MAX_COLD_START_ATTEMPT, 2));
  Ok(())
}

#[test]
fn sy1_44_ec_pool_backend_terminal_error_aborts_immediately() -> TestRes {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Terminal ObjErr::Backend during resolve_or_persist_ec_layout aborts on attempt 0.
    let layout_backend = FaultPlan {
      op: FaultOp::Put,
      key: M_LAYOUT_KEY,
      skip_first: 0,
      fail_limit: usize::MAX,
      kind: FaultKind::Backend("fatal layout disk failure"),
      stop_after_hit: None,
    };
    let (err, h1, h2) = run_boot_expect_err(
      "layout-backend-fatal",
      Some(layout_backend.clone()),
      Some(layout_backend),
      Shutdown::new(),
    )
    .await?;
    assert!(
      err.contains("persist pool_layout failed") && err.contains("fatal layout disk failure"),
      "unexpected layout backend error: {err}"
    );
    assert_eq!((h1, h2), (1, 1));

    // 2. Terminal ObjErr::Backend during PoolCluster::open aborts on attempt 0.
    let open_backend = FaultPlan {
      op: FaultOp::Put,
      key: M_TOPO_GEN_KEY,
      skip_first: 0,
      fail_limit: usize::MAX,
      kind: FaultKind::Backend("fatal topo disk failure"),
      stop_after_hit: None,
    };
    let (err, h1, h2) = run_boot_expect_err(
      "open-backend-fatal",
      Some(open_backend.clone()),
      Some(open_backend),
      Shutdown::new(),
    )
    .await?;
    assert!(
      err.contains("PoolCluster open failed") && err.contains("fatal topo disk failure"),
      "unexpected open backend error: {err}"
    );
    assert_eq!((h1, h2), (1, 1));

    Ok(())
  }))
}
