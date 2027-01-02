#![recursion_limit = "256"]
//! Regression tests for SY1_32: ordered node shutdown (`RPC/mailbox/lease drain -> cache.close()`)
//! and fail-fast `HybridCache::try_with_cfg`.
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  time::Duration,
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmit, open_region_cache};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    bootstrap::await_listener_li,
    node::boot_node_obj,
    node_kv::{
      KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh, boot_node_kv_with_net,
      clamp_budget_for_dir,
    },
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use clap_args::clap::Command;
use hio::{
  PlatDriver, Runtime, current_driver, current_net_core, net::DriverNetCore, spawn_local,
  time::timeout,
};
use hio_cache::{HybridCfg, RecoverMode, RegionCfg};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};
use hio_trait::{
  BufResult, Cap, Domain, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult, NetDriver,
  SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static SY1_32_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = SY1_32_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!(
    "anydb-sy1-32-{tag}-{}-{nonce}-{seq}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let l = TcpListener::bind("127.0.0.1:0")?;
  Ok(l.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn base_cfg(dir: &Path) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

async fn view_lease(
  rpc: &RpcClient<hio::PlatDriver>,
  shard: u64,
) -> Result<Option<WireLeaseView>, Box<dyn Error>> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await?
  {
    LeaseRpcResp::View(v) => Ok(v),
    other => Err(format!("unexpected lease view resp: {other:?}").into()),
  }
}

#[test]
fn sy1_32_shutdown_drains_inflight_reads_and_leases_before_closing_region_cache() -> TestResult {
  let dir = CleanDir(unique_dir("shutdown-order"));
  let peer_base = free_peer_block()?;
  let witness_addr = peer_offset(peer_base, 2);

  let mut w_cfg = base_cfg(&dir.0)?;
  w_cfg.engine.shared.node_id = Some(1);
  w_cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  w_cfg.node.cluster_id = Some(1);
  w_cfg.node.peer_listen = Some(peer_base);
  w_cfg.node.shard_count = Some(4);
  let w_roles = validate_node_roles(&w_cfg, CompiledRoleMask::current(), &[])?;

  let kv_dir = dir.0.join("kv");
  fs::create_dir_all(&kv_dir)?;
  let mut kv_cfg = base_cfg(&kv_dir)?;
  kv_cfg.engine.shared.node_id = Some(2);
  kv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  kv_cfg.node.peer_listen = Some(free_peer_block()?);
  kv_cfg.node.consensus_peer_li = vec![(1, witness_addr)];
  kv_cfg.node.shard_count = Some(4);
  kv_cfg.node.init_shard_li = Some(vec![0, 1, 2, 3]);
  let kv_roles = validate_node_roles(&kv_cfg, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let w_stop = Shutdown::new();
    let mut w_hs = Vec::new();
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &w_cfg,
      w_roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: None,
        cluster_identity: None,
      },
      &w_stop,
    )
    .await?
    {
      w_hs.push(wh);
    }

    let mut written_keys: Vec<(Vec<u8>, u8)> = Vec::new();
    for round in 0..3_usize {
      let mesh = KvNodeMesh::new(1, 4);
      if let Some(dir) = kv_cfg.engine.shared.data_dir.as_deref() {
        let _ = mesh.plan_cache_budget_for_dir(dir);
      }
      let kv_stop = Shutdown::new();
      let (obj_opt, mut kv_hs) = boot_node_obj(&kv_cfg, kv_roles, 0, &kv_stop).await?;
      let (kv_opt, khs) = boot_node_kv_with_mesh(
        &kv_cfg,
        kv_roles,
        NodeKvBootOpts {
          node_id: 2,
          core_idx: 0,
          obj: obj_opt,
          mesh: Some(mesh.clone()),
        },
        &kv_stop,
      )
      .await?;
      kv_hs.extend(khs);
      let kv = kv_opt.ok_or("missing kv backend")?;

      // Reopened rounds must observe every key persisted across prior shutdowns.
      for (prev_k, prev_fill) in &written_keys {
        assert_eq!(
          kv.get(prev_k, None, None).await?.as_deref(),
          Some(vec![*prev_fill; 4096].as_slice())
        );
      }

      let fill = 0xAB_u8.wrapping_add(round as u8);
      let k = format!("k/sy1_32/inflight_round_{round}").into_bytes();
      let fence = [kv.shard_fence(&k)?];
      kv.write_batch(
        &fence,
        &[WriteItem {
          key: k.clone(),
          op: WriteOp::Put(vec![fill; 4096]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
      assert_eq!(kv.get(&k, None, None).await?.map(|v| v.len()), Some(4096));
      written_keys.push((k.clone(), fill));

      // Trigger KV shutdown while a local read is in flight; cache stays open until drain finishes.
      let kv_read = kv.clone();
      let k_read = k.clone();
      let read_task = spawn_local(async move { kv_read.get(&k_read, None, None).await });
      kv_stop.trigger();

      assert_eq!(read_task.await??.map(|v| v.len()), Some(4096));
      drop(kv);
      await_listener_li(&kv_stop, kv_hs).await?;

      // Verify all shard leases were revoked during shutdown drain before cache closed.
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 30)),
      )?;
      let rpc = RpcClient::new(ep.connect(witness_addr).await?);
      for sid in 0..4_u64 {
        let view = view_lease(&rpc, sid).await?.ok_or("missing lease view")?;
        assert!(
          view.owner.is_none(),
          "round {round} shard {sid} lease must be revoked after KV shutdown, got {:?}",
          view.owner
        );
      }
      drop(rpc);
      drop(ep);

      // Reopen cache-core-0 with RecoverMode::Strict: zero corruptions and clean handle reopen.
      let plan = clamp_budget_for_dir(mesh.cache_budget()?, 1, &kv_dir)?;
      let mut region_cfg = RegionCfg::new(
        kv_dir.join("cache-core-0"),
        plan.region_cnt,
        plan.region_byte,
      );
      region_cfg.direct = true;
      region_cfg.fixed_buf_slots = 64;
      region_cfg.recover_mode = RecoverMode::Strict;
      let strict_region = open_region_cache(current_driver(), region_cfg).await?;
      assert_eq!(strict_region.corrupt_cnt(), 0);
      // RegionCache allocates regions lazily from region 0 until writes rotate past it.
      assert_eq!(strict_region.open_handle_cnt(), 1);
      strict_region.close().await?;
    }

    w_stop.trigger();
    await_listener_li(&w_stop, w_hs).await?;
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sy1_32_hybrid_try_with_cfg_fails_fast_outside_executor_context() -> TestResult {
  let dir = CleanDir(unique_dir("fail-fast"));
  let mut cfg = base_cfg(&dir.0)?;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let rt = Runtime::new()?;
  let (region, stop, hs) = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let _ = obj_opt.ok_or("missing node obj store")?;
    let mut region_cfg = RegionCfg::new(dir.0.join("cache-core-0"), 2, 128 * 1024);
    region_cfg.direct = false;
    let region = open_region_cache(current_driver(), region_cfg).await?;
    Ok::<_, Box<dyn Error>>((region, stop, hs))
  }))?;

  let err = HybridCache::try_with_cfg(
    HybridCfg::new(4096),
    region,
    HybridAdmit::from(TinyLfuAdmit::new(64)),
  )
  .err()
  .ok_or("try_with_cfg outside executor must fail fast")?;
  assert!(err.to_string().contains("executor"));

  rt.block_on(Box::pin(async {
    stop.trigger();
    await_listener_li(&stop, hs).await
  }))?;
  Ok(())
}

struct FaultRecvDriver {
  inner: Rc<PlatDriver>,
  target_addr: RefCell<Option<SocketAddr>>,
  inject_left: Cell<u32>,
  injected_cnt: Cell<u32>,
  err_kind: Cell<ErrorKind>,
}

impl FaultRecvDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      target_addr: RefCell::new(None),
      inject_left: Cell::new(0),
      injected_cnt: Cell::new(0),
      err_kind: Cell::new(ErrorKind::Other),
    }
  }

  fn arm_recv_err(&self, addr: SocketAddr, cnt: u32, kind: ErrorKind) {
    *self.target_addr.borrow_mut() = Some(addr);
    self.inject_left.set(cnt);
    self.injected_cnt.set(0);
    self.err_kind.set(kind);
  }

  fn injected_cnt(&self) -> u32 {
    self.injected_cnt.get()
  }

  fn should_inject(&self, sock: &<PlatDriver as NetDriver>::Sock) -> bool {
    let left = self.inject_left.get();
    if left == 0 {
      return false;
    }
    let Some(target) = *self.target_addr.borrow() else {
      return false;
    };
    if self.inner.udp_local_addr(sock).ok() != Some(target) {
      return false;
    }
    self.inject_left.set(left - 1);
    self.injected_cnt.set(self.injected_cnt.get() + 1);
    true
  }
}

impl IoDriver for FaultRecvDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl NetDriver for FaultRecvDriver {
  type UnboundSock = <PlatDriver as NetDriver>::UnboundSock;
  type Sock = <PlatDriver as NetDriver>::Sock;
  type BufPool = <PlatDriver as NetDriver>::BufPool;
  type ManagedBuf = <PlatDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound)
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock);
  }
}

impl UdpDriver for FaultRecvDriver {
  fn udp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_bind(sock, addr)
  }

  fn udp_connect(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_connect(sock, addr)
  }

  fn udp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.udp_local_addr(sock)
  }

  fn set_gro(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    self.inner.set_gro(sock, enabled)
  }

  fn gso_max_seg(&self, sock: &Self::Sock) -> u16 {
    self.inner.gso_max_seg(sock)
  }

  fn set_tos_ecn(&self, sock: &Self::Sock, tos: u8) -> IoResult<()> {
    self.inner.set_tos_ecn(sock, tos)
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    self.inner.udp_recv_from(sock, buf)
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_recv_connected(sock, buf)
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_to(sock, buf, addr)
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let injected = self.should_inject(sock).then(|| self.err_kind.get());
    async move {
      if let Some(kind) = injected {
        return (Err(IoError::new(kind)), batch);
      }
      self.inner.udp_recv_batch(sock, batch).await
    }
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_batch(sock, batch)
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_gso(sock, buf, addr, seg_size)
  }

  fn try_recv_from(
    &self,
    sock: &Self::Sock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    self.inner.try_recv_from(sock, buf)
  }

  fn try_recv_connected(&self, sock: &Self::Sock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    self.inner.try_recv_connected(sock, buf)
  }

  fn try_send_to(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    self.inner.try_send_to(sock, buf, addr)
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    if self.should_inject(sock) {
      return Some(Err(IoError::new(self.err_kind.get())));
    }
    self.inner.try_recv_batch(sock, buf_li, meta_li)
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    self.inner.try_send_batch(sock, pkt_li, addr_li)
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    self.inner.try_send_gso(sock, seg_li, addr, seg_size)
  }
}

#[test]
fn sy1_32_required_service_failure_triggers_drain_closes_cache_once_and_restarts() -> TestResult {
  let dir = CleanDir(unique_dir("required-service-fail"));
  let w_peer_base = free_peer_block()?;
  let witness_addr = peer_offset(w_peer_base, 2);

  let mut w_cfg = base_cfg(&dir.0)?;
  w_cfg.engine.shared.node_id = Some(1);
  w_cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  w_cfg.node.cluster_id = Some(1);
  w_cfg.node.peer_listen = Some(w_peer_base);
  w_cfg.node.shard_count = Some(4);
  let w_roles = validate_node_roles(&w_cfg, CompiledRoleMask::current(), &[])?;

  let kv_dir = dir.0.join("kv");
  fs::create_dir_all(&kv_dir)?;
  let kv_peer_base = free_peer_block()?;
  let mut kv_cfg = base_cfg(&kv_dir)?;
  kv_cfg.engine.shared.node_id = Some(2);
  kv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  kv_cfg.node.peer_listen = Some(kv_peer_base);
  kv_cfg.node.consensus_peer_li = vec![(1, witness_addr)];
  kv_cfg.node.shard_count = Some(4);
  kv_cfg.node.init_shard_li = Some(vec![0, 1, 2, 3]);
  let kv_roles = validate_node_roles(&kv_cfg, CompiledRoleMask::current(), &[])?;

  let k = b"k/sy1_32/fail_restart_key".to_vec();
  Runtime::new()?.block_on(Box::pin(async {
    let w_stop = Shutdown::new();
    let mut w_hs = Vec::new();
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &w_cfg,
      w_roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: None,
        cluster_identity: None,
      },
      &w_stop,
    )
    .await?
    {
      w_hs.push(wh);
    }

    let mesh = KvNodeMesh::new(1, 4);
    if let Some(dir) = kv_cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let kv_stop = Shutdown::new();
    let fault_drv = Rc::new(FaultRecvDriver::new(current_driver()));
    let fault_net = DriverNetCore::new(Rc::clone(&fault_drv));
    let (obj_opt, mut kv_hs) = boot_node_obj(&kv_cfg, kv_roles, 0, &kv_stop).await?;
    let (kv_opt, khs) = boot_node_kv_with_net(
      &kv_cfg,
      kv_roles,
      NodeKvBootOpts {
        node_id: 2,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh.clone()),
      },
      fault_net,
      &kv_stop,
    )
    .await?;
    kv_hs.extend(khs);
    let kv = kv_opt.ok_or("missing kv backend")?;

    // Confirm KV RPC server bound its peer port after startup succeeded.
    assert!(
      UdpSocket::bind(kv_peer_base).is_err(),
      "kv peer port must stay bound while service tasks are running"
    );

    let fence = [kv.shard_fence(&k)?];
    kv.write_batch(
      &fence,
      &[WriteItem {
        key: k.clone(),
        op: WriteOp::Put(vec![0xCD_u8; 4096]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(kv.get(&k, None, None).await?.map(|v| v.len()), Some(4096));
    drop(kv);

    // Keep a sibling task waiting on `kv_stop` while injecting consecutive UDP
    // receive failures into the bound `kv_rpc` endpoint so `kv_rpc` exits with
    // a transport error without `kv_stop` being triggered externally.
    let sibling_done = Rc::new(Cell::new(false));
    let sibling_flag = Rc::clone(&sibling_done);
    let sibling_stop = kv_stop.clone();
    kv_hs.push(spawn_local(async move {
      sibling_stop.wait().await;
      sibling_flag.set(true);
      Ok(())
    }));

    fault_drv.arm_recv_err(kv_peer_base, 16, ErrorKind::BrokenPipe);
    let wake_sock = UdpSocket::bind("127.0.0.1:0")?;
    wake_sock.send_to(b"wake", kv_peer_base)?;

    let wait_res = timeout(Duration::from_secs(15), await_listener_li(&kv_stop, kv_hs))
      .await
      .map_err(|_| "kv listener wait hung after required service failure")?;
    let err = wait_res
      .err()
      .ok_or("required KV service failure must propagate first error instead of returning Ok")?;
    assert!(
      err.to_string().contains("kv rpc serve failed"),
      "unexpected propagated error: {err}"
    );
    assert!(
      fault_drv.injected_cnt() >= 10,
      "expected consecutive recv errors to trip RECV_FAIL_MAX, got {}",
      fault_drv.injected_cnt()
    );
    assert!(
      kv_stop.hit(),
      "failure must trigger shutdown on sibling tasks"
    );
    assert!(
      sibling_done.get(),
      "sibling task waiting on stop must drain and exit"
    );

    // Bound peer port must be released before restart.
    let probe = UdpSocket::bind(kv_peer_base)?;
    drop(probe);

    // Cache must be closed once cleanly with zero corruption on strict reopen.
    let plan = clamp_budget_for_dir(mesh.cache_budget()?, 1, &kv_dir)?;
    let mut region_cfg = RegionCfg::new(
      kv_dir.join("cache-core-0"),
      plan.region_cnt,
      plan.region_byte,
    );
    region_cfg.direct = true;
    region_cfg.fixed_buf_slots = 64;
    region_cfg.recover_mode = RecoverMode::Strict;
    let strict_region = open_region_cache(current_driver(), region_cfg).await?;
    assert_eq!(strict_region.corrupt_cnt(), 0);
    assert_eq!(strict_region.open_handle_cnt(), 1);
    strict_region.close().await?;

    // Restart KV on the exact same directory and peer port, and verify recovery.
    let mesh_2 = KvNodeMesh::new(1, 4);
    if let Some(dir) = kv_cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh_2.plan_cache_budget_for_dir(dir);
    }
    let kv_stop_2 = Shutdown::new();
    let (obj_opt_2, mut kv_hs_2) = boot_node_obj(&kv_cfg, kv_roles, 0, &kv_stop_2).await?;
    let (kv_opt_2, khs_2) = boot_node_kv_with_mesh(
      &kv_cfg,
      kv_roles,
      NodeKvBootOpts {
        node_id: 2,
        core_idx: 0,
        obj: obj_opt_2,
        mesh: Some(mesh_2),
      },
      &kv_stop_2,
    )
    .await?;
    kv_hs_2.extend(khs_2);
    let kv_2 = kv_opt_2.ok_or("missing restarted kv backend")?;
    assert_eq!(kv_2.get(&k, None, None).await?.map(|v| v.len()), Some(4096));
    drop(kv_2);

    kv_stop_2.trigger();
    await_listener_li(&kv_stop_2, kv_hs_2).await?;
    w_stop.trigger();
    for h in w_hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}
