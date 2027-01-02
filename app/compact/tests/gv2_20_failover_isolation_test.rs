//! Regression tests for GV2_20: isolated probe before mutating shared rpc,
//! per-address failover dial deduplication, and async config refresh deduplication.

use core::{
  cell::Cell,
  sync::atomic::{AtomicU64, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  env,
  error::Error,
  fs,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::Once,
  time::Instant,
};

use anydb_compact::{
  CompactCfg, TopoRefreshCfg, WorkerErr, connect_and_probe_obj, connect_bulk_endpoints,
  load_conf_dir, parse_conf_pair, spawn_topo_refresh_task,
};
use anydb_mock_obj::MemObjStore;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  Epoch, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::PathState;
use log::{Level, LevelFilter, Log, Metadata, Record};

const COMPACT_NT: &str = "\
enabled: true
work_dir: /tmp/anydb-compact-gv2-20-staging
poll_ms: 30
heartbeat_ms: 500
lease_timeout_ms: 1500
gc_grace_ms: 60000
max_job_cnt: 2
bottommost_level: 6
";

static INIT_LOG: Once = Once::new();
static INVALID_RELOAD_WARN_CNT: AtomicUsize = AtomicUsize::new(0);

struct WarnCaptureLogger;

impl Log for WarnCaptureLogger {
  fn enabled(&self, metadata: &Metadata<'_>) -> bool {
    metadata.level() <= Level::Warn
  }

  fn log(&self, record: &Record<'_>) {
    if record.level() == Level::Warn
      && record
        .args()
        .to_string()
        .contains("ignoring invalid hot-reloaded config pair")
    {
      INVALID_RELOAD_WARN_CNT.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn flush(&self) {}
}

static WARN_LOGGER: WarnCaptureLogger = WarnCaptureLogger;

fn install_warn_capture() {
  INIT_LOG.call_once(|| {
    let _ = log::set_logger(&WARN_LOGGER);
    log::set_max_level(LevelFilter::Warn);
  });
}

fn server_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn compact_cfg_with(seeds: &[SocketAddr], obj_peers: &[SocketAddr]) -> Result<CompactCfg, String> {
  let mut seed_li = String::new();
  for seed in seeds {
    seed_li.push_str(&format!("    - {seed}\n"));
  }
  let obj_section = if obj_peers.is_empty() {
    String::new()
  } else {
    let mut buf = String::from("obj_peer_li:\n");
    for peer in obj_peers {
      buf.push_str(&format!("  - {peer}\n"));
    }
    buf
  };
  let node_nt = format!(
    "\
node_id: compact-gv2-20
peer_listen: 127.0.0.1:0
peer_listen_li:
  - 127.0.0.1:0
shutdown_grace_ms: 3000
{obj_section}consensus:
  seed_li:
{seed_li}"
  );
  parse_conf_pair(Path::new("/tmp"), &node_nt, COMPACT_NT).map_err(|err| err.to_string())
}

fn bulk_ep(addr: SocketAddr, nic_group: u8, weight: u16) -> Result<NodeEndpoint, String> {
  NodeEndpoint::new(
    addr,
    SpiNetClass::Private,
    SpiPlaneMask::BULK,
    nic_group,
    weight,
  )
  .map_err(|err| err.to_string())
}

fn temp_conf_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  static SEQ: AtomicU64 = AtomicU64::new(0);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
  let dir = env::temp_dir().join(format!("anydb-gv2-20-{tag}-{}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn write_conf_files(
  dir: &Path,
  seeds: &[SocketAddr],
  obj_peers: &[SocketAddr],
) -> Result<(), Box<dyn Error>> {
  let mut seed_li = String::new();
  for seed in seeds {
    seed_li.push_str(&format!("    - {seed}\n"));
  }
  let mut obj_section = String::from("obj_peer_li:\n");
  for peer in obj_peers {
    obj_section.push_str(&format!("  - {peer}\n"));
  }
  let node_nt = format!(
    "\
node_id: compact-gv2-20-refresh
peer_listen: 127.0.0.1:0
peer_listen_li:
  - 127.0.0.1:0
shutdown_grace_ms: 3000
{obj_section}consensus:
  seed_li:
{seed_li}"
  );
  fs::write(dir.join("node.nt"), node_nt)?;
  fs::write(dir.join("compact.nt"), COMPACT_NT)?;
  Ok(())
}

async fn wait_until<F>(limit: Duration, mut pred: F) -> Result<(), Box<dyn Error>>
where
  F: FnMut() -> bool,
{
  let deadline = Instant::now() + limit;
  loop {
    if pred() {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err("timed out waiting for background refresh condition".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
}

#[derive(Clone)]
struct ToggleProbeStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  list_cnt: Rc<Cell<usize>>,
  fail_list: Rc<Cell<bool>>,
  fail_get: Rc<Cell<bool>>,
}

impl ToggleProbeStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      get_cnt: Rc::new(Cell::new(0)),
      list_cnt: Rc::new(Cell::new(0)),
      fail_list: Rc::new(Cell::new(false)),
      fail_get: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for ToggleProbeStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    if self.fail_get.get() {
      return Err(ObjErr::PeerDraining);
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
    self.list_cnt.set(self.list_cnt.get() + 1);
    if self.fail_list.get() {
      return Err(ObjErr::Backend(Box::from(
        "injected list_page probe failure",
      )));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ToggleProbeStore {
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
}

#[hio::test]
async fn update_endpoints_failed_probe_leaves_active_rpc_and_routing_intact()
-> Result<(), Box<dyn Error>> {
  let store_a = ToggleProbeStore::new(MemObjStore::new());
  let a_get_cnt = Rc::clone(&store_a.get_cnt);
  let ep_a = server_ep(v4_loopback(), 105)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, store_a));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  // New disjoint endpoints dial successfully, but fail their list_page readiness probe.
  let store_b = ToggleProbeStore::new(MemObjStore::new());
  store_b.fail_list.set(true);
  let b_list_cnt = Rc::clone(&store_b.list_cnt);
  let b_get_cnt = Rc::clone(&store_b.get_cnt);
  let ep_b = server_ep(v4_loopback(), 106)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, store_b));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let store_c = ToggleProbeStore::new(MemObjStore::new());
  store_c.fail_list.set(true);
  let c_get_cnt = Rc::clone(&store_c.get_cnt);
  let ep_c = server_ep(v4_loopback(), 107)?;
  let addr_c = ep_c.local_addr()?;
  let srv_c = Rc::new(ObjRpcServer::new(ep_c, store_c));
  let srv_c_run = Rc::clone(&srv_c);
  let _task_c = spawn_local(async move {
    let _ = srv_c_run.serve().await;
  });

  let cfg = compact_cfg_with(&[addr_a], &[])?;
  let handle = connect_and_probe_obj(&cfg).await?;
  let client = handle.store();
  let key = ObjKey::parse("gv2-20/isolated-probe/k0").map_err(|err| err.to_string())?;
  client
    .put(&key, b"stable-value", PutCond::if_absent())
    .await?;

  let views_before = handle.bulk_slot_views();
  let seed_before = handle.connected_seed();
  assert_eq!(views_before.len(), 1);
  assert_eq!(views_before[0].meta.addr, addr_a);
  assert_eq!(seed_before, addr_a);

  let disjoint_set = NodeEndpointSet::new([bulk_ep(addr_b, 1, 200)?, bulk_ep(addr_c, 2, 150)?])?;
  let update_res = handle.update_endpoints(&disjoint_set).await;
  assert!(
    matches!(update_res, Err(WorkerErr::ObjUnreachable(_))),
    "disjoint endpoint update with failing list_page probe must fail, got {update_res:?}"
  );
  assert!(b_list_cnt.get() > 0);

  let views_after = handle.bulk_slot_views();
  assert_eq!(views_after.len(), views_before.len());
  assert_eq!(views_after[0].meta, views_before[0].meta);
  assert_ne!(views_after[0].state, PathState::CircuitOpen);
  assert_eq!(handle.connected_seed(), seed_before);

  let a_before = a_get_cnt.get();
  let got = client.get(&key).await?;
  assert_eq!(got.data, b"stable-value");
  assert_eq!(a_get_cnt.get(), a_before + 1);
  assert_eq!(b_get_cnt.get(), 0);
  assert_eq!(c_get_cnt.get(), 0);

  srv_a.begin_drain();
  srv_b.begin_drain();
  srv_c.begin_drain();
  Ok(())
}

#[hio::test]
async fn failover_from_dials_overlapping_addrs_at_most_once() -> Result<(), Box<dyn Error>> {
  let key = ObjKey::parse("gv2-20/dedup/k0").map_err(|err| err.to_string())?;

  // 1) Overlapping address in all three lists (endpoints, obj_peer_li, seed_li) with no fallback:
  //    one failing get triggers a single failover_from round, probing addr_overlap at most once.
  let overlap_mem = MemObjStore::new();
  let store_overlap = ToggleProbeStore::new(overlap_mem);
  let overlap_list_cnt = Rc::clone(&store_overlap.list_cnt);
  let overlap_fail_list = Rc::clone(&store_overlap.fail_list);
  let overlap_fail_get = Rc::clone(&store_overlap.fail_get);
  let ep_overlap = server_ep(v4_loopback(), 108)?;
  let addr_overlap = ep_overlap.local_addr()?;
  let srv_overlap = Rc::new(ObjRpcServer::new(ep_overlap, store_overlap));
  let srv_overlap_run = Rc::clone(&srv_overlap);
  let _task_overlap = spawn_local(async move {
    let _ = srv_overlap_run.serve().await;
  });

  let cfg_all_overlap = compact_cfg_with(&[addr_overlap], &[addr_overlap])?;
  let init_ep = NodeEndpointSet::single(bulk_ep(addr_overlap, 0, 200)?)?;
  let handle = connect_bulk_endpoints(&cfg_all_overlap, &init_ep).await?;

  overlap_list_cnt.set(0);
  overlap_fail_list.set(true);
  overlap_fail_get.set(true);
  let err = handle.store().get(&key).await;
  assert!(err.is_err());
  assert_eq!(
    overlap_list_cnt.get(),
    1,
    "overlapping addr across endpoints/obj_peer_li/seed_li must be probed at most once per failover_from"
  );

  // 2) Overlapping addr_overlap in endpoints/obj_peer_li plus distinct recovery server in obj_peer_li:
  //    failover_from skips re-dialing addr_overlap and rotates cleanly to addr_recovery.
  let recovery_mem = MemObjStore::new();
  recovery_mem
    .put(&key, b"recovered-obj-peer", PutCond::if_absent())
    .await?;
  let ep_rec = server_ep(v4_loopback(), 109)?;
  let addr_rec = ep_rec.local_addr()?;
  let srv_rec = Rc::new(ObjRpcServer::new(ep_rec, recovery_mem));
  let srv_rec_run = Rc::clone(&srv_rec);
  let _task_rec = spawn_local(async move {
    let _ = srv_rec_run.serve().await;
  });

  overlap_fail_list.set(false);
  overlap_fail_get.set(false);
  let cfg_peer_rec = compact_cfg_with(&[addr_overlap, addr_rec], &[addr_overlap, addr_rec])?;
  let handle_peer_rec = connect_bulk_endpoints(&cfg_peer_rec, &init_ep).await?;
  overlap_list_cnt.set(0);
  overlap_fail_list.set(true);
  overlap_fail_get.set(true);
  let got = handle_peer_rec.store().get(&key).await?;
  assert_eq!(got.data, b"recovered-obj-peer");
  assert_eq!(handle_peer_rec.connected_seed(), addr_rec);
  assert_eq!(overlap_list_cnt.get(), 1);

  // 3) Overlapping addr_overlap in endpoints and empty obj_peer_li, falling back to seed_li rotation.
  overlap_fail_list.set(false);
  overlap_fail_get.set(false);
  let cfg_seed_rec = compact_cfg_with(&[addr_overlap, addr_rec], &[])?;
  let handle_seed_rec = connect_bulk_endpoints(&cfg_seed_rec, &init_ep).await?;
  overlap_list_cnt.set(0);
  overlap_fail_list.set(true);
  overlap_fail_get.set(true);
  let got_seed = handle_seed_rec.store().get(&key).await?;
  assert_eq!(got_seed.data, b"recovered-obj-peer");
  assert_eq!(handle_seed_rec.connected_seed(), addr_rec);
  assert_eq!(overlap_list_cnt.get(), 1);

  srv_overlap.begin_drain();
  srv_rec.begin_drain();
  Ok(())
}

#[hio::test]
async fn refresh_loop_reads_conf_async_and_deduplicates_invalid_reload_warns()
-> Result<(), Box<dyn Error>> {
  install_warn_capture();
  INVALID_RELOAD_WARN_CNT.store(0, Ordering::Relaxed);

  let backing = MemObjStore::new();
  let key = ObjKey::parse("gv2-20/refresh/k0").map_err(|err| err.to_string())?;
  backing
    .put(&key, b"refresh-ok", PutCond::if_absent())
    .await?;

  let ep_a = server_ep(v4_loopback(), 110)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = server_ep(v4_loopback(), 111)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let dir = temp_conf_dir("refresh-dedup")?;
  write_conf_files(&dir, &[addr_a], &[addr_a])?;
  let cfg = load_conf_dir(&dir)?;
  let handle = connect_and_probe_obj(&cfg).await?;

  let refresh = spawn_topo_refresh_task(
    &handle,
    &cfg,
    None,
    TopoRefreshCfg {
      poll_interval: Duration::from_millis(25),
      backoff_base_us: 10_000,
      backoff_cap_us: 40_000,
    },
  );

  // First invalid config reload emits one warning and increments rejected_count once.
  fs::write(dir.join("node.nt"), "not: [valid: nt\n")?;
  wait_until(Duration::from_secs(3), || refresh.rejected_count() == 1).await?;
  sleep(Duration::from_millis(200)).await;
  assert_eq!(refresh.rejected_count(), 1);
  assert_eq!(INVALID_RELOAD_WARN_CNT.load(Ordering::Relaxed), 1);

  // Changing to a second distinct invalid config warns once more and holds steady across polls.
  fs::write(dir.join("node.nt"), "also: [invalid: 2\n")?;
  wait_until(Duration::from_secs(3), || refresh.rejected_count() == 2).await?;
  sleep(Duration::from_millis(200)).await;
  assert_eq!(refresh.rejected_count(), 2);
  assert_eq!(INVALID_RELOAD_WARN_CNT.load(Ordering::Relaxed), 2);

  // Restoring a valid config hot-reloads addr_b via async hio::fs::read without blocking.
  write_conf_files(&dir, &[addr_a], &[addr_b])?;
  wait_until(Duration::from_secs(3), || {
    refresh.applied_count() >= 1 && handle.connected_seed() == addr_b
  })
  .await?;
  srv_a.begin_drain();
  assert_eq!(handle.store().get(&key).await?.data, b"refresh-ok");

  // Re-introducing an invalid config after valid recovery logs again cleanly.
  fs::write(dir.join("node.nt"), "also: [invalid: 2\n")?;
  wait_until(Duration::from_secs(3), || refresh.rejected_count() == 3).await?;
  assert_eq!(INVALID_RELOAD_WARN_CNT.load(Ordering::Relaxed), 3);

  refresh.stop().await;
  srv_b.begin_drain();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn gv5_74_failover_delete_preserves_idem_key_across_timeout_retry()
-> Result<(), Box<dyn Error>> {
  #[derive(Clone)]
  struct SpyDropReplyDeleteStore {
    inner: MemObjStore,
    del_cnt: Rc<Cell<usize>>,
    arm_drop_r1: Rc<Cell<bool>>,
    drop_r1: Rc<Cell<bool>>,
  }

  impl ObjStore for SpyDropReplyDeleteStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
      self.del_cnt.set(self.del_cnt.get() + 1);
      let res = self.inner.delete(key, cond).await;
      if self.arm_drop_r1.replace(false) {
        self.drop_r1.set(true);
      }
      res
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  impl ObjStreamStore for SpyDropReplyDeleteStore {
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
    ) -> ObjResult<anydb_spi_obj::DirectTransferProbe<Self::PinnedFile>> {
      self.inner.probe_direct_transfer(key, range).await
    }
  }

  let backing = MemObjStore::new();
  let key = ObjKey::parse("gv5-74/failover/del").map_err(|e| e.to_string())?;
  backing
    .put(&key, b"delete-me", PutCond::if_absent())
    .await?;

  let drop_r1 = Rc::new(Cell::new(false));
  let store = SpyDropReplyDeleteStore {
    inner: backing.clone(),
    del_cnt: Rc::new(Cell::new(0)),
    arm_drop_r1: Rc::new(Cell::new(false)),
    drop_r1: Rc::clone(&drop_r1),
  };
  let del_cnt = Rc::clone(&store.del_cnt);
  let arm_drop_r1 = Rc::clone(&store.arm_drop_r1);

  let ep = server_ep(v4_loopback(), 112)?;
  let addr_srv = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, store));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  // Two loopback UDP relays pointing at the single `srv` (`idem_table` shared across failovers):
  // relay 1 drops server replies once attempt 0 executes `delete`, forcing timeout + failover to
  // relay 2 while `srv` already committed `IDEM_DONE_OK(true)`.
  let sock_r1 = std::net::UdpSocket::bind(v4_loopback())?;
  sock_r1.set_nonblocking(true)?;
  let addr_r1 = sock_r1.local_addr()?;
  let sock_r2 = std::net::UdpSocket::bind(v4_loopback())?;
  sock_r2.set_nonblocking(true)?;
  let addr_r2 = sock_r2.local_addr()?;
  let stop_relay = Rc::new(Cell::new(false));
  let stop_relay_task = Rc::clone(&stop_relay);
  let drop_r1_task = Rc::clone(&drop_r1);
  let _relay_task = spawn_local(async move {
    let mut buf = [0_u8; 64 * 1024];
    let mut cli_r1: Option<SocketAddr> = None;
    let mut cli_r2: Option<SocketAddr> = None;
    while !stop_relay_task.get() {
      while let Ok((n, from)) = sock_r1.recv_from(&mut buf) {
        if drop_r1_task.get() {
          continue;
        }
        if from == addr_srv {
          if let Some(c) = cli_r1 {
            let _ = sock_r1.send_to(&buf[..n], c);
          }
        } else {
          cli_r1 = Some(from);
          let _ = sock_r1.send_to(&buf[..n], addr_srv);
        }
      }
      while let Ok((n, from)) = sock_r2.recv_from(&mut buf) {
        if from == addr_srv {
          if let Some(c) = cli_r2 {
            let _ = sock_r2.send_to(&buf[..n], c);
          }
        } else {
          cli_r2 = Some(from);
          let _ = sock_r2.send_to(&buf[..n], addr_srv);
        }
      }
      sleep(Duration::from_millis(1)).await;
    }
  });

  let dir = temp_conf_dir("failover-del-idem")?;
  write_conf_files(&dir, &[addr_r1, addr_r2], &[])?;
  let cfg = load_conf_dir(&dir)?;
  let handle = connect_and_probe_obj(&cfg).await?;

  arm_drop_r1.set(true);
  let deleted = handle.store().delete(&key, DeleteCond::any()).await?;
  assert!(deleted);
  assert_eq!(del_cnt.get(), 1);
  assert!(matches!(backing.head(&key).await, Err(ObjErr::NotFound)));

  stop_relay.set(true);
  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
