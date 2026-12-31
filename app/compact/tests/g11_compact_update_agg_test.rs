//! Tests for `app/compact` `UpdateEndpoints` hot-reconciliation, `obj_peer_li`
//! dual-stack multi-path probing, `BandwidthWeighted` aggregation, and <200ms failover.

use core::{cell::Cell, time::Duration};
use std::{
  cell::RefCell,
  env,
  error::Error,
  fs,
  future::Future,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Instant,
};

use anydb_compact::{
  CompactCfg, EndpointFeed, FailoverObjClient, SharedObj, TopoRefreshCfg, WorkerErr,
  connect_and_probe_obj, connect_bulk_endpoints, load_conf_dir, parse_conf_pair,
  spawn_topo_refresh_task,
};
use anydb_mock_obj::MemObjStore;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  Epoch, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{NetClass, PathState, PlaneMask};

const FAILOVER_SLA: Duration = Duration::from_millis(200);

const COMPACT_NT: &str = "\
enabled: true
work_dir: /tmp/anydb-compact-g11-agg-staging
poll_ms: 250
heartbeat_ms: 500
lease_timeout_ms: 1500
gc_grace_ms: 60000
max_job_cnt: 2
bottommost_level: 6
";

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

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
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
node_id: compact-g11-update
peer_listen: 127.0.0.1:0
peer_listen_li:
  - 127.0.0.1:0
  - [::1]:0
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

#[derive(Clone)]
struct CountingStore {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
  list_cnt: Rc<Cell<usize>>,
}

impl CountingStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      put_cnt: Rc::new(Cell::new(0)),
      list_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for CountingStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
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
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_cnt.set(self.list_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CountingStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.put_cnt.set(self.put_cnt.get() + 1);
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

async fn roundtrip_stream(
  store: &SharedObj<FailoverObjClient>,
  key_name: &str,
  payload: &[u8],
) -> Result<(), Box<dyn Error>> {
  let key = ObjKey::parse(key_name).map_err(|err| err.to_string())?;
  let mut sent = false;
  let owned = payload.to_vec();
  store
    .put_stream(
      StreamPutInit::new(key.clone(), PutCond::if_absent()),
      || {
        let out = if !sent {
          sent = true;
          Some(owned.clone())
        } else {
          None
        };
        async move { Ok(out) }
      },
    )
    .await?;
  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let total = store
    .get_stream(
      StreamGetReq {
        key,
        range: None,
        chunk_byte: payload.len().max(1),
        max_inflight: 4,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await?;
  assert_eq!(total as usize, payload.len());
  assert_eq!(*received.borrow(), payload);
  Ok(())
}

#[hio::test]
async fn update_endpoints_hot_reconciles_dual_stack_and_rejects_non_bulk()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let ep_a = server_ep(v4_loopback(), 90)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = server_ep(v4_loopback(), 91)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing.clone()));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let ep_v6 = server_ep(v6_loopback(), 92)?;
  let addr_v6 = ep_v6.local_addr()?;
  let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
  let srv_v6_run = Rc::clone(&srv_v6);
  let _task_v6 = spawn_local(async move {
    let _ = srv_v6_run.serve().await;
  });

  let cfg = compact_cfg_with(&[addr_a], &[])?;
  let initial = NodeEndpointSet::new([bulk_ep(addr_a, 0, 100)?, bulk_ep(addr_b, 1, 100)?])?;
  let handle = connect_bulk_endpoints(&cfg, &initial).await?;
  assert_eq!(handle.bulk_path_count(), 2);

  let store = handle.store();
  let k0 = ObjKey::parse("g11/update/k0").map_err(|err| err.to_string())?;
  store
    .put(&k0, b"before-update", PutCond::if_absent())
    .await?;

  // Reject a non-BULK UpdateEndpoints payload while keeping existing BULK slots operational.
  let control_only =
    NodeEndpointSet::from_addr(addr_b, SpiNetClass::Private, SpiPlaneMask::CONTROL)?;
  let reject_res = handle.update_endpoints(&control_only).await;
  assert!(matches!(reject_res, Err(WorkerErr::ObjUnreachable(_))));
  assert_eq!(handle.bulk_path_count(), 2);
  assert_eq!(store.get(&k0).await?.data, b"before-update");

  // Hot-swap [addr_a, addr_b] -> [addr_b (re-weighted), addr_v6 (dual-stack IPv6)].
  let updated = NodeEndpointSet::new([bulk_ep(addr_b, 1, 300)?, bulk_ep(addr_v6, 2, 200)?])?;
  handle.update_endpoints(&updated).await?;
  assert_eq!(handle.bulk_path_count(), 2);
  let views = handle.bulk_slot_views();
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_b && v.meta.weight == 300)
  );
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_v6 && v.meta.addr.is_ipv6())
  );
  assert!(!views.iter().any(|v| v.meta.addr == addr_a));
  assert!(views.iter().all(|v| v.meta.planes == PlaneMask::BULK));

  // Retiring addr_a after update must not affect traffic across surviving addr_b + addr_v6.
  srv_a.begin_drain();
  assert_eq!(store.get(&k0).await?.data, b"before-update");
  roundtrip_stream(&store, "g11/update/stream-v6", &[0x4b_u8; 1024]).await?;

  srv_b.begin_drain();
  srv_v6.begin_drain();
  Ok(())
}

#[hio::test]
async fn connect_and_probe_obj_uses_multipath_obj_peer_li_dual_stack() -> Result<(), Box<dyn Error>>
{
  let backing = MemObjStore::new();
  let ep_v4 = server_ep(v4_loopback(), 93)?;
  let addr_v4 = ep_v4.local_addr()?;
  let srv_v4 = Rc::new(ObjRpcServer::new(ep_v4, backing.clone()));
  let srv_v4_run = Rc::clone(&srv_v4);
  let _task_v4 = spawn_local(async move {
    let _ = srv_v4_run.serve().await;
  });

  let ep_v6 = server_ep(v6_loopback(), 94)?;
  let addr_v6 = ep_v6.local_addr()?;
  let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
  let srv_v6_run = Rc::clone(&srv_v6);
  let _task_v6 = spawn_local(async move {
    let _ = srv_v6_run.serve().await;
  });

  // `seed_li` points at an unroutable dummy while `obj_peer_li` holds live IPv4 + IPv6 paths.
  let unused_seed: SocketAddr = "127.0.0.1:1".parse()?;
  let cfg = compact_cfg_with(&[unused_seed], &[addr_v4, addr_v6])?;
  let handle = connect_and_probe_obj(&cfg).await?;
  assert_eq!(handle.bulk_path_count(), 2);
  let views = handle.bulk_slot_views();
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_v4 && v.meta.net_class == NetClass::Private)
  );
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_v6 && v.meta.net_class == NetClass::Private)
  );

  let store = handle.store();
  roundtrip_stream(&store, "g11/obj-peer/stream", &[0x6d_u8; 2048]).await?;

  srv_v4.begin_drain();
  let k1 = ObjKey::parse("g11/obj-peer/after-v4-drain").map_err(|err| err.to_string())?;
  store.put(&k1, b"v6-survived", PutCond::if_absent()).await?;
  assert_eq!(store.get(&k1).await?.data, b"v6-survived");

  srv_v6.begin_drain();
  Ok(())
}

#[hio::test]
async fn multi_nic_aggregation_and_sub_200ms_single_link_failover() -> Result<(), Box<dyn Error>> {
  let shared = MemObjStore::new();
  let store_a = CountingStore::new(shared.clone());
  let store_b = CountingStore::new(shared);
  let cnt_a = Rc::clone(&store_a.put_cnt);
  let cnt_b = Rc::clone(&store_b.put_cnt);

  let ep_a = server_ep(v4_loopback(), 95)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, store_a));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = server_ep(v4_loopback(), 96)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, store_b));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let cfg = compact_cfg_with(&[addr_a], &[])?;
  let set = NodeEndpointSet::new([bulk_ep(addr_a, 0, 200)?, bulk_ep(addr_b, 1, 200)?])?;
  let handle = connect_bulk_endpoints(&cfg, &set).await?;
  let store = handle.store();

  for idx in 0..16_u32 {
    let key = ObjKey::parse(&format!("g11/compact-agg/{idx}")).map_err(|err| err.to_string())?;
    let data = vec![idx as u8; 8192];
    store.put(&key, &data, PutCond::if_absent()).await?;
  }
  assert_eq!(cnt_a.get() + cnt_b.get(), 16);
  assert!(
    cnt_a.get() > 0 && cnt_b.get() > 0,
    "BandwidthWeighted must aggregate writes across both BULK paths (a={}, b={})",
    cnt_a.get(),
    cnt_b.get()
  );

  // Drain path A and confirm the next write completes over path B well under 200ms.
  srv_a.begin_drain();
  sleep(Duration::from_millis(10)).await;
  let t0 = Instant::now();
  let fail_key = ObjKey::parse("g11/compact-agg/failover").map_err(|err| err.to_string())?;
  store
    .put(&fail_key, b"fast-failover", PutCond::if_absent())
    .await?;
  let elapsed = t0.elapsed();
  assert!(
    elapsed < FAILOVER_SLA,
    "single-link drain failover took {elapsed:?}, expected < 200ms"
  );
  assert_eq!(store.get(&fail_key).await?.data, b"fast-failover");
  assert!(
    handle
      .bulk_slot_views()
      .iter()
      .any(|view| view.state != PathState::CircuitOpen)
  );

  srv_b.begin_drain();
  Ok(())
}

#[hio::test]
async fn obj_peer_li_is_preferred_over_seed_li_and_seed_is_fallback_only()
-> Result<(), Box<dyn Error>> {
  let obj_store = CountingStore::new(MemObjStore::new());
  let obj_list_cnt = Rc::clone(&obj_store.list_cnt);
  let ep_obj = server_ep(v4_loopback(), 97)?;
  let addr_obj = ep_obj.local_addr()?;
  let srv_obj = Rc::new(ObjRpcServer::new(ep_obj, obj_store));
  let srv_obj_run = Rc::clone(&srv_obj);
  let _task_obj = spawn_local(async move {
    let _ = srv_obj_run.serve().await;
  });

  let seed_store = CountingStore::new(MemObjStore::new());
  let seed_list_cnt = Rc::clone(&seed_store.list_cnt);
  let ep_seed = server_ep(v4_loopback(), 98)?;
  let addr_seed = ep_seed.local_addr()?;
  let srv_seed = Rc::new(ObjRpcServer::new(ep_seed, seed_store));
  let srv_seed_run = Rc::clone(&srv_seed);
  let _task_seed = spawn_local(async move {
    let _ = srv_seed_run.serve().await;
  });

  // When both obj_peer_li and consensus.seed_li are non-empty, only obj_peer_li receives probes/RPCs.
  let cfg_prefer_obj = compact_cfg_with(&[addr_seed], &[addr_obj])?;
  let handle = connect_and_probe_obj(&cfg_prefer_obj).await?;
  assert_eq!(handle.connected_seed(), addr_obj);
  assert!(obj_list_cnt.get() > 0);
  assert_eq!(seed_list_cnt.get(), 0);
  let _ = handle
    .store()
    .list_page(&ListPageReq::prefix("compactions/", 1))
    .await?;
  assert_eq!(seed_list_cnt.get(), 0);

  // Even when obj_peer_li is unreachable, non-empty obj_peer_li must not fall back to consensus.seed_li.
  let dead_obj: SocketAddr = "127.0.0.1:1".parse()?;
  let cfg_dead_obj = compact_cfg_with(&[addr_seed], &[dead_obj])?;
  let dead_res = connect_and_probe_obj(&cfg_dead_obj).await;
  assert!(matches!(dead_res, Err(WorkerErr::ObjUnreachable(_))));
  assert_eq!(seed_list_cnt.get(), 0);

  // Only when obj_peer_li is empty does the client fall back to consensus.seed_li.
  let cfg_seed_fallback = compact_cfg_with(&[addr_seed], &[])?;
  let fallback_handle = connect_and_probe_obj(&cfg_seed_fallback).await?;
  assert_eq!(fallback_handle.connected_seed(), addr_seed);
  assert!(seed_list_cnt.get() > 0);

  srv_obj.begin_drain();
  srv_seed.begin_drain();
  Ok(())
}

fn temp_refresh_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let dir = env::temp_dir().join(format!("anydb-compact-refresh-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn write_refresh_conf(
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
node_id: compact-g11-refresh
peer_listen: 127.0.0.1:0
peer_listen_li:
  - 127.0.0.1:0
  - [::1]:0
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
      return Err("timed out waiting for background topology refresh condition".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
}

#[hio::test]
async fn background_refresh_updates_bulk_channels_filters_non_bulk_and_overlays_obj_peer_li()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let ep_a = server_ep(v4_loopback(), 99)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = server_ep(v4_loopback(), 100)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing.clone()));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let ep_v6 = server_ep(v6_loopback(), 101)?;
  let addr_v6 = ep_v6.local_addr()?;
  let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
  let srv_v6_run = Rc::clone(&srv_v6);
  let _task_v6 = spawn_local(async move {
    let _ = srv_v6_run.serve().await;
  });

  // 1) With static `obj_peer_li = [addr_a]`, dynamic BULK updates overlay while keeping `addr_a`.
  let cfg_overlay = compact_cfg_with(&[addr_a], &[addr_a])?;
  let handle = connect_and_probe_obj(&cfg_overlay).await?;
  assert_eq!(handle.bulk_path_count(), 1);
  let store = handle.store();
  let k0 = ObjKey::parse("g11/refresh/k0").map_err(|err| err.to_string())?;
  store.put(&k0, b"initial-ok", PutCond::if_absent()).await?;

  let feed = EndpointFeed::new();
  let refresh_cfg = TopoRefreshCfg {
    poll_interval: Duration::from_millis(50),
    backoff_base_us: 10_000,
    backoff_cap_us: 50_000,
  };
  let refresh = spawn_topo_refresh_task(&handle, &cfg_overlay, Some(feed.clone()), refresh_cfg);

  // Non-BULK payload must be rejected without clearing existing active connections.
  let unroutable_ctrl: SocketAddr = "127.0.0.1:1".parse()?;
  let non_bulk = NodeEndpointSet::new([
    NodeEndpoint::new(
      unroutable_ctrl,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
      0,
      100,
    )?,
    NodeEndpoint::new(addr_b, SpiNetClass::Private, SpiPlaneMask::DATA, 1, 100)?,
  ])?;
  feed.push_endpoints(non_bulk);
  wait_until(Duration::from_secs(3), || refresh.rejected_count() >= 1).await?;
  assert_eq!(handle.bulk_path_count(), 1);
  assert_eq!(store.get(&k0).await?.data, b"initial-ok");

  // Mixed payload filters out CONTROL-only `unroutable_ctrl` and overlays `addr_b` + `addr_v6`
  // alongside static `obj_peer_li` (`addr_a`).
  let mixed = NodeEndpointSet::new([
    NodeEndpoint::new(
      unroutable_ctrl,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
      0,
      100,
    )?,
    bulk_ep(addr_b, 1, 300)?,
    bulk_ep(addr_v6, 2, 200)?,
  ])?;
  feed.push_endpoints(mixed);
  wait_until(Duration::from_secs(3), || {
    refresh.applied_count() >= 1 && handle.bulk_path_count() == 3
  })
  .await?;
  let views = handle.bulk_slot_views();
  assert!(views.iter().any(|v| v.meta.addr == addr_a));
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_b && v.meta.weight == 300)
  );
  assert!(
    views
      .iter()
      .any(|v| v.meta.addr == addr_v6 && v.meta.addr.is_ipv6())
  );
  assert!(!views.iter().any(|v| v.meta.addr == unroutable_ctrl));
  assert!(views.iter().all(|v| v.meta.planes == PlaneMask::BULK));

  srv_a.begin_drain();
  assert_eq!(store.get(&k0).await?.data, b"initial-ok");
  roundtrip_stream(&store, "g11/refresh/overlay-stream", &[0x5c_u8; 1024]).await?;
  refresh.stop().await;

  // 2) Without `obj_peer_li`, dynamic UpdateEndpoints replaces `[addr_b]` with `[addr_v6]`.
  let cfg_dyn = compact_cfg_with(&[addr_b], &[])?;
  let dyn_handle = connect_and_probe_obj(&cfg_dyn).await?;
  let dyn_feed = EndpointFeed::new();
  let dyn_refresh =
    spawn_topo_refresh_task(&dyn_handle, &cfg_dyn, Some(dyn_feed.clone()), refresh_cfg);
  let v6_only = NodeEndpointSet::single(bulk_ep(addr_v6, 2, 250)?)?;
  dyn_feed.push_endpoints(v6_only);
  wait_until(Duration::from_secs(3), || {
    dyn_refresh.applied_count() >= 1
      && dyn_handle
        .bulk_slot_views()
        .iter()
        .all(|v| v.meta.addr == addr_v6)
  })
  .await?;
  srv_b.begin_drain();
  roundtrip_stream(&dyn_handle.store(), "g11/refresh/v6-only", &[0x7a_u8; 512]).await?;
  dyn_refresh.stop().await;

  srv_v6.begin_drain();
  Ok(())
}

#[hio::test]
async fn background_refresh_backs_off_on_unreachable_and_hot_reloads_conf_dir()
-> Result<(), Box<dyn Error>> {
  let backing = MemObjStore::new();
  let ep_a = server_ep(v4_loopback(), 102)?;
  let addr_a = ep_a.local_addr()?;
  let srv_a = Rc::new(ObjRpcServer::new(ep_a, backing.clone()));
  let srv_a_run = Rc::clone(&srv_a);
  let _task_a = spawn_local(async move {
    let _ = srv_a_run.serve().await;
  });

  let ep_b = server_ep(v4_loopback(), 103)?;
  let addr_b = ep_b.local_addr()?;
  let srv_b = Rc::new(ObjRpcServer::new(ep_b, backing.clone()));
  let srv_b_run = Rc::clone(&srv_b);
  let _task_b = spawn_local(async move {
    let _ = srv_b_run.serve().await;
  });

  let ep_v6 = server_ep(v6_loopback(), 104)?;
  let addr_v6 = ep_v6.local_addr()?;
  let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
  let srv_v6_run = Rc::clone(&srv_v6);
  let _task_v6 = spawn_local(async move {
    let _ = srv_v6_run.serve().await;
  });

  let dir = temp_refresh_dir("conf-reload")?;
  write_refresh_conf(&dir, &[addr_a], &[addr_a])?;
  let cfg = load_conf_dir(&dir)?;
  let handle = connect_and_probe_obj(&cfg).await?;
  let store = handle.store();
  let k0 = ObjKey::parse("g11/conf-reload/k0").map_err(|err| err.to_string())?;
  store
    .put(&k0, b"before-reload", PutCond::if_absent())
    .await?;

  let refresh = spawn_topo_refresh_task(
    &handle,
    &cfg,
    None,
    TopoRefreshCfg {
      poll_interval: Duration::from_millis(50),
      backoff_base_us: 15_000,
      backoff_cap_us: 60_000,
    },
  );

  // An unreachable conf_dir update must back off cleanly without dropping healthy `addr_a`.
  let dead_addr: SocketAddr = "127.0.0.1:1".parse()?;
  write_refresh_conf(&dir, &[addr_a], &[dead_addr])?;
  wait_until(Duration::from_secs(5), || refresh.error_count() >= 1).await?;
  assert_eq!(handle.bulk_path_count(), 1);
  assert_eq!(store.get(&k0).await?.data, b"before-reload");

  // Updating `node.nt` `obj_peer_li` to `[addr_b, addr_v6]` hot-reconciles without SIGHUP.
  write_refresh_conf(&dir, &[addr_a], &[addr_b, addr_v6])?;
  wait_until(Duration::from_secs(5), || {
    let views = handle.bulk_slot_views();
    refresh.applied_count() >= 1
      && views.len() == 2
      && views.iter().any(|v| v.meta.addr == addr_b)
      && views.iter().any(|v| v.meta.addr == addr_v6)
  })
  .await?;

  srv_a.begin_drain();
  assert_eq!(store.get(&k0).await?.data, b"before-reload");
  roundtrip_stream(&store, "g11/conf-reload/after", &[0x3e_u8; 1024]).await?;

  refresh.stop().await;
  srv_b.begin_drain();
  srv_v6.begin_drain();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
