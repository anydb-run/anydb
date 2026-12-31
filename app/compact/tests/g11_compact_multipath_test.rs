//! Multi-path `BULK`-plane coverage for the compaction failover object client.

mod support;

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::{
  cell::{Cell, RefCell},
  fs,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
  path::{Path, PathBuf},
  rc::Rc,
  time::Instant,
};

use anydb_compact::{
  CompactCfg, FailoverObjClient, ObjClientHandle, SharedObj, WorkerErr, connect_bulk_endpoints,
  local_bind_for_seed_li, parse_conf_pair,
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::sst_obj_key;
use anydb_mock_obj::MemObjStore;
#[cfg(feature = "quic-mtls")]
use anydb_obj_server::ObjRpcHandler;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  Epoch, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask, ShardId,
};
#[cfg(feature = "quic-mtls")]
use hio::sync::Notify;
use hio::{
  PlatDriver, current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  time::sleep,
  watch::{ProcExitStatus, wait_proc_exit},
};
#[cfg(feature = "quic-mtls")]
use hio_exec::select;
#[cfg(feature = "quic-mtls")]
use hio_quic::{EndpointCfg, QuicEndpointSet, ServerCfg};
#[cfg(feature = "quic-mtls")]
use hio_quic_plain::PlainEndpointSet;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcSetServer;
use hio_rpc::{PathState, PlaneMask};
use hio_trait::PathView;
use support::{
  SstEntry, TestConf, decode_sst, encode_sst, free_udp_addr, ready_cnt, spawn_compactd, temp_dir,
  write_conf,
};

const COMPACT_NT: &str = "\
enabled: true
poll_ms: 250
heartbeat_ms: 500
lease_timeout_ms: 1500
gc_grace_ms: 60000
max_job_cnt: 2
bottommost_level: 6
";

fn spawn_plain_srv<S: ObjStore + ObjStreamStore + Clone + 'static>(
  route: u8,
  backing: S,
) -> (
  SocketAddr,
  Rc<ObjRpcServer<PlatDriver, S>>,
  hio::JoinHandle<()>,
) {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::from(([127, 0, 0, 1], 0)),
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing));
  let s = Rc::clone(&srv);
  let task = spawn_local(async move {
    let _ = s.serve().await;
  });
  (addr, srv, task)
}

fn compact_cfg(seeds: &[SocketAddr]) -> CompactCfg {
  let mut node_nt = String::from(
    "node_id: compact-g11\npeer_listen: 127.0.0.1:0\nshutdown_grace_ms: 3000\nconsensus:\n  seed_li:\n",
  );
  for s in seeds {
    node_nt.push_str(&format!("    - {s}\n"));
  }
  parse_conf_pair(Path::new("/tmp"), &node_nt, COMPACT_NT).unwrap()
}

fn bulk_endpoint(addr: SocketAddr, nic_group: u8) -> NodeEndpoint {
  NodeEndpoint::new(
    addr,
    SpiNetClass::Private,
    SpiPlaneMask::BULK,
    nic_group,
    100,
  )
  .unwrap()
}

fn non_bulk_endpoint(ip4: u8, plane: SpiPlaneMask, nic: u8) -> NodeEndpoint {
  NodeEndpoint::new(
    SocketAddr::from(([127, 0, 0, ip4], 1)),
    SpiNetClass::Private,
    plane,
    nic,
    100,
  )
  .unwrap()
}

async fn get_stream_payload(
  store: &SharedObj<FailoverObjClient>,
  key: ObjKey,
  chunk_byte: usize,
) -> Vec<u8> {
  let received = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&received);
  let req = StreamGetReq {
    key,
    range: None,
    chunk_byte,
    max_inflight: 4,
  };
  let total = store
    .get_stream(req, |d| {
      sink.borrow_mut().extend_from_slice(&d);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(total as usize, received.borrow().len());
  received.borrow().clone()
}

async fn check_stream(
  store: &SharedObj<FailoverObjClient>,
  name: &str,
  payload: &[u8],
  chunk: usize,
) -> ObjKey {
  let (key, data, mut sent) = (ObjKey::parse(name).unwrap(), payload.to_vec(), 0_u32);
  store
    .put_stream(
      StreamPutInit::new(key.clone(), PutCond::if_absent()),
      || {
        let out = (sent == 0).then(|| data.clone());
        sent += 1;
        async move { Ok(out) }
      },
    )
    .await
    .unwrap();
  assert_eq!(get_stream_payload(store, key.clone(), chunk).await, payload);
  key
}

async fn wait_for_circuit_open(handle: &ObjClientHandle, addr: SocketAddr) {
  let mut tripped = false;
  for _ in 0..200 {
    let open = handle
      .bulk_slot_views()
      .iter()
      .any(|view| view.meta.addr == addr && view.state == PathState::CircuitOpen);
    if open {
      tripped = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    tripped,
    "BULK path {addr} must trip to CircuitOpen after its server drains"
  );
}

#[hio::test]
async fn bulk_endpoints_serve_object_traffic_and_fail_over() {
  let backing = MemObjStore::new();
  let (addr_a, srv_a, _serve_a) = spawn_plain_srv(40, backing.clone());
  let (addr_b, _srv_b, _serve_b) = spawn_plain_srv(41, backing);

  // Non-BULK endpoints sit on unroutable loopback ports and must never be dialed.
  let set = NodeEndpointSet::new([
    bulk_endpoint(addr_a, 0),
    bulk_endpoint(addr_b, 1),
    non_bulk_endpoint(2, SpiPlaneMask::CONTROL, 2),
    non_bulk_endpoint(3, SpiPlaneMask::DATA, 3),
  ])
  .unwrap();

  let cfg = compact_cfg(&[addr_a]);
  let handle = connect_bulk_endpoints(&cfg, &set).await.unwrap();
  assert_eq!(handle.bulk_path_count(), 2);
  let views = handle.bulk_slot_views();
  assert_eq!(views.len(), 2);
  assert!(views.iter().all(|view| view.meta.planes == PlaneMask::BULK));
  assert_eq!(handle.connected_seed(), views[0].meta.addr);

  let store = handle.store();
  let key = ObjKey::parse("g11/compact/obj-0").unwrap();
  store
    .put(&key, b"compact-multipath", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(store.get(&key).await.unwrap().data, b"compact-multipath");
  assert_eq!(store.head(&key).await.unwrap().size_byte, 17);

  let stream_key = check_stream(&store, "g11/compact/stream-0", &vec![0x77_u8; 2048], 2048).await;
  let _ = stream_key;

  // Draining one server simulates a single healthy BULK link failing.
  srv_a.begin_drain();
  sleep(Duration::from_millis(50)).await;

  let mut saw_open = false;
  for idx in 0..20_u32 {
    let key = ObjKey::parse(&format!("g11/compact/after-drain-{idx}")).unwrap();
    let payload = format!("after-drain-{idx}").into_bytes();
    store
      .put(&key, &payload, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(store.get(&key).await.unwrap().data, payload);
    if handle
      .bulk_slot_views()
      .iter()
      .any(|view| view.state == PathState::CircuitOpen)
    {
      saw_open = true;
      break;
    }
  }
  assert!(
    saw_open,
    "the drained BULK path must trip while the peer keeps serving traffic"
  );
  assert_eq!(handle.bulk_path_count(), 2);
  assert_eq!(store.get(&key).await.unwrap().data, b"compact-multipath");
}

#[hio::test]
async fn non_bulk_endpoint_sets_are_rejected() {
  let c = non_bulk_endpoint(4, SpiPlaneMask::CONTROL, 0);
  let d = non_bulk_endpoint(5, SpiPlaneMask::DATA, 1);
  let set = NodeEndpointSet::new([c, d]).unwrap();
  let cfg = compact_cfg(&[c.addr]);
  let outcome = connect_bulk_endpoints(&cfg, &set).await;
  assert!(
    matches!(outcome, Err(WorkerErr::ObjUnreachable(_))),
    "endpoint sets without BULK paths must be rejected"
  );
}

#[hio::test]
async fn drained_path_streams_fail_over_without_generation_change() {
  let backing = MemObjStore::new();
  let (addr_a, srv_a, _serve_a) = spawn_plain_srv(60, backing.clone());
  let (addr_b, _srv_b, _serve_b) = spawn_plain_srv(61, backing);

  let set = NodeEndpointSet::new([bulk_endpoint(addr_a, 0), bulk_endpoint(addr_b, 1)]).unwrap();
  let cfg = compact_cfg(&[addr_a]);
  let handle = connect_bulk_endpoints(&cfg, &set).await.unwrap();
  assert_eq!(handle.connected_seed(), addr_a);
  assert_eq!(handle.bulk_path_count(), 2);
  let store = handle.store();

  let pre_payload = vec![0x11_u8; 1024];
  let pre_key = check_stream(&store, "g11/compact/pre-drain", &pre_payload, 512).await;

  srv_a.begin_drain();

  // Streams issued immediately after the drain starts must still complete through the surviving
  // path set without rotating the connected seed or dropping a configured BULK path.
  check_stream(&store, "g11/compact/urgent-drain", &vec![0x55_u8; 480], 240).await;
  assert_eq!(handle.connected_seed(), addr_a);
  assert_eq!(handle.bulk_path_count(), 2);

  wait_for_circuit_open(&handle, addr_a).await;

  check_stream(
    &store,
    "g11/compact/immediate-drain",
    &vec![0x22_u8; 700],
    256,
  )
  .await;
  assert_eq!(handle.connected_seed(), addr_a);
  assert_eq!(handle.bulk_path_count(), 2);

  sleep(Duration::from_millis(50)).await;
  check_stream(&store, "g11/compact/post-drain", &vec![0x33_u8; 900], 300).await;
  assert_eq!(handle.connected_seed(), addr_a);
  assert_eq!(handle.bulk_path_count(), 2);
  assert_eq!(store.get(&pre_key).await.unwrap().data, pre_payload);
}

#[hio::test]
async fn total_path_failure_rotates_to_live_backup_seed() {
  let backing = MemObjStore::new();
  let (addr_a, srv_a, _serve_a) = spawn_plain_srv(62, backing.clone());
  let (addr_b, srv_b, _serve_b) = spawn_plain_srv(63, backing.clone());
  let (addr_c, _srv_c, _serve_c) = spawn_plain_srv(64, backing);

  let set = NodeEndpointSet::new([bulk_endpoint(addr_a, 0), bulk_endpoint(addr_b, 1)]).unwrap();
  let cfg = compact_cfg(&[addr_a, addr_c]);
  let handle = connect_bulk_endpoints(&cfg, &set).await.unwrap();
  assert_eq!(handle.connected_seed(), addr_a);
  assert_eq!(handle.bulk_path_count(), 2);
  let store = handle.store();

  let payload = vec![0x44_u8; 600];
  let key = check_stream(&store, "g11/compact/total-failure", &payload, 256).await;

  srv_a.begin_drain();
  srv_b.begin_drain();
  wait_for_circuit_open(&handle, addr_a).await;
  wait_for_circuit_open(&handle, addr_b).await;

  check_stream(&store, "g11/compact/after-rotation", &payload, 256).await;
  assert_eq!(get_stream_payload(&store, key, 256).await, payload);
  assert_eq!(handle.connected_seed(), addr_c);
  assert_eq!(handle.bulk_path_count(), 1);
}

#[hio::test]
async fn dual_stack_ipv6_bulk_endpoints_serve_and_fail_over() {
  let (v4, v6) = (
    SocketAddr::from((Ipv4Addr::LOCALHOST, 9001)),
    SocketAddr::from((Ipv6Addr::LOCALHOST, 9002)),
  );
  let listen_li = [v4, v6];
  assert_eq!(
    local_bind_for_seed_li(
      &listen_li,
      "0.0.0.0:0".parse().unwrap(),
      "[::1]:19002".parse().unwrap()
    ),
    "[::1]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed_li(
      &listen_li,
      "[::]:0".parse().unwrap(),
      "127.0.0.1:19001".parse().unwrap()
    ),
    "127.0.0.1:0".parse::<SocketAddr>().unwrap()
  );
  let _ = (Ipv6Addr::LOCALHOST, 0);

  let ep_v6 = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
    PlainCfg::new(DcidRoute::new(0, 66)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind IPv6 bulk endpoint");
  let addr_v6 = ep_v6.local_addr().unwrap();
  let backing = MemObjStore::new();
  let (addr_v4, srv_v4, _serve_v4) = spawn_plain_srv(65, backing.clone());
  let srv_v6 = Rc::new(ObjRpcServer::new(ep_v6, backing));
  let _serve_v6 = spawn_local(async move {
    let _ = srv_v6.serve().await;
  });

  let node_nt = format!(
    "node_id: compact-g11-v6\npeer_listen: 127.0.0.1:0\npeer_listen_li:\n  - 127.0.0.1:0\n  - [::1]:0\nshutdown_grace_ms: 3000\nconsensus:\n  seed_li:\n    - {addr_v4}\n"
  );
  let cfg = parse_conf_pair(Path::new("/tmp"), &node_nt, COMPACT_NT).unwrap();
  let set = NodeEndpointSet::new([bulk_endpoint(addr_v4, 0), bulk_endpoint(addr_v6, 1)]).unwrap();
  let handle = connect_bulk_endpoints(&cfg, &set).await.unwrap();
  assert_eq!(handle.bulk_path_count(), 2);
  let store = handle.store();

  let payload = vec![0x5a_u8; 1024];
  let key = check_stream(&store, "g11/compact/ipv6-bulk", &payload, 256).await;

  srv_v4.begin_drain();
  wait_for_circuit_open(&handle, addr_v4).await;

  check_stream(&store, "g11/compact/ipv6-only-after-drain", &payload, 256).await;
  assert_eq!(get_stream_payload(&store, key, 256).await, payload);
  assert_eq!(handle.bulk_path_count(), 2);
}

#[derive(Clone)]
struct ListCountingStore {
  inner: MemObjStore,
  list_cnt: Rc<Cell<usize>>,
}

impl ObjStore for ListCountingStore {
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

impl ObjStreamStore for ListCountingStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.inner.put_stream(init, next_chunk).await
  }
  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[hio::test]
async fn gv1_26_idle_bulk_path_emits_no_50ms_list_page_probes() {
  let list_cnt = Rc::new(Cell::new(0));
  let backing = ListCountingStore {
    inner: MemObjStore::new(),
    list_cnt: Rc::clone(&list_cnt),
  };
  let (addr, srv, _serve) = spawn_plain_srv(45, backing);

  let cfg = compact_cfg(&[addr]);
  let set = NodeEndpointSet::new([bulk_endpoint(addr, 0)]).unwrap();
  let handle = connect_bulk_endpoints(&cfg, &set).await.unwrap();
  let after_connect = list_cnt.get();
  sleep(Duration::from_millis(180)).await;
  assert_eq!(
    list_cnt.get(),
    after_connect,
    "idle BULK probe must not spin 50ms list_page RPCs"
  );

  srv.begin_drain();
  wait_for_circuit_open(&handle, addr).await;
}

async fn run_compact_job_and_verify(obj: &MemObjStore, scope: &str, sst_base: u64, fence_ver: u64) {
  let k1 = format!("{scope}-k1").into_bytes();
  let (s1, s2) = (SstId(sst_base), SstId(sst_base + 1));
  let val = format!("new-{scope}").into_bytes();
  let raw1 = encode_sst(&[SstEntry {
    key: k1.clone(),
    seq: 10,
    value: Some(b"old".to_vec()),
  }]);
  let raw2 = encode_sst(&[SstEntry {
    key: k1.clone(),
    seq: 20,
    value: Some(val.clone()),
  }]);
  for (s, raw) in [(s1, raw1), (s2, raw2)] {
    obj
      .put(&sst_obj_key(scope, s).unwrap(), &raw, PutCond::if_absent())
      .await
      .unwrap();
  }
  let store = CompactionsStore::new(obj.clone(), scope);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: fence_ver,
    min_l0_ulid_ms: fence_ver,
  };
  let opts = PlanJobOpts {
    shard: ShardId::new(1),
    input_sst_li: vec![s1, s2],
    target_level: 6,
    fence,
    tier_spec: None,
    key_range: CompactionRange::full(),
    max_output_bytes: 0,
    can_drop_tombstones: true,
    input_level_li: vec![(1, s1), (0, s2)],
    now_ms: 1_000,
  };
  let job_id = store.plan_job_with_meta(opts).await.unwrap().id;
  let dl = Instant::now() + Duration::from_secs(15);
  loop {
    let st = store.load_state().await.unwrap();
    if let Some(job) = st
      .job_li
      .iter()
      .find(|j| j.id == job_id && j.state == CompactionJobState::Compacted)
    {
      let out = obj
        .get(&sst_obj_key(scope, job.output_sst_li[0]).unwrap())
        .await
        .unwrap();
      let entries = decode_sst(&out.data).await;
      assert_eq!(entries.len(), 1);
      assert_eq!(
        (&entries[0].key, entries[0].value.as_deref()),
        (&k1, Some(val.as_slice()))
      );
      return;
    }
    assert!(
      Instant::now() < dl,
      "timed out waiting for {scope} compaction"
    );
    sleep(Duration::from_millis(10)).await;
  }
}

fn spawn_compactd_with_check(
  dir: &Path,
  ready: &Path,
  check_only: bool,
) -> (u32, support::ChildGuard) {
  let (conf_s, ready_s) = (
    dir.to_string_lossy().into_owned(),
    ready.to_string_lossy().into_owned(),
  );
  let mut args = vec![
    PathView::new(b"--conf-dir"),
    PathView::new(conf_s.as_bytes()),
  ];
  if check_only {
    args.push(PathView::new(b"--check"));
  }
  let env_kv = [(
    PathView::new(b"ANYDB_READY_FILE"),
    PathView::new(ready_s.as_bytes()),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_env_li(&env_kv)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let pid = child.pid;
  (pid, support::ChildGuard(Some(pid)))
}

async fn spawn_ready_compactd(dir: &Path, needle: &str) -> (u32, support::ChildGuard, PathBuf) {
  let ready = dir.join("ready.txt");
  let (pid, guard) = spawn_compactd(dir, &ready);
  let dl = Instant::now() + Duration::from_secs(10);
  while !fs::read_to_string(&ready)
    .unwrap_or_default()
    .contains(needle)
  {
    assert!(Instant::now() < dl, "compactd not ready (`{needle}`)");
    sleep(Duration::from_millis(5)).await;
  }
  (pid, guard, ready)
}

async fn stop_compactd_cleanly(pid: u32, guard: &mut support::ChildGuard) {
  let drv = current_driver();
  let mut exit_pin = pin!(wait_proc_exit(pid));
  let _ = poll_fn(|cx| Poll::Ready(exit_pin.as_mut().poll(cx))).await;
  drv.proc_kill(pid, ProcSignal::Terminate).unwrap();
  let exit = exit_pin.await.unwrap();
  guard.0.take();
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "compactd exited with {exit:?}"
  );
}

fn write_multipath_conf(
  dir: &Path,
  node_id: &str,
  endpoints: &[(SocketAddr, &str)],
  obj_peers: &[SocketAddr],
  tls: Option<(&Path, &Path, &Path)>,
) {
  write_conf(&TestConf {
    dir,
    node_id,
    peer_listen: free_udp_addr(),
    seed: obj_peers[0],
    work: &dir.join("work"),
    shutdown_grace_ms: 1000,
    max_job_cnt: 4,
  });
  let ep_s: String = endpoints
    .iter()
    .map(|&(a, c)| {
      // NestedText block lists only support inline `[...]` at line start, so planes use block form.
      format!(
        "  - addr: {a}\n    net_class: {c}\n    planes:\n      - bulk\n      - control\n      - data\n"
      )
    })
    .collect();
  let peer_s: String = obj_peers.iter().map(|a| format!("  - {a}\n")).collect();
  let seed_s: String = obj_peers.iter().map(|a| format!("    - {a}\n")).collect();
  let tls_s = tls.map_or_else(String::new, |(ca, cert, key)| {
    format!(
      "tls:\n  peer_ca_cert: {}\n  peer_cert: {}\n  peer_key: {}\n",
      ca.display(),
      cert.display(),
      key.display()
    )
  });
  let nt = format!(
    "node_id: {node_id}\npeer_listen: {}\nshutdown_grace_ms: 1000\nadvertise_endpoint_li:\n{ep_s}obj_peer_li:\n{peer_s}{tls_s}consensus:\n  seed_li:\n{seed_s}",
    free_udp_addr()
  );
  fs::write(dir.join("node.nt"), nt).unwrap();
}

async fn expect_conf_fail(
  tag: &str,
  endpoints: &[(SocketAddr, &str)],
  peers: &[SocketAddr],
  tls: Option<(&Path, &Path, &Path)>,
  check_only: bool,
) {
  let dir = temp_dir(tag);
  write_multipath_conf(&dir, tag, endpoints, peers, tls);
  let ready = dir.join("ready.txt");
  let (pid, mut guard) = spawn_compactd_with_check(&dir, &ready, check_only);
  let exit = wait_proc_exit(pid).await.unwrap();
  guard.0.take();
  assert!(
    !matches!(exit, ProcExitStatus::Exited(0)),
    "expected failure for `{tag}`, got {exit:?}"
  );
  assert_eq!(ready_cnt(&ready), 0);
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "quic-mtls")]
#[hio::test]
async fn compactd_bin_mixed_and_mtls_only_failover_and_compaction() {
  let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
  let (ca, cert, key) = (
    root.join("../../hio/core/test/fixture/certs/localhost.pem"),
    root.join("../../hio/core/test/fixture/certs/localhost.pem"),
    root.join("../../hio/core/test/fixture/certs/key.pem"),
  );
  let obj = MemObjStore::new();
  let priv_set = PlainEndpointSet::bind_all(
    current_net_core(),
    &["127.0.0.1:0".parse().unwrap()],
    PlainCfg::new(DcidRoute::new(0, 71))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )
  .unwrap();
  let srv_priv = Rc::new(PeerRpcSetServer::new(Some(priv_set), None));
  let p_priv = srv_priv.plain_addr_li().unwrap()[0];
  let stop_priv = Rc::new(Notify::new());
  let (sp_c, sp_stop, priv_obj) = (Rc::clone(&srv_priv), Rc::clone(&stop_priv), obj.clone());
  let _t_priv = spawn_local(async move {
    let _ = select(sp_c.serve(ObjRpcHandler::new(priv_obj)), sp_stop.notified()).await;
    drop(sp_c);
  });

  let srv_cfg = ServerCfg::mtls_from_pem_files(
    EndpointCfg::default().with_identity(DcidRoute::new(0, 72)),
    &ca,
    &cert,
    &key,
    &[b"anydb-peer-rpc"],
  )
  .unwrap();
  let srv_pub = Rc::new(PeerRpcSetServer::new(
    None,
    Some(QuicEndpointSet::bind_all(current_net_core(), &[free_udp_addr()], srv_cfg).unwrap()),
  ));
  let p_pub = srv_pub.mtls_addr_li().unwrap()[0];
  let (sp_pub, pub_obj) = (Rc::clone(&srv_pub), obj.clone());
  let _t_pub = spawn_local(async move {
    let _ = sp_pub.serve(ObjRpcHandler::new(pub_obj)).await;
  });

  let dir_mix = temp_dir("m5-mixed");
  write_multipath_conf(
    &dir_mix,
    "compact-m5-mixed",
    &[(p_priv, "private"), (p_pub, "public")],
    &[p_priv, p_pub],
    Some((&ca, &cert, &key)),
  );
  let (pid_mix, mut g_mix, ready_mix) =
    spawn_ready_compactd(&dir_mix, "ready node=compact-m5-mixed").await;
  run_compact_job_and_verify(&obj, "m5-mixed", 1, 1).await;

  srv_priv.begin_drain();
  drop(srv_priv);
  stop_priv.notify_one();
  sleep(Duration::from_millis(20)).await;
  run_compact_job_and_verify(&obj, "m5-failover", 10, 5).await;
  assert_eq!(ready_cnt(&ready_mix), 1);
  stop_compactd_cleanly(pid_mix, &mut g_mix).await;
  let _ = fs::remove_dir_all(&dir_mix);

  let dir_pub = temp_dir("m5-pub");
  write_multipath_conf(
    &dir_pub,
    "compact-m5-pub",
    &[(p_pub, "public")],
    &[p_pub],
    Some((&ca, &cert, &key)),
  );
  let (pid_pub, mut g_pub, _) = spawn_ready_compactd(&dir_pub, &format!("seed={p_pub}")).await;
  run_compact_job_and_verify(&obj, "m5-pub-only", 20, 10).await;
  stop_compactd_cleanly(pid_pub, &mut g_pub).await;
  let _ = fs::remove_dir_all(&dir_pub);

  let (bad_ca, bad_cert, bad_key) = (
    root.join("../cli/tests/data/tls_other_ca_cert.pem"),
    root.join("../cli/tests/data/tls_cert.pem"),
    root.join("../cli/tests/data/tls_key.pem"),
  );
  for (tag, tls_opt) in [
    (
      "bad-ca",
      Some((bad_ca.as_path(), cert.as_path(), key.as_path())),
    ),
    (
      "bad-cert",
      Some((ca.as_path(), bad_cert.as_path(), bad_key.as_path())),
    ),
    ("no-tls", None),
  ] {
    expect_conf_fail(tag, &[(p_pub, "public")], &[p_pub], tls_opt, false).await;
  }
  srv_pub.shutdown().await;
}

#[cfg(not(feature = "quic-mtls"))]
#[hio::test]
async fn compactd_bin_no_quic_mtls_fails_closed() {
  let obj = MemObjStore::new();
  let (addr, srv, _srv_task) = spawn_plain_srv(73, obj.clone());
  let dir_ok = temp_dir("m5-plain");
  write_multipath_conf(
    &dir_ok,
    "compact-plain",
    &[(addr, "private")],
    &[addr],
    None,
  );
  let (pid, mut guard, _) = spawn_ready_compactd(&dir_ok, "ready node=compact-plain").await;
  run_compact_job_and_verify(&obj, "m5-plain-nogate", 1, 1).await;
  stop_compactd_cleanly(pid, &mut guard).await;
  let _ = fs::remove_dir_all(&dir_ok);
  expect_conf_fail(
    "no-quic-tls",
    &[(addr, "private")],
    &[addr],
    Some((Path::new("ca.pem"), Path::new("c.pem"), Path::new("k.pem"))),
    true,
  )
  .await;
  expect_conf_fail("no-quic-pub", &[(addr, "public")], &[addr], None, false).await;
  srv.begin_drain();
}
