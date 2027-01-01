//! GV3_60 regression: an uncertain commit that lost its retry segment must self-heal
//! through a fenced reopen (`revoke -> acquire(epoch + 1)`) driven by the lease loop.
#![cfg(all(feature = "role-obj", feature = "role-kv"))]
#![recursion_limit = "256"]

use core::{
  cell::{Cell, OnceCell},
  future::Future,
};
use std::{
  collections::BTreeMap,
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvReaderLease, KvReaderRegReq, KvRpcErr,
  KvTxnGetLeasedReq,
};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView,
  ShardMgr,
};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use anydb_srv::server::{
  kv_adapter::RemoteKvStore,
  node_kv::{KvNodeMesh, LeaseRenewArgs, NodeCoreKvDispatch, NodeShardMgr, spawn_lease_renew_loop},
  obj_adapter::NodeObjStore,
};
use hio::{JoinHandle, Runtime, current_driver, current_net_core, spawn_local};
use hio_cache::{HybridCfg, RegionCfg};
use hio_exec::sleep;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type GrantRes = DriverResult<LeaseGrant>;

const SPI_NODE: NodeId = NodeId(1);
const SHARD: ShardId = ShardId(0);
const LEASE_TTL_MS: u64 = 5_000;
const CLOCK_MS: u64 = 1_000;
const SNAPSHOT_MS: u64 = 3_000;
const REOPEN_WAIT_MS: u64 = 30_000;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|cell| {
    let next = cell.get().saturating_add(1);
    cell.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-gv3-60-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

/// In-memory witness lease authority granting one owner per shard with monotonic epochs.
#[derive(Clone)]
struct TestLeaseAuthority {
  clock_ms: Rc<Cell<u64>>,
  fenced_epoch: Rc<Cell<Epoch>>,
  serviceable: Rc<Cell<Option<LeaseGrant>>>,
  seq: Rc<Cell<u64>>,
}

impl TestLeaseAuthority {
  fn new(clock_ms: Rc<Cell<u64>>) -> Self {
    Self {
      clock_ms,
      fenced_epoch: Rc::new(Cell::new(Epoch(0))),
      serviceable: Rc::new(Cell::new(None)),
      seq: Rc::new(Cell::new(0)),
    }
  }

  fn stale_epoch(&self, epoch: Epoch) -> DriverErr {
    DriverErr::StaleEpoch {
      expected: self.fenced_epoch.get(),
      actual: epoch,
    }
  }

  fn lease_grant(&self, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
    LeaseGrant {
      shard: SHARD,
      owner,
      epoch,
      expire_ms: DeadlineMs(self.clock_ms.get().saturating_add(ttl_ms)),
    }
  }
}

impl LeaseAuthority for TestLeaseAuthority {
  async fn begin_handoff(&mut self, _shard: ShardId, owner: NodeId) -> GrantRes {
    let epoch = Epoch(self.fenced_epoch.get().0.saturating_add(1));
    self.fenced_epoch.set(epoch);
    self.serviceable.set(None);
    self.seq.set(0);
    let mut grant = self.lease_grant(owner, epoch, 0);
    grant.expire_ms = DeadlineMs(0);
    Ok(grant)
  }

  async fn publish(
    &mut self,
    _shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> GrantRes {
    if self.fenced_epoch.get() != epoch {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn renew(
    &mut self,
    _shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> GrantRes {
    if self.fenced_epoch.get() != epoch || self.seq.get() != prev_gen {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn revoke(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    if self.fenced_epoch.get() != epoch || self.seq.get() != seq {
      return Err(self.stale_epoch(epoch));
    }
    self.serviceable.set(None);
    Ok(())
  }

  async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let fenced_epoch = self.fenced_epoch.get();
    if fenced_epoch.0 == 0 {
      return Ok(None);
    }
    Ok(Some((
      ShardAuthView {
        fenced_epoch,
        serviceable: self.serviceable.get(),
      },
      self.seq.get(),
    )))
  }
}

#[derive(Clone)]
struct FaultWalObjStore {
  inner: MemObjStore,
  fail_next_wal: Rc<Cell<bool>>,
}

impl ObjStore for FaultWalObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") && self.fail_next_wal.replace(false) {
      return Err(ObjErr::Backend("injected WAL upload failure".into()));
    }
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultWalObjStore {
  type PinnedFile = <MemObjStore as ObjStreamStore>::PinnedFile;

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

async fn make_shard_mgr(
  dir: &Path,
  clock_ms: Rc<Cell<u64>>,
  fail_next_wal: Rc<Cell<bool>>,
) -> TestResult<(NodeShardMgr, JoinHandle<()>)> {
  let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = srv_ep.local_addr()?;
  let srv = ObjRpcServer::new(
    srv_ep,
    FaultWalObjStore {
      inner: MemObjStore::new(),
      fail_next_wal,
    },
  );
  let srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )?);
  let conn = cli_ep.connect(addr).await?;
  let peer_conn = Rc::new(ObjPeerConn::new(
    Rc::clone(&cli_ep),
    addr,
    RpcClient::new(conn),
  ));
  let obj_store = NodeObjStore::Remote(Rc::new(PeerObjClient::remote_pool_reconnect(
    peer_conn,
    Duration::from_secs(5),
  )));
  let mut region_cfg = RegionCfg::new(dir.join("cache"), 4, 4 * 1024 * 1024);
  region_cfg.direct = false;
  region_cfg.fixed_buf_slots = 16;
  let region = open_region_cache(current_driver(), region_cfg)
    .await
    .map_err(|err| format!("open cache failed: {err}"))?;
  let cache = HybridCache::with_cfg(
    HybridCfg::new(4 * 1024 * 1024),
    region,
    HybridAdmit::default(),
  );
  let mgr = ShardMgr::new(SPI_NODE, LEASE_TTL_MS, obj_store, cache, HotCfg::default())?
    .with_clock_ms(clock_ms);
  Ok((Rc::new(mgr), srv_task))
}

fn coverage_member() -> CoverageMember {
  CoverageMember {
    node_id: SPI_NODE,
    core_id: 0,
    keyspace_id: 0,
  }
}

fn wire_member() -> KvCoverageMember {
  KvCoverageMember {
    node_id: SPI_NODE.0,
    core_id: 0,
    keyspace_id: 0,
  }
}

/// Writes one compressible batch whose uncompressed weight exceeds `MAX_SMALL_OBJ_BYTE` and
/// fails the WAL RPC upload after launch, leaving no retry segment until fenced reopen.
async fn poison_with_oversized_commit(
  mgr: &NodeShardMgr,
  fail_next_wal: &Rc<Cell<bool>>,
  ts_ms: u64,
) -> TestResult {
  let engine = mgr.engine_live(SHARD)?;
  let oversized_val = vec![7_u8; MAX_SMALL_OBJ_BYTE.saturating_add(4096)];
  fail_next_wal.set(true);
  let res = engine
    .write_registered_sync(
      vec![WalOp::put(b"gv3_60".to_vec(), oversized_val)],
      Some(engine.begin_commit_ts(ts_ms, 0)),
      Vec::new(),
    )
    .await;
  fail_next_wal.set(false);
  assert!(res.is_err(), "oversized WAL object must be rejected");
  assert!(mgr.shard_needs_fenced_reopen(SHARD));
  Ok(())
}

async fn wait_for_epoch(mgr: &NodeShardMgr, epoch: Epoch) -> TestResult {
  let deadline = Duration::from_millis(REOPEN_WAIT_MS);
  let step = Duration::from_millis(25);
  let mut waited = Duration::ZERO;
  while waited < deadline {
    if mgr.lease(SHARD).is_some_and(|lease| lease.epoch == epoch) {
      return Ok(());
    }
    sleep(step).await;
    waited = waited.saturating_add(step);
  }
  Err(format!("shard never reached fenced epoch {epoch:?}").into())
}

async fn register_reader(
  dispatch: &NodeCoreKvDispatch,
  epoch: Epoch,
  reader_id: u64,
) -> TestResult<KvReaderLease> {
  let deadline = Duration::from_millis(REOPEN_WAIT_MS);
  let step = Duration::from_millis(25);
  let mut waited = Duration::ZERO;
  loop {
    let res = dispatch
      .reader_register(
        SHARD,
        Some(epoch),
        KvReaderRegReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: SHARD.0,
          epoch: Some(epoch.0),
          reader_id,
          member: wire_member(),
          read_ms: SNAPSHOT_MS,
          read_log: 0,
          ttl_ms: 60_000,
        },
      )
      .await;
    match res {
      Ok(lease) => return Ok(lease),
      // The acquire completion installs the coverage roster after publishing the grant.
      Err(err) if waited >= deadline => {
        return Err(format!("reader registration failed: {err}").into());
      }
      Err(_) => {
        sleep(step).await;
        waited = waited.saturating_add(step);
      }
    }
  }
}

#[test]
fn gv3_60_uncertain_commit_self_heals_through_fenced_reopen() -> TestResult {
  let dir = unique_dir("reopen");
  let rt = Runtime::new()?;
  let out: TestResult = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    let topo_h = mesh.topo().spawn_actor(&stop)?;
    let mesh_h = mesh.spawn_mesh_actor(&stop)?;
    let clock = Rc::new(Cell::new(CLOCK_MS));
    let fail_next_wal = Rc::new(Cell::new(false));
    let (mgr, obj_srv_task) =
      make_shard_mgr(&dir, Rc::clone(&clock), Rc::clone(&fail_next_wal)).await?;
    let authority = TestLeaseAuthority::new(Rc::clone(&clock));
    let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), authority);
    let grant = client.acquire(SHARD).await?;
    assert_eq!(grant.epoch, Epoch(1));
    mgr
      .set_coverage_roster(
        SHARD,
        grant.epoch,
        CoverageRoster {
          coverage_ver: 1,
          member_li: vec![coverage_member()],
        },
      )
      .await?;
    mesh.register_live_grant(0, grant, &[]).await;
    let mut grant_li = BTreeMap::new();
    grant_li.insert(SHARD.0, grant);
    let lease_h = spawn_lease_renew_loop(
      LeaseRenewArgs {
        core_idx: 0,
        spi_node: SPI_NODE,
        lease_ttl_ms: LEASE_TTL_MS,
        mesh: mesh.clone(),
        mgr: Rc::clone(&mgr),
        grant_li,
        lease_client: client,
        renew_seed_li: Vec::new(),
        kv_store_cell: Rc::new(OnceCell::<RemoteKvStore>::new()),
        kv_store_ready: Rc::new(Notify::new()),
      },
      &stop,
    )?;
    let dispatch = mesh.dispatch_for_core(0, SPI_NODE, Rc::clone(&mgr))?;

    // 1. A leased snapshot read is served while no commit is unresolved.
    let lease = register_reader(&dispatch, grant.epoch, 1).await?;
    let first = dispatch
      .txn_get_leased(
        SHARD,
        Some(grant.epoch),
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          key: b"gv3_60".to_vec(),
        },
      )
      .await?;
    assert!(!first.found);

    // 2. An oversized commit poisons the floor: the same snapshot read fails with KeyLocked.
    poison_with_oversized_commit(&mgr, &fail_next_wal, 2_000).await?;
    let lease = register_reader(&dispatch, grant.epoch, 2).await?;
    let blocked = dispatch
      .txn_get_leased(
        SHARD,
        Some(grant.epoch),
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          key: b"gv3_60".to_vec(),
        },
      )
      .await;
    assert!(
      matches!(blocked, Err(KvRpcErr::KeyLocked)),
      "uncertain floor must block snapshot reads, got {blocked:?}"
    );

    // 3. The dispatch-triggered request revokes and re-acquires the shard at epoch + 1.
    wait_for_epoch(&mgr, Epoch(2)).await?;
    assert!(!mgr.shard_needs_fenced_reopen(SHARD));
    let lease = register_reader(&dispatch, Epoch(2), 3).await?;
    let healed = dispatch
      .txn_get_leased(
        SHARD,
        Some(Epoch(2)),
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          key: b"gv3_60".to_vec(),
        },
      )
      .await?;
    assert!(!healed.found);

    // 4. The renewal inspection is the fallback wakeup when no request observes the failure.
    poison_with_oversized_commit(&mgr, &fail_next_wal, 2_500).await?;
    wait_for_epoch(&mgr, Epoch(3)).await?;
    assert!(!mgr.shard_needs_fenced_reopen(SHARD));
    let lease = register_reader(&dispatch, Epoch(3), 4).await?;
    let after_scan = dispatch
      .txn_get_leased(
        SHARD,
        Some(Epoch(3)),
        KvTxnGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          key: b"gv3_60".to_vec(),
        },
      )
      .await?;
    assert!(!after_scan.found);
    assert!(
      dispatch
        .get(SHARD, Some(Epoch(3)), b"gv3_60")
        .await?
        .is_none()
    );

    stop.trigger();
    obj_srv_task.abort();
    let _ = lease_h.await;
    let _ = topo_h.await;
    let _ = mesh_h.await;
    Ok(())
  }));
  let _ = fs::remove_dir_all(&dir);
  out
}
