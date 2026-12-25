#![cfg(any(
  feature = "role-s3",
  feature = "role-compact",
  feature = "dns",
  feature = "mail_send"
))]

use core::cell::Cell;
#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
use core::future::Future;
#[cfg(any(
  feature = "role-s3",
  feature = "role-compact",
  feature = "dns",
  feature = "mail_send"
))]
use core::time::Duration;
#[cfg(any(feature = "role-s3", feature = "mail_send"))]
use std::net::TcpStream;
#[cfg(any(feature = "role-s3", feature = "dns", feature = "mail_send"))]
use std::thread::sleep as std_sleep;
use std::{
  cell::RefCell,
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_topo::single_endpoint_set;
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK, TXN_STATUS_COMMITTED,
  TXN_STATUS_UNKNOWN, map_kv_to_rpc_err,
};
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
#[cfg(any(feature = "role-s3", feature = "dns", feature = "mail_send"))]
use anydb_srv::server::run_generic_topology_until_unpinned;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::node_topo::{MemberUpdate, NodePeerRpcHandler, NodeTopoCoord},
};
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{node::boot_node_obj, node_kv::boot_node_kv},
};
use clap_args::clap::Command;
use hio::{current_net_core, select, spawn_local};
use hio_chan::{CloseHandle, MRx, MTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcServer;
use hlc_clock::HlcTs;
#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
use {
  anydb_mock_obj::MemObjStore,
  anydb_obj_server::ObjRpcServer,
  anydb_spi_obj::{
    ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
    RangeSpec, StreamGetReq, StreamPutInit,
  },
};
#[cfg(any(feature = "role-s3", feature = "dns", feature = "mail_send"))]
use {anydb_spi_type::EngineMask, anydb_tenant::TenantPlane};

thread_local! {
  static IF126_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = IF126_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if126-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_udp_addr() -> SocketAddr {
  let u = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
  u.local_addr().expect("udp addr")
}

fn free_tcp_port() -> u16 {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr").port()
}

fn plain_cfg(id: u8) -> PlainCfg {
  PlainCfg::new(DcidRoute {
    gen_id: id,
    core_id: 0,
  })
}

fn base_consumer_cfg(conf_dir: &Path, roles: Vec<NodeRole>) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = conf_dir.to_path_buf();
  cfg.engine.data_dir = None;
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(9);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg.admin_uds = Some(PathBuf::from(format!(
    "/tmp/anydb-if126-{}-{}.sock",
    process::id(),
    cfg.admin_listen.port()
  )));
  if roles.contains(&NodeRole::S3) {
    cfg.node.s3_listen = Some(SocketAddr::new(
      IpAddr::V4(Ipv4Addr::LOCALHOST),
      free_tcp_port(),
    ));
    cfg.node.s3_enabled = true;
  }
  cfg.node.enabled_role_li = roles;
  cfg.node.nvme_li.clear();
  cfg.node.peer_listen = None;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

type IntentMap = Rc<RefCell<BTreeMap<u64, Vec<KvTxnPrepareItem>>>>;
type CommitMap = Rc<RefCell<BTreeMap<u64, (u64, u32)>>>;
type KvSeedPairs = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone)]
struct TestLocalKv {
  kv: MemKvStore,
  intents: IntentMap,
  committed: CommitMap,
  ops: MTx<mpmc::Ring<()>>,
}

impl TestLocalKv {
  fn new(kv: MemKvStore, ops: MTx<mpmc::Ring<()>>) -> Self {
    Self {
      kv,
      intents: Rc::new(RefCell::new(BTreeMap::new())),
      committed: Rc::new(RefCell::new(BTreeMap::new())),
      ops,
    }
  }

  fn bump_ops(&self) {
    let _ = self.ops.try_send(());
  }

  async fn apply_items(&self, items: &[KvTxnPrepareItem]) -> Result<HlcTs, KvRpcErr> {
    if items.is_empty() {
      return Ok(HlcTs::new(1, 0));
    }
    let fence = self
      .kv
      .shard_fence(&items[0].key)
      .map_err(map_kv_to_rpc_err)?;
    let mut txn = self.kv.begin(None).await.map_err(map_kv_to_rpc_err)?;
    for it in items {
      let cond = match it.cond_kind {
        1 => WriteCond::IfAbsent,
        2 => WriteCond::IfPresent,
        _ => WriteCond::None,
      };
      if it.op_kind == 2 {
        txn
          .delete_cond(it.key.clone(), cond)
          .map_err(map_kv_to_rpc_err)?;
      } else {
        txn
          .put_cond(it.key.clone(), it.val.clone(), cond)
          .map_err(map_kv_to_rpc_err)?;
      }
    }
    let res = txn
      .commit(&[fence], None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    self.bump_ops();
    Ok(res.commit_ts)
  }
}

impl KvLocalStore for TestLocalKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.bump_ops();
    self
      .kv
      .get(key, None, None)
      .await
      .map_err(map_kv_to_rpc_err)
  }
  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let fence = self.kv.shard_fence(&key).map_err(map_kv_to_rpc_err)?;
    let mut txn = self.kv.begin(None).await.map_err(map_kv_to_rpc_err)?;
    txn.put(key, val).map_err(map_kv_to_rpc_err)?;
    let _ = txn
      .commit(&[fence], None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    self.bump_ops();
    Ok(())
  }
  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let fence = self.kv.shard_fence(&key).map_err(map_kv_to_rpc_err)?;
    let mut txn = self.kv.begin(None).await.map_err(map_kv_to_rpc_err)?;
    txn.delete(key).map_err(map_kv_to_rpc_err)?;
    let _ = txn
      .commit(&[fence], None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    self.bump_ops();
    Ok(())
  }
  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.bump_ops();
    let range = KeyRange {
      start: req.start.clone(),
      end: req.end.clone(),
      reverse: req.reverse,
      limit: usize::try_from(req.limit).unwrap_or(256),
    };
    let pairs = self
      .kv
      .scan(&range, None, None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    Ok(
      pairs
        .into_iter()
        .map(|p| KvScanItem {
          key: p.key,
          val: p.val,
        })
        .collect(),
    )
  }
  async fn txn_prepare(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.intents.borrow_mut().insert(req.txn_id, req.item_li);
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms.saturating_add(1),
      observed_log: 0,
    })
  }
  async fn txn_commit(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let items = self
      .intents
      .borrow_mut()
      .remove(&req.txn_id)
      .unwrap_or_default();
    let ts = self.apply_items(&items).await?;
    self
      .committed
      .borrow_mut()
      .insert(req.txn_id, (ts.physical_ms, ts.logical));
    Ok(KvTxnCommitResp {
      commit_ms: ts.physical_ms,
      commit_log: ts.logical,
    })
  }
  async fn txn_abort(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.intents.borrow_mut().remove(&req.txn_id);
    Ok(())
  }
  async fn txn_status(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    if let Some(&(commit_ms, commit_log)) = self.committed.borrow().get(&req.txn_id) {
      return Ok(KvTxnStatusResp {
        status: TXN_STATUS_COMMITTED,
        commit_ms,
        commit_log,
        expire_ms: 0,
        hlc_now_ms: 0,
        primary_key: Vec::new(),
      });
    }
    Ok(KvTxnStatusResp {
      status: TXN_STATUS_UNKNOWN,
      commit_ms: 0,
      commit_log: 0,
      expire_ms: 0,
      hlc_now_ms: 0,
      primary_key: Vec::new(),
    })
  }
  async fn txn_unlock(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.intents.borrow_mut().remove(&req.txn_id);
    Ok(())
  }
  async fn txn_get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.bump_ops();
    let ts = HlcTs::new(req.read_ms, req.read_log);
    let (found, val, ver_ms, ver_log) = match self
      .kv
      .get_versioned(&req.key, Some(ts), None)
      .await
      .map_err(map_kv_to_rpc_err)?
    {
      Some(ver) => (
        true,
        ver.val,
        ver.version.get().physical_ms,
        ver.version.get().logical,
      ),
      None => (false, Vec::new(), 0, 0),
    };
    Ok(KvTxnGetResp {
      state: TXN_GET_OK,
      found,
      val,
      ver_ms,
      ver_log,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }
  async fn txn_single_commit(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    _commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let ts = self.apply_items(&req.item_li).await?;
    Ok(KvTxnCommitResp {
      commit_ms: ts.physical_ms,
      commit_log: ts.logical,
    })
  }
  async fn txn_scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.bump_ops();
    let range = KeyRange {
      start: req.start,
      end: req.end,
      reverse: req.reverse,
      limit: usize::try_from(req.limit).unwrap_or(256),
    };
    let pairs = self
      .kv
      .scan(&range, Some(HlcTs::new(req.read_ms, req.read_log)), None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: pairs
        .into_iter()
        .map(|p| KvScanItem {
          key: p.key,
          val: p.val,
        })
        .collect(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }
  async fn txn_lock(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Ok(KvTxnLockResp {
      lock_ms: 1,
      lock_log: 0,
    })
  }
  async fn txn_unlock_pess(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }
  async fn txn_delete_range(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    let deleted = if req.check_only {
      0
    } else {
      self
        .kv
        .delete_range(&[], &req.start, &req.end, None)
        .await
        .map_err(map_kv_to_rpc_err)?
    };
    Ok(KvTxnDeleteRangeResp { deleted })
  }
  async fn poll_cdc(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Ok(KvPollCdcResp {
      event_li: Vec::new(),
      next_ms: req.after_ms,
      next_log: req.after_log,
      next_seq: req.after_seq,
      has_more: false,
      resolved_ms: req.after_ms.max(1),
      resolved_log: req.after_log,
    })
  }
}

fn drain_cnt(rx: &MRx<mpmc::Ring<()>>) -> usize {
  let mut cnt = 0;
  while rx.try_recv().is_ok() {
    cnt += 1;
  }
  cnt
}

type KvSrvGuard = (
  SocketAddr,
  MRx<mpmc::Ring<()>>,
  CloseHandle<mpmc::Null>,
  JoinHandle<()>,
);

fn spawn_remote_kv_srv(seed_pairs: KvSeedPairs) -> KvSrvGuard {
  let addr = free_udp_addr();
  let (ops_tx, ops_rx) = mpmc::bounded_block(512);
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (ready_tx, ready_rx) = mpmc::bounded_block::<()>(1);
  let handle = ThreadBuilder::new()
    .name(String::from("if126-kv-srv"))
    .spawn(move || {
      hio::Runtime::new().expect("rt kv").block_on(async move {
        let kv = MemKvStore::new();
        for (k, v) in seed_pairs {
          let fence = kv.shard_fence(&k).expect("seed fence");
          let mut txn = kv.begin(None).await.expect("seed begin");
          txn.put(k, v).expect("seed put");
          txn.commit(&[fence], None).await.expect("seed commit");
        }
        let topo = NodeTopoCoord::new(1);
        let stop = Shutdown::new();
        let _actor = topo.spawn_actor(&stop).expect("topo actor");
        topo.set_shard_count(1).await;
        topo
          .upsert_member(MemberUpdate {
            id: NodeId(1),
            incarnation: 1,
            locality: Locality::default(),
            endpoint_li: single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("ep"),
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          })
          .await;
        topo
          .upsert_shard_grant(ShardId(0), NodeId(1), Epoch::new(1))
          .await;
        let ep =
          PlainEndpoint::bind(current_net_core(), addr, plain_cfg(0x11)).expect("bind kv ep");
        let handler =
          NodePeerRpcHandler::new(KvRpcHandler::new(TestLocalKv::new(kv, ops_tx)), topo, None);
        let srv = RpcServer::new(ep);
        let stop_bg = stop.clone();
        spawn_local(async move {
          let _ = stop_rx.recv().await;
          stop_bg.trigger();
        });
        let _ = ready_tx.try_send(());
        let mut serve = core::pin::pin!(srv.serve(handler));
        let _ = select(stop.wait(), &mut serve).await;
      });
    })
    .expect("spawn kv srv");
  let _ = ready_rx.recv();
  (addr, ops_rx, stop_tx, handle)
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
#[derive(Clone)]
struct ObjTx {
  puts: MTx<mpmc::Ring<()>>,
  gets: MTx<mpmc::Ring<()>>,
  lists: MTx<mpmc::Ring<()>>,
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
struct ObjRx {
  #[cfg(any(feature = "role-s3", feature = "mail_send"))]
  puts: MRx<mpmc::Ring<()>>,
  #[cfg(feature = "role-s3")]
  gets: MRx<mpmc::Ring<()>>,
  #[cfg(feature = "role-compact")]
  lists: MRx<mpmc::Ring<()>>,
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
#[derive(Clone)]
struct CountingMemObj {
  inner: MemObjStore,
  cnt: ObjTx,
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
impl ObjStore for CountingMemObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let _ = self.cnt.puts.try_send(());
    self.inner.put(key, data, cond).await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let _ = self.cnt.gets.try_send(());
    self.inner.get(key).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let _ = self.cnt.lists.try_send(());
    self.inner.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
impl ObjStreamStore for CountingMemObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let _ = self.cnt.puts.try_send(());
    self.inner.put_stream(init, next_chunk).await
  }
  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let _ = self.cnt.gets.try_send(());
    self.inner.get_stream(req, on_chunk).await
  }
}

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
type ObjSrvGuard = (SocketAddr, ObjRx, CloseHandle<mpmc::Null>, JoinHandle<()>);

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
fn spawn_remote_obj_srv() -> ObjSrvGuard {
  let addr = free_udp_addr();
  let (puts_tx, _puts_rx) = mpmc::bounded_block(256);
  let (gets_tx, _gets_rx) = mpmc::bounded_block(256);
  let (lists_tx, _lists_rx) = mpmc::bounded_block(256);
  let cnt_srv = ObjTx {
    puts: puts_tx,
    gets: gets_tx,
    lists: lists_tx,
  };
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (ready_tx, ready_rx) = mpmc::bounded_block::<()>(1);
  let handle = ThreadBuilder::new()
    .name(String::from("if126-obj-srv"))
    .spawn(move || {
      hio::Runtime::new().expect("rt obj").block_on(async move {
        let ep =
          PlainEndpoint::bind(current_net_core(), addr, plain_cfg(0x22)).expect("bind obj ep");
        let obj = CountingMemObj {
          inner: MemObjStore::new(),
          cnt: cnt_srv,
        };
        let srv = ObjRpcServer::new(ep, obj);
        let stop = Shutdown::new();
        let stop_bg = stop.clone();
        spawn_local(async move {
          let _ = stop_rx.recv().await;
          stop_bg.trigger();
        });
        let _ = ready_tx.try_send(());
        let mut serve = core::pin::pin!(srv.serve());
        let _ = select(stop.wait(), &mut serve).await;
      });
    })
    .expect("spawn obj srv");
  let _ = ready_rx.recv();
  (
    addr,
    ObjRx {
      #[cfg(any(feature = "role-s3", feature = "mail_send"))]
      puts: _puts_rx,
      #[cfg(feature = "role-s3")]
      gets: _gets_rx,
      #[cfg(feature = "role-compact")]
      lists: _lists_rx,
    },
    stop_tx,
    handle,
  )
}

#[cfg(feature = "role-s3")]
fn s3_signed_roundtrip(
  addr: SocketAddr,
  method: &str,
  target: &str,
  ak: &str,
  sk: &[u8],
  body: &[u8],
) -> (u16, Vec<u8>) {
  use std::{
    io::{Read, Write},
    net::Shutdown as StdShutdown,
    str::from_utf8,
  };
  let host = addr.to_string();
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (auth, amz_date, payload_hash) =
    anydb_s3_gateway::sign_sigv4_headers(&anydb_s3_gateway::SigV4SignReq {
      method,
      host: &host,
      path,
      raw_query,
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      body,
    })
    .expect("sign sigv4");
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut stream = TcpStream::connect(addr).expect("connect s3");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  stream.write_all(head.as_bytes()).expect("write head");
  stream.write_all(body).expect("write body");
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  let _ = stream.read_to_end(&mut raw);
  let hdr_end = raw
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .expect("http header end");
  let head_str = from_utf8(&raw[..hdr_end]).expect("utf8 head");
  let status = head_str
    .lines()
    .next()
    .and_then(|l| l.split_whitespace().nth(1))
    .and_then(|s| s.parse::<u16>().ok())
    .expect("status");
  (status, raw[hdr_end + 4..].to_vec())
}

#[cfg(feature = "role-s3")]
#[test]
fn if126_role_s3_single_feature_remote_obj_kv_and_readiness_check() {
  use core::str::from_utf8;

  use anydb_s3_gateway::{CAP_S3_READ, CAP_S3_WRITE, provision_s3_credential};
  use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
  use anydb_spi_type::{PrincipalId, TenantId};

  let dir = unique_dir("s3");
  let cfg_empty = base_consumer_cfg(&dir, vec![NodeRole::S3]);
  let err_empty = validate_node_roles(&cfg_empty, CompiledRoleMask::current(), &[])
    .expect_err("missing remote peers fails");
  assert!(
    err_empty.to_string().contains("KV and Object"),
    "{err_empty}"
  );

  let (seed_pairs, t1_cred, t2_cred) = hio::Runtime::new().expect("rt seed").block_on(async {
    let seed_kv = MemKvStore::new();
    let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
    plane
      .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
      .await
      .expect("root");
    let mut creds = Vec::new();
    for (name, secret) in [
      ("acme", b"acme-secret-1".as_slice()),
      ("globex", b"globex-secret-2".as_slice()),
    ] {
      let meta = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(name))
        .await
        .expect("tenant");
      let tid = TenantId::new(meta.tenant_id).expect("tid");
      let admin = AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(1).expect("p1"),
        engine_id: EngineId::S3,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let p = plane
        .create_principal(
          &admin,
          &format!("{name}-u"),
          CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
        )
        .await
        .expect("principal");
      let (ak, _) = provision_s3_credential(&plane, &admin, p.principal_id, secret)
        .await
        .expect("provision s3");
      creds.push((ak, secret.to_vec()));
    }
    let pairs = seed_kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("dump seed")
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect::<Vec<_>>();
    (pairs, creds[0].clone(), creds[1].clone())
  });

  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);

  let mut cfg_no_kv = base_consumer_cfg(&dir, vec![NodeRole::S3]);
  cfg_no_kv.node.obj_peer_li = vec![obj_addr];
  assert!(
    validate_node_roles(&cfg_no_kv, CompiledRoleMask::current(), &[]).is_err(),
    "missing kv_peer_li fails readiness"
  );

  let mut cfg_no_listen = cfg_no_kv.clone();
  cfg_no_listen.node.kv_peer_li = vec![kv_addr];
  cfg_no_listen.node.s3_listen = None;
  assert!(
    run_generic_topology_until_unpinned(cfg_no_listen, mpmc::null_async().1).is_err(),
    "missing s3_listen fails readiness"
  );

  let mut cfg_ok = cfg_no_kv;
  cfg_ok.node.kv_peer_li = vec![kv_addr];
  let s3_addr = cfg_ok.node.s3_listen.expect("s3_listen");
  let roles = validate_node_roles(&cfg_ok, CompiledRoleMask::current(), &[]).expect("roles");
  hio::Runtime::new().expect("rt").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cfg_ok, roles, 0, &stop)
      .await
      .expect("remote obj");
    assert!(
      obj_hs.is_empty(),
      "remote obj client must bind 0 local storage listeners"
    );
    let obj_store = obj_opt.clone().expect("remote obj store");
    let key = ObjKey::parse("if126/s3.bin").expect("key");
    obj_store
      .put(&key, b"s3-remote-ok", PutCond::default())
      .await
      .expect("remote put");
    assert_eq!(
      obj_store.get(&key).await.expect("remote get").data,
      b"s3-remote-ok"
    );

    let (kv_opt, kv_hs) = boot_node_kv(&cfg_ok, roles, 9, 0, obj_opt, &stop)
      .await
      .expect("remote kv");
    assert!(kv_opt.is_some());
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
  });

  // Boot live pure-consumer role-s3 gateway node and verify cross-tenant 0 cross-read & restart durability.
  let (stop1, rx1) = mpmc::null_async();
  let cfg1 = cfg_ok.clone();
  let h1 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cfg1, rx1))
    .expect("spawn s3");
  let mut up = false;
  for _ in 0..80 {
    if TcpStream::connect(s3_addr).is_ok() {
      up = true;
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  assert!(up, "role-s3 gateway failed to bind {s3_addr}");

  let large_20k: Vec<u8> = (0..20_480).map(|i| (i % 241) as u8).collect();
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/shared", &t1_cred.0, &t1_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/shared", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/globex-only", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/small.txt",
      &t1_cred.0,
      &t1_cred.1,
      b"acme-secret"
    )
    .0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      &large_20k
    )
    .0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b"globex-secret"
    )
    .0,
    200
  );
  // 0 cross-tenant read: tenant1 cannot access tenant2's bucket, and same bucket/key returns tenant-owned payload.
  let (cross_st, cross_body) =
    s3_signed_roundtrip(s3_addr, "GET", "/globex-only", &t1_cred.0, &t1_cred.1, b"");
  assert_eq!(cross_st, 404);
  assert!(
    from_utf8(&cross_body)
      .unwrap_or("")
      .contains("NoSuchBucket")
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/small.txt",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    b"acme-secret"
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b""
    )
    .1,
    b"globex-secret"
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    large_20k
  );

  drop(stop1);
  h1.join().unwrap().unwrap();

  // Restart a fresh role-s3 consumer node over the same remote KV + Obj peers.
  let s3_addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg_ok.node.s3_listen = Some(s3_addr2);
  let (stop2, rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cfg_ok, rx2))
    .expect("spawn s3 restart");
  let mut up2 = false;
  for _ in 0..80 {
    if TcpStream::connect(s3_addr2).is_ok() {
      up2 = true;
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  assert!(up2, "restarted role-s3 gateway failed to bind {s3_addr2}");
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr2,
      "GET",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    large_20k
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr2,
      "GET",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b""
    )
    .1,
    b"globex-secret"
  );
  drop(stop2);
  h2.join().unwrap().unwrap();

  assert!(drain_cnt(&obj_cnt.puts) >= 2 && drain_cnt(&obj_cnt.gets) >= 3);
  assert!(drain_cnt(&kv_ops) >= 4);
  assert!(
    !dir.join("obj-core-0").exists(),
    "consumer role must create 0 local drives"
  );
  drop((obj_stop, kv_stop));
  obj_h.join().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "role-compact")]
#[test]
fn if126_role_compact_single_feature_remote_obj_kv_and_readiness_check() {
  use anydb_srv::server::node::spawn_compact_worker;

  let dir = unique_dir("compact");
  let cfg_empty = base_consumer_cfg(&dir, vec![NodeRole::Compact]);
  assert!(
    validate_node_roles(&cfg_empty, CompiledRoleMask::current(), &[]).is_err(),
    "compact without obj_peer_li/kv_peer_li must fail readiness"
  );

  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(Vec::new());
  let mut cfg = base_consumer_cfg(&dir, vec![NodeRole::Compact]);
  cfg.node.obj_peer_li = vec![obj_addr];
  cfg.node.kv_peer_li = vec![kv_addr];
  cfg.node.compact_poll_ms = 50;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  hio::Runtime::new().expect("rt").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("remote obj");
    assert!(obj_hs.is_empty());
    let (kv_opt, kv_hs) = boot_node_kv(&cfg, roles, 9, 0, obj_opt.clone(), &stop)
      .await
      .expect("remote kv");
    let kv_store = kv_opt.expect("remote kv");
    let fence = kv_store.shard_fence(b"if126:compact").expect("fence");
    let mut txn = kv_store.begin(None).await.expect("begin");
    txn
      .put(b"if126:compact".to_vec(), b"ok".to_vec())
      .expect("put");
    let _ = txn.commit(&[fence], None).await.expect("commit");
    assert_eq!(
      kv_store
        .get(b"if126:compact", None, None)
        .await
        .expect("get"),
      Some(b"ok".to_vec())
    );

    let compact_h = spawn_compact_worker(&cfg, roles, 0, obj_opt, &stop)
      .expect("spawn compact")
      .expect("compact handle");
    let mut saw_list = false;
    for _ in 0..40 {
      if obj_cnt.lists.try_recv().is_ok() {
        saw_list = true;
        break;
      }
      hio_exec::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_list, "compact worker must query remote ObjStore");
    stop.trigger();
    let _ = compact_h.await;
    for h in kv_hs {
      let _ = h.await;
    }
  });
  assert!(drain_cnt(&kv_ops) >= 2);
  assert!(
    !dir.join("obj-core-0").exists(),
    "consumer role must create 0 local drives"
  );
  drop((obj_stop, kv_stop));
  obj_h.join().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "dns")]
#[test]
fn if126_dns_single_feature_remote_kv_wire_query_and_readiness_check() {
  use anydb_dns_core::{DnsPlane, RecordReq};
  use anydb_spi_type::TenantId;

  let dir = unique_dir("dns");
  let dns_port = UdpSocket::bind("127.0.0.1:0")
    .unwrap()
    .local_addr()
    .unwrap()
    .port();
  fs::write(
    dir.join("dns.nt"),
    format!(
      "listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\nroot_base: example.test\n"
    ),
  )
  .expect("dns.nt");
  fs::write(
    dir.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\n",
  )
  .expect("dns-verify.nt");

  let mut cfg_no_kv = base_consumer_cfg(&dir, vec![NodeRole::Dns]);
  cfg_no_kv.node.dns_enabled = Some(true);
  assert!(
    run_generic_topology_until_unpinned(cfg_no_kv.clone(), mpmc::null_async().1).is_err(),
    "dns without kv_peer_li must fail readiness"
  );

  let seed_pairs = hio::Runtime::new().expect("rt seed").block_on(async {
    let seed_kv = MemKvStore::new();
    let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
    plane
      .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
      .await
      .expect("root");
    let dns_plane = DnsPlane::new(seed_kv.clone()).expect("dns plane");
    let zone = dns_plane
      .create_zone(TenantId::ROOT, "example.test", false, 1)
      .await
      .expect("zone");
    dns_plane
      .put_record(&RecordReq {
        tenant_id: TenantId::ROOT,
        zone_id: zone.zone_id,
        owner_name: "a.example.test",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[192, 0, 2, 42],
        now_ms: 2,
      })
      .await
      .expect("put A record");
    seed_kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("dump seed")
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect::<Vec<_>>()
  });

  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);
  cfg_no_kv.node.kv_peer_li = vec![kv_addr];
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cfg_no_kv, stop_rx))
    .expect("spawn dns");

  let mut pkt = vec![
    0xAB, 0xCD, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
  ];
  for lbl in ["a", "example", "test"] {
    pkt.push(u8::try_from(lbl.len()).unwrap());
    pkt.extend_from_slice(lbl.as_bytes());
  }
  pkt.extend_from_slice(&[0x00, 0x00, 0x01, 0x00, 0x01]);
  let client = UdpSocket::bind("127.0.0.1:0").expect("udp cli");
  client
    .set_read_timeout(Some(Duration::from_millis(200)))
    .expect("timeout");
  let mut reply = [0_u8; 512];
  let mut got = 0;
  for _ in 0..40 {
    let _ = client.send_to(
      &pkt,
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), dns_port),
    );
    if let Ok((n, _)) = client.recv_from(&mut reply)
      && n >= 16
      && reply[0] == 0xAB
      && reply[1] == 0xCD
    {
      got = n;
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  assert!(got >= 16 && (reply[3] & 0x0F) == 0 && u16::from_be_bytes([reply[6], reply[7]]) >= 1);
  assert!(
    reply[..got].windows(4).any(|w| w == [192, 0, 2, 42]),
    "missing A RDATA in reply"
  );
  assert!(drain_cnt(&kv_ops) >= 1);
  assert!(
    !dir.join("obj-core-0").exists(),
    "dns role must create 0 local drives"
  );
  drop((stop_tx, kv_stop));
  h.join().unwrap().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "mail_send")]
#[test]
fn if126_mail_send_single_feature_remote_kv_obj_smtp_and_readiness_check() {
  use std::io::{BufRead, BufReader, Write};

  use anydb_mail_core::{ACTION_MAILBOX, CreateAccountReq, MailPlane, ROUTE_EXACT, RouteRuleReq};
  use anydb_spi_type::TenantId;

  let dir = unique_dir("mail");
  let smtp_port = free_tcp_port();
  fs::write(
    dir.join("mail.nt"),
    format!("hostname: mx.example.test\nports:\n  - {smtp_port}\n"),
  )
  .expect("mail.nt");

  let mut cfg = base_consumer_cfg(&dir, vec![NodeRole::Mail]);
  cfg.node.mail_enabled = Some(true);
  assert!(
    run_generic_topology_until_unpinned(cfg.clone(), mpmc::null_async().1).is_err(),
    "mail_send without kv_peer_li must fail readiness"
  );

  let (kv_addr_dummy, _, kv_stop_dummy, kv_h_dummy) = spawn_remote_kv_srv(Vec::new());
  cfg.node.kv_peer_li = vec![kv_addr_dummy];
  assert!(
    run_generic_topology_until_unpinned(cfg.clone(), mpmc::null_async().1).is_err(),
    "mail_send without obj_peer_li must fail readiness"
  );
  drop(kv_stop_dummy);
  kv_h_dummy.join().unwrap();

  let seed_pairs = hio::Runtime::new().expect("rt seed").block_on(async {
    let seed_kv = MemKvStore::new();
    let seed_obj = MemObjStore::new();
    let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
    plane
      .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
      .await
      .expect("root");
    let mp = MailPlane::new(seed_kv.clone(), seed_obj).expect("mail plane");
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = mp
      .create_domain(TenantId::ROOT, "example.test", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    mp.verify_domain(TenantId::ROOT, dom.domain_id, 2)
      .await
      .expect("verify");
    let account = mp
      .create_account(&CreateAccountReq {
        tenant_id: TenantId::ROOT,
        domain_id: dom.domain_id,
        local_part: "user",
        password: b"pass",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    mp.create_route_rule(&RouteRuleReq {
      tenant_id: TenantId::ROOT,
      domain_id: dom.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "user",
      action: ACTION_MAILBOX,
      action_target: &account.account_id.to_string(),
      stop_on_match: true,
    })
    .await
    .expect("route rule");
    seed_kv
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("dump seed")
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect::<Vec<_>>()
  });

  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);
  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  cfg.node.kv_peer_li = vec![kv_addr];
  cfg.node.obj_peer_li = vec![obj_addr];
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn mail");

  let smtp_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), smtp_port);
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(s) = TcpStream::connect(smtp_addr) {
      stream = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let s = stream.expect("smtp port bound");
  s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
  let mut w = s.try_clone().unwrap();
  let mut r = BufReader::new(s);
  let mut line = String::new();
  r.read_line(&mut line).unwrap();
  assert!(line.starts_with("220 "), "{line}");
  for cmd in [
    "EHLO client.test\r\n",
    "MAIL FROM:<sender@outside.test>\r\n",
    "RCPT TO:<user@example.test>\r\n",
    "DATA\r\n",
  ] {
    w.write_all(cmd.as_bytes()).unwrap();
    line.clear();
    r.read_line(&mut line).unwrap();
    while line.len() >= 4 && line.as_bytes()[3] == b'-' {
      line.clear();
      r.read_line(&mut line).unwrap();
    }
    assert!(
      line.starts_with("250 ") || line.starts_with("354 "),
      "cmd `{cmd}` -> `{line}`"
    );
  }
  w.write_all(b"From: <sender@outside.test>\r\nTo: <user@example.test>\r\nSubject: if126\r\n\r\nhello remote\r\n.\r\n").unwrap();
  line.clear();
  r.read_line(&mut line).unwrap();
  assert!(line.starts_with("250 "), "DATA end -> `{line}`");
  w.write_all(b"QUIT\r\n").unwrap();

  assert!(
    drain_cnt(&obj_cnt.puts) >= 1,
    "mail_send must store message via remote ObjStore"
  );
  assert!(drain_cnt(&kv_ops) >= 2);
  assert!(
    !dir.join("obj-core-0").exists(),
    "mail_send role must create 0 local drives"
  );
  drop((stop_tx, kv_stop, obj_stop));
  h.join().unwrap().unwrap();
  kv_h.join().unwrap();
  obj_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if153_absent_local_kv_returns_exact_shard_not_held() {
  use anydb_srv::server::kv_adapter::NodeLocalKv;

  let local = NodeLocalKv::default();
  assert!(matches!(local, NodeLocalKv::Absent));
  let target = ShardId(7);
  let prep = KvTxnPrepareReq {
    shard_id: target.0,
    epoch: None,
    txn_id: 1,
    start_ms: 1,
    start_log: 0,
    primary_key: b"k".to_vec(),
    is_primary: true,
    lock_ttl_ms: 1000,
    item_li: Vec::new(),
  };
  hio::Runtime::new().expect("rt").block_on(async {
    assert_eq!(
      local.get(target, None, b"k").await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.put(target, None, b"k".to_vec(), b"v".to_vec()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.delete(target, None, b"k".to_vec()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .scan(
          target,
          None,
          &KvScanReq {
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            reverse: false,
            limit: 1
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local.txn_prepare(target, None, prep.clone()).await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_commit(
          target,
          None,
          KvTxnCommitReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            commit_ms: 2,
            commit_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_abort(
          target,
          None,
          KvTxnAbortReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            primary_key: b"k".to_vec()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_status(
          target,
          None,
          KvTxnStatusReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_unlock(
          target,
          None,
          KvTxnUnlockReq {
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            start_ms: 1,
            start_log: 0,
            decision_kind: 0,
            commit_ms: 0,
            commit_log: 0,
            key_li: Vec::new()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_get(
          target,
          None,
          KvTxnGetReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            key: b"k".to_vec(),
            read_ms: 1,
            read_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_single_commit(target, None, prep, HlcTs::new(2, 0))
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_scan(
          target,
          None,
          KvTxnScanReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            reverse: false,
            limit: 1,
            read_ms: 1,
            read_log: 0
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_lock(
          target,
          None,
          KvTxnLockReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            key_li: Vec::new(),
            primary_key: b"k".to_vec(),
            mode: 1,
            wait: 1,
            lease_ttl_ms: 1000
          },
          None
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_unlock_pess(
          target,
          None,
          KvTxnUnlockPessReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            txn_id: 1,
            key_li: Vec::new()
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .txn_delete_range(
          target,
          None,
          KvTxnDeleteRangeReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            start: Vec::new(),
            end: Vec::new(),
            check_only: true
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
    assert_eq!(
      local
        .poll_cdc(
          target,
          None,
          KvPollCdcReq {
            wire_ver: 1,
            shard_id: target.0,
            epoch: None,
            after_ms: 0,
            after_log: 0,
            after_seq: 0,
            limit: 8,
            include_same_ts: false
          }
        )
        .await,
      Err(KvRpcErr::NotHeld(target))
    );
  });
}
