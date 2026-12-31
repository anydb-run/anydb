#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
use core::future::Future;
use core::{cell::Cell, pin::pin};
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
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::node_topo::{MemberUpdate, NodePeerRpcHandler, NodeTopoCoord},
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, select, spawn_local};
use hio_chan::{CloseHandle, MRx, MTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcServer;
use hlc_clock::HlcTs;
#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
use {
  anydb_mock_obj::MemObjStore,
  anydb_obj_server::ObjRpcServer,
  anydb_spi_obj::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
    ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
  },
};

thread_local! {
  static IF126_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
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

pub(super) fn free_tcp_port() -> u16 {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr").port()
}

fn plain_cfg(id: u8) -> PlainCfg {
  PlainCfg::new(DcidRoute {
    gen_id: id,
    core_id: 0,
  })
}

pub(super) fn base_consumer_cfg(conf_dir: &Path, roles: Vec<NodeRole>) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = conf_dir.to_path_buf();
  cfg.engine.shared.data_dir = None;
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(9);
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
pub(super) type KvSeedPairs = Vec<(Vec<u8>, Vec<u8>)>;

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

pub(super) fn drain_cnt(rx: &MRx<mpmc::Ring<()>>) -> usize {
  let mut cnt = 0;
  while rx.try_recv().is_ok() {
    cnt += 1;
  }
  cnt
}

pub(super) type KvSrvGuard = (
  SocketAddr,
  MRx<mpmc::Ring<()>>,
  CloseHandle<mpmc::Null>,
  JoinHandle<()>,
);

pub(super) fn spawn_remote_kv_srv(seed_pairs: KvSeedPairs) -> KvSrvGuard {
  let addr = free_udp_addr();
  let (ops_tx, ops_rx) = mpmc::bounded_block(512);
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (ready_tx, ready_rx) = mpmc::bounded_block::<()>(1);
  let handle = ThreadBuilder::new()
    .name(String::from("if126-kv-srv"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      Runtime::new()
        .expect("rt kv")
        .block_on(Box::pin(async move {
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
              endpoint_li: single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)
                .expect("ep"),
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
          let mut serve = pin!(srv.serve(handler));
          let _ = select(stop.wait(), &mut serve).await;
        }));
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
pub(super) struct ObjRx {
  #[cfg(any(feature = "role-s3", feature = "mail_send"))]
  pub(super) puts: MRx<mpmc::Ring<()>>,
  #[cfg(feature = "role-s3")]
  pub(super) gets: MRx<mpmc::Ring<()>>,
  #[cfg(feature = "role-compact")]
  pub(super) lists: MRx<mpmc::Ring<()>>,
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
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
  type PinnedFile = UnsupportedPinned;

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
pub(super) type ObjSrvGuard = (SocketAddr, ObjRx, CloseHandle<mpmc::Null>, JoinHandle<()>);

#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
pub(super) fn spawn_remote_obj_srv() -> ObjSrvGuard {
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
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      Runtime::new()
        .expect("rt obj")
        .block_on(Box::pin(async move {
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
          let mut serve = pin!(srv.serve());
          let _ = select(stop.wait(), &mut serve).await;
        }));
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
