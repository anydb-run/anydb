//! Standalone KV/Object RPC services and remote client used by the isolated
//! trimmed-role worker test (`IF123`).

use core::{fmt::Display, pin::pin};
use std::{
  cell::RefCell,
  collections::BTreeMap,
  error::Error,
  io::Error as IoError,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  sync::mpsc::sync_channel,
  thread::{Builder as ThreadBuilder, JoinHandle},
};

use anydb_cluster_topo::single_endpoint_set;
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
  KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp,
  KvTxnPrepareItem, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK,
  TXN_SCAN_OK, TXN_STATUS_COMMITTED, TXN_STATUS_UNKNOWN, map_kv_to_rpc_err,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, VersionedVal, WriteCond};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  DaemonCfg,
  role::ResolvedRoles,
  server::{
    ListenerHandle,
    bootstrap::await_listener_li,
    kv_adapter::NodeKvBackend,
    node::boot_node_obj,
    node_kv::boot_node_kv,
    node_topo::{MemberUpdate, NodePeerRpcHandler, NodeTopoCoord},
    obj_adapter::NodeObjStore,
  },
};
use hio::{Runtime, current_net_core, select, spawn_local};
use hio_chan::{CloseHandle, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcServer;
use hlc_clock::HlcTs;

pub(super) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

pub(super) fn test_err(what: &str, err: impl Display) -> Box<dyn Error> {
  Box::new(IoError::other(format!("{what}: {err}")))
}

pub(super) fn test_ctx<T, E: Display>(res: Result<T, E>, what: &str) -> TestResult<T> {
  res.map_err(|err| test_err(what, err))
}

pub(super) fn join_thread<T>(handle: JoinHandle<T>, what: &str) -> TestResult<T> {
  handle.join().map_err(|_| test_err(what, "thread failed"))
}

fn loopback_zero() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn plain_cfg(id: u8) -> PlainCfg {
  PlainCfg::new(DcidRoute::new(0, id))
}

fn get_resp(val: Option<VersionedVal>) -> KvTxnGetResp {
  match val {
    Some(ver) => {
      let ts = ver.version.get();
      KvTxnGetResp {
        state: TXN_GET_OK,
        found: true,
        val: ver.val,
        ver_ms: ts.physical_ms,
        ver_log: ts.logical,
        lock_txn_id: 0,
        lock_start_ms: 0,
        lock_start_log: 0,
        lock_primary: Vec::new(),
        lock_expire_ms: 0,
      }
    }
    None => KvTxnGetResp {
      state: TXN_GET_OK,
      found: false,
      val: Vec::new(),
      ver_ms: 0,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    },
  }
}

type IntentMap = Rc<RefCell<BTreeMap<u64, Vec<KvTxnPrepareItem>>>>;
type CommitMap = Rc<RefCell<BTreeMap<u64, (u64, u32)>>>;

#[derive(Clone)]
struct LocalKv {
  kv: MemKvStore,
  intents: IntentMap,
  committed: CommitMap,
}

impl LocalKv {
  fn new() -> Self {
    Self {
      kv: MemKvStore::new(),
      intents: Rc::new(RefCell::new(BTreeMap::new())),
      committed: Rc::new(RefCell::new(BTreeMap::new())),
    }
  }

  async fn apply_items(&self, items: &[KvTxnPrepareItem]) -> Result<HlcTs, KvRpcErr> {
    let Some(first) = items.first() else {
      return Ok(HlcTs::new(1, 0));
    };
    let fence = self.kv.shard_fence(&first.key).map_err(map_kv_to_rpc_err)?;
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
    Ok(res.commit_ts)
  }

  async fn read_items(
    &self,
    key_li: &[Vec<u8>],
    read_ms: u64,
    read_log: u32,
  ) -> Result<Vec<KvTxnBatchGetItem>, KvRpcErr> {
    let ts = HlcTs::new(read_ms, read_log);
    let mut out = Vec::with_capacity(key_li.len());
    for (raw_idx, key) in key_li.iter().enumerate() {
      let idx = match u32::try_from(raw_idx) {
        Ok(idx) => idx,
        Err(_) => return Err(KvRpcErr::Internal(Box::from("batch index overflow"))),
      };
      let item = match self
        .kv
        .get_versioned(key, Some(ts), None)
        .await
        .map_err(map_kv_to_rpc_err)?
      {
        Some(ver) => {
          let ver_ts = ver.version.get();
          KvTxnBatchGetItem {
            idx,
            found: true,
            val: ver.val,
            ver_ms: ver_ts.physical_ms,
            ver_log: ver_ts.logical,
          }
        }
        None => KvTxnBatchGetItem {
          idx,
          found: false,
          val: Vec::new(),
          ver_ms: 0,
          ver_log: 0,
        },
      };
      out.push(item);
    }
    Ok(out)
  }

  fn scan_limit(limit: u32) -> Result<usize, KvRpcErr> {
    match usize::try_from(limit) {
      Ok(limit) => Ok(limit),
      Err(_) => Err(KvRpcErr::Internal(Box::from("scan limit overflow"))),
    }
  }
}

impl KvLocalStore for LocalKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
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
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    let range = KeyRange {
      start: req.start.clone(),
      end: req.end.clone(),
      reverse: req.reverse,
      limit: Self::scan_limit(req.limit)?,
    };
    let pairs = self
      .kv
      .scan(&range, None, None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    Ok(
      pairs
        .into_iter()
        .map(|pair| KvScanItem {
          key: pair.key,
          val: pair.val,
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
    let items = match self.intents.borrow_mut().remove(&req.txn_id) {
      Some(items) => items,
      None => Vec::new(),
    };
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
    let (status, commit_ms, commit_log) = match self.committed.borrow().get(&req.txn_id).copied() {
      Some((commit_ms, commit_log)) => (TXN_STATUS_COMMITTED, commit_ms, commit_log),
      None => (TXN_STATUS_UNKNOWN, 0, 0),
    };
    Ok(KvTxnStatusResp {
      status,
      commit_ms,
      commit_log,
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
    let ts = HlcTs::new(req.read_ms, req.read_log);
    let val = self
      .kv
      .get_versioned(&req.key, Some(ts), None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    Ok(get_resp(val))
  }

  async fn txn_batch_get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    let item_li = self
      .read_items(&req.key_li, req.read_ms, req.read_log)
      .await?;
    Ok(KvTxnBatchGetResp {
      item_li,
      lock_li: Vec::new(),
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
    let range = KeyRange {
      start: req.start,
      end: req.end,
      reverse: req.reverse,
      limit: Self::scan_limit(req.limit)?,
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
        .map(|pair| KvScanItem {
          key: pair.key,
          val: pair.val,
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

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch_opt: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    let epoch = match req.epoch.or_else(|| epoch_opt.map(|epoch| epoch.0)) {
      Some(epoch) => epoch,
      None => 1,
    };
    Ok(KvReaderLease {
      shard_id: shard.0,
      epoch,
      coverage_ver: 1,
      reader_id: req.reader_id,
      token: 1,
      member: req.member,
      read_ms: req.read_ms,
      read_log: req.read_log,
      expire_ms: u64::MAX / 2,
    })
  }

  async fn reader_renew(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    Ok(req.lease)
  }

  async fn reader_release(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let (epoch, read_ms, read_log) = (req.lease.epoch, req.lease.read_ms, req.lease.read_log);
    self
      .txn_get(
        shard,
        Some(Epoch::new(epoch)),
        KvTxnGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: shard.0,
          epoch: Some(epoch),
          key: req.key,
          read_ms,
          read_log,
        },
      )
      .await
  }

  async fn txn_batch_get_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    let (read_ms, read_log) = (req.lease.read_ms, req.lease.read_log);
    let item_li = self.read_items(&req.key_li, read_ms, read_log).await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li,
      lock_li: Vec::new(),
    })
  }

  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let (epoch, read_ms, read_log) = (req.lease.epoch, req.lease.read_ms, req.lease.read_log);
    self
      .txn_scan(
        shard,
        Some(Epoch::new(epoch)),
        KvTxnScanReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: shard.0,
          epoch: Some(epoch),
          start: req.start,
          end: req.end,
          reverse: req.reverse,
          key_only: req.key_only,
          limit: req.limit,
          read_ms,
          read_log,
        },
      )
      .await
  }
}

pub(super) type ServiceHandle = (
  SocketAddr,
  CloseHandle<mpmc::Null>,
  JoinHandle<Result<(), String>>,
);

pub(super) fn spawn_kv_service() -> TestResult<ServiceHandle> {
  let (ready_tx, ready_rx) = sync_channel::<Result<SocketAddr, String>>(1);
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("if123-kv-srv"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let ep = PlainEndpoint::bind(current_net_core(), loopback_zero(), plain_cfg(0x11))
          .map_err(|err| err.to_string())?;
        let addr = ep.local_addr().map_err(|err| err.to_string())?;
        let stop = Shutdown::new();
        let topo = NodeTopoCoord::new(1);
        let _actor = topo.spawn_actor(&stop).map_err(|err| err.to_string())?;
        topo.set_shard_count(1).await;
        let endpoint_li = single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)
          .map_err(|err| err.to_string())?;
        topo
          .upsert_member(MemberUpdate {
            id: NodeId(1),
            incarnation: 1,
            locality: Locality::default(),
            endpoint_li,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          })
          .await;
        topo
          .upsert_shard_grant(ShardId(0), NodeId(1), Epoch::new(1))
          .await;
        let handler = NodePeerRpcHandler::new(KvRpcHandler::new(LocalKv::new()), topo, None);
        let srv = RpcServer::new(ep);
        let stop_bg = stop.clone();
        spawn_local(async move {
          let _ = stop_rx.recv().await;
          stop_bg.trigger();
        });
        let _ = ready_tx.send(Ok(addr));
        let mut serve = pin!(srv.serve(handler));
        let _ = select(stop.wait(), &mut serve).await;
        Ok::<(), String>(())
      }))
    })
    .map_err(|err| test_err("spawn kv service", err))?;
  let addr = match ready_rx.recv() {
    Ok(Ok(addr)) => addr,
    Ok(Err(err)) => {
      let _ = handle.join();
      return Err(test_err("kv service", err));
    }
    Err(err) => {
      let _ = handle.join();
      return Err(test_err("kv service ready", err));
    }
  };
  Ok((addr, stop_tx, handle))
}

pub(super) fn spawn_obj_service() -> TestResult<ServiceHandle> {
  let (ready_tx, ready_rx) = sync_channel::<Result<SocketAddr, String>>(1);
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .name(String::from("if123-obj-srv"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(Box::pin(async move {
        let ep = PlainEndpoint::bind(current_net_core(), loopback_zero(), plain_cfg(0x22))
          .map_err(|err| err.to_string())?;
        let addr = ep.local_addr().map_err(|err| err.to_string())?;
        let stop = Shutdown::new();
        let srv = ObjRpcServer::new(ep, MemObjStore::new());
        let stop_bg = stop.clone();
        spawn_local(async move {
          let _ = stop_rx.recv().await;
          stop_bg.trigger();
        });
        let _ = ready_tx.send(Ok(addr));
        let mut serve = pin!(srv.serve());
        let _ = select(stop.wait(), &mut serve).await;
        Ok::<(), String>(())
      }))
    })
    .map_err(|err| test_err("spawn obj service", err))?;
  let addr = match ready_rx.recv() {
    Ok(Ok(addr)) => addr,
    Ok(Err(err)) => {
      let _ = handle.join();
      return Err(test_err("obj service", err));
    }
    Err(err) => {
      let _ = handle.join();
      return Err(test_err("obj service ready", err));
    }
  };
  Ok((addr, stop_tx, handle))
}

pub(super) struct Client {
  pub(super) rt: Runtime,
  stop: Shutdown,
  handle_li: Vec<ListenerHandle>,
}

impl Client {
  pub(super) fn new(label: &str) -> TestResult<Self> {
    let rt = Runtime::new().map_err(|err| test_err(label, err))?;
    Ok(Self {
      rt,
      stop: Shutdown::new(),
      handle_li: Vec::new(),
    })
  }

  pub(super) fn obj(&mut self, cfg: &DaemonCfg, roles: ResolvedRoles) -> TestResult<NodeObjStore> {
    let (obj, obj_li) = test_ctx(
      self
        .rt
        .block_on(Box::pin(boot_node_obj(cfg, roles, 0, &self.stop))),
      "obj",
    )?;
    self.handle_li.extend(obj_li);
    let Some(obj) = obj else {
      return Err(test_err("obj store", "missing object store"));
    };
    Ok(obj)
  }

  pub(super) fn kv(
    &mut self,
    cfg: &DaemonCfg,
    roles: ResolvedRoles,
    node_id: u32,
    obj: Option<NodeObjStore>,
  ) -> TestResult<NodeKvBackend> {
    let (kv, kv_li) = test_ctx(
      self.rt.block_on(Box::pin(boot_node_kv(
        cfg, roles, node_id, 0, obj, &self.stop,
      ))),
      "kv",
    )?;
    self.handle_li.extend(kv_li);
    let Some(kv) = kv else {
      return Err(test_err("kv store", "missing kv backend"));
    };
    Ok(kv)
  }

  pub(super) fn drain<T>(self, stores: T) -> TestResult {
    let Self {
      rt,
      stop,
      handle_li,
    } = self;
    let result = rt.block_on(Box::pin(async move {
      stop.trigger();
      let result = await_listener_li(&stop, handle_li).await;
      drop(stores);
      result
    }));
    test_ctx(result, "client listener shutdown")?;
    Ok(())
  }
}
