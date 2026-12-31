#[cfg(any(feature = "role-s3", feature = "role-compact", feature = "mail_send"))]
use core::future::Future;
use core::{cell::Cell, iter::from_fn, pin::pin};
use std::{
  cell::RefCell,
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_topo::single_endpoint_set;
use anydb_kv_rpc::{
  KvLocalStore, KvMemberSafeReportReq, KvMemberSafeReportResp, KvPollCdcReq, KvPollCdcResp,
  KvReaderLease, KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcErr, KvRpcHandler,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq,
  KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK, TXN_STATUS_COMMITTED,
  TXN_STATUS_UNKNOWN, map_kv_to_rpc_err, validate_batch_get_len,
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

type Sh = ShardId;
type Ep = Option<Epoch>;
type R<T> = Result<T, KvRpcErr>;
pub(super) type KvSeedPairs = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone)]
struct TestLocalKv {
  kv: MemKvStore,
  intents: Rc<RefCell<BTreeMap<u64, Vec<KvTxnPrepareItem>>>>,
  committed: Rc<RefCell<BTreeMap<u64, (u64, u32)>>>,
  leases: Rc<RefCell<(u64, BTreeMap<u64, KvReaderLease>)>>,
  started_at: Instant,
  ops: MTx<mpmc::Ring<()>>,
}

impl TestLocalKv {
  fn new(kv: MemKvStore, ops: MTx<mpmc::Ring<()>>) -> Self {
    Self {
      kv,
      intents: Rc::new(RefCell::new(BTreeMap::new())),
      committed: Rc::new(RefCell::new(BTreeMap::new())),
      leases: Rc::new(RefCell::new((0, BTreeMap::new()))),
      started_at: Instant::now(),
      ops,
    }
  }

  fn bump_ops(&self) {
    let _ = self.ops.try_send(());
  }

  fn now_ms(&self) -> u64 {
    u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  fn touch_lease(
    &self,
    shard: Sh,
    epoch: Ep,
    lease: &KvReaderLease,
    renew_ttl: Option<u64>,
    release: bool,
  ) -> R<KvReaderLease> {
    if lease.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if let Some(ep) = epoch
      && ep.0 != lease.epoch
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: ep,
        hint_owner: None,
      });
    }
    let now_ms = self.now_ms();
    let mut book = self.leases.borrow_mut();
    let Some(active) = book.1.get_mut(&lease.token) else {
      return Err(KvRpcErr::SnapshotTooOld);
    };
    let mut expected = *lease;
    expected.expire_ms = active.expire_ms;
    if *active != expected || active.expire_ms <= now_ms {
      if active.expire_ms <= now_ms {
        book.1.remove(&lease.token);
      }
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if let Some(ttl_ms) = renew_ttl {
      active.expire_ms = now_ms.saturating_add(ttl_ms);
    }
    let out = *active;
    if release {
      book.1.remove(&lease.token);
    }
    Ok(out)
  }

  async fn txn_get_at(&self, key: &[u8], read_ms: u64, read_log: u32) -> R<KvTxnGetResp> {
    self.bump_ops();
    let (found, val, ver_ms, ver_log) = match self
      .kv
      .get_versioned(key, Some(HlcTs::new(read_ms, read_log)), None)
      .await
      .map_err(map_kv_to_rpc_err)?
    {
      Some(v) => (
        true,
        v.val,
        v.version.get().physical_ms,
        v.version.get().logical,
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

  async fn txn_batch_get_at(
    &self,
    key_li: &[Vec<u8>],
    read_ms: u64,
    read_log: u32,
  ) -> R<Vec<KvTxnBatchGetItem>> {
    validate_batch_get_len(key_li.len())?;
    let mut item_li = Vec::with_capacity(key_li.len());
    for (idx, key) in key_li.iter().enumerate() {
      let r = self.txn_get_at(key, read_ms, read_log).await?;
      item_li.push(KvTxnBatchGetItem {
        idx: u32::try_from(idx).unwrap_or(u32::MAX),
        found: r.found,
        val: r.val,
        ver_ms: r.ver_ms,
        ver_log: r.ver_log,
      });
    }
    Ok(item_li)
  }

  async fn write_one(&self, key: Vec<u8>, val: Option<Vec<u8>>) -> R<()> {
    let fence = self.kv.shard_fence(&key).map_err(map_kv_to_rpc_err)?;
    let mut txn = self.kv.begin(None).await.map_err(map_kv_to_rpc_err)?;
    match val {
      Some(v) => txn.put(key, v),
      None => txn.delete(key),
    }
    .map_err(map_kv_to_rpc_err)?;
    let _ = txn
      .commit(&[fence], None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    self.bump_ops();
    Ok(())
  }

  async fn scan_raw(
    &self,
    bounds: (&[u8], &[u8], bool, bool, u32),
    ts: Option<HlcTs>,
  ) -> R<(Vec<KvScanItem>, bool)> {
    let (start, end, reverse, key_only, limit) = bounds;
    self.bump_ops();
    let max_items = usize::try_from(limit).unwrap_or(256);
    let range = KeyRange {
      start: start.to_vec(),
      end: end.to_vec(),
      reverse,
      limit: if max_items == 0 {
        0
      } else {
        max_items.saturating_add(1)
      },
    };
    let mut pairs = self
      .kv
      .scan(&range, ts, None)
      .await
      .map_err(map_kv_to_rpc_err)?;
    let has_more = pairs.len() > max_items;
    if has_more {
      pairs.truncate(max_items);
    }
    let item_li = pairs
      .into_iter()
      .map(|p| KvScanItem {
        key: p.key,
        val: if key_only { Vec::new() } else { p.val },
      })
      .collect();
    Ok((item_li, has_more))
  }

  async fn txn_scan_at(
    &self,
    bounds: (&[u8], &[u8], bool, bool, u32),
    read_ms: u64,
    read_log: u32,
  ) -> R<KvTxnScanResp> {
    let (item_li, has_more) = self
      .scan_raw(bounds, Some(HlcTs::new(read_ms, read_log)))
      .await?;
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li,
      has_more,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn apply_items(&self, items: &[KvTxnPrepareItem]) -> R<HlcTs> {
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
  async fn get(&self, _s: Sh, _e: Ep, key: &[u8]) -> R<Option<Vec<u8>>> {
    self.bump_ops();
    self
      .kv
      .get(key, None, None)
      .await
      .map_err(map_kv_to_rpc_err)
  }
  async fn put(&self, _s: Sh, _e: Ep, key: Vec<u8>, val: Vec<u8>) -> R<()> {
    self.write_one(key, Some(val)).await
  }
  async fn delete(&self, _s: Sh, _e: Ep, key: Vec<u8>) -> R<()> {
    self.write_one(key, None).await
  }
  async fn scan(&self, _s: Sh, _e: Ep, req: &KvScanReq) -> R<Vec<KvScanItem>> {
    self
      .scan_raw((&req.start, &req.end, req.reverse, false, req.limit), None)
      .await
      .map(|(li, _)| li)
  }
  async fn txn_prepare(&self, _s: Sh, _e: Ep, req: KvTxnPrepareReq) -> R<KvTxnPrepareResp> {
    self.intents.borrow_mut().insert(req.txn_id, req.item_li);
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms.saturating_add(1),
      observed_log: 0,
    })
  }
  async fn txn_commit(&self, _s: Sh, _e: Ep, req: KvTxnCommitReq) -> R<KvTxnCommitResp> {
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
  async fn txn_abort(&self, _s: Sh, _e: Ep, req: KvTxnAbortReq) -> R<()> {
    self.intents.borrow_mut().remove(&req.txn_id);
    Ok(())
  }
  async fn txn_status(&self, _s: Sh, _e: Ep, req: KvTxnStatusReq) -> R<KvTxnStatusResp> {
    let (status, commit_ms, commit_log) = self
      .committed
      .borrow()
      .get(&req.txn_id)
      .map_or((TXN_STATUS_UNKNOWN, 0, 0), |&(ms, log)| {
        (TXN_STATUS_COMMITTED, ms, log)
      });
    Ok(KvTxnStatusResp {
      status,
      commit_ms,
      commit_log,
      expire_ms: 0,
      hlc_now_ms: 0,
      primary_key: Vec::new(),
    })
  }
  async fn txn_unlock(&self, _s: Sh, _e: Ep, req: KvTxnUnlockReq) -> R<()> {
    self.intents.borrow_mut().remove(&req.txn_id);
    Ok(())
  }
  async fn txn_get(&self, _s: Sh, _e: Ep, req: KvTxnGetReq) -> R<KvTxnGetResp> {
    self.txn_get_at(&req.key, req.read_ms, req.read_log).await
  }
  async fn txn_batch_get(&self, _s: Sh, _e: Ep, req: KvTxnBatchGetReq) -> R<KvTxnBatchGetResp> {
    let item_li = self
      .txn_batch_get_at(&req.key_li, req.read_ms, req.read_log)
      .await?;
    Ok(KvTxnBatchGetResp {
      item_li,
      lock_li: Vec::new(),
    })
  }
  async fn txn_single_commit(
    &self,
    _s: Sh,
    _e: Ep,
    req: KvTxnPrepareReq,
    _commit_ts: HlcTs,
  ) -> R<KvTxnCommitResp> {
    let ts = self.apply_items(&req.item_li).await?;
    Ok(KvTxnCommitResp {
      commit_ms: ts.physical_ms,
      commit_log: ts.logical,
    })
  }
  async fn txn_scan(&self, _s: Sh, _e: Ep, req: KvTxnScanReq) -> R<KvTxnScanResp> {
    self
      .txn_scan_at(
        (&req.start, &req.end, req.reverse, req.key_only, req.limit),
        req.read_ms,
        req.read_log,
      )
      .await
  }
  async fn txn_lock(
    &self,
    _s: Sh,
    _e: Ep,
    _req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> R<KvTxnLockResp> {
    Ok(KvTxnLockResp {
      lock_ms: 1,
      lock_log: 0,
    })
  }
  async fn txn_unlock_pess(&self, _s: Sh, _e: Ep, _req: KvTxnUnlockPessReq) -> R<()> {
    Ok(())
  }
  async fn txn_delete_range(
    &self,
    _s: Sh,
    _e: Ep,
    req: KvTxnDeleteRangeReq,
  ) -> R<KvTxnDeleteRangeResp> {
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
  async fn poll_cdc(&self, _s: Sh, _e: Ep, req: KvPollCdcReq) -> R<KvPollCdcResp> {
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
  async fn reader_register(&self, shard: Sh, epoch: Ep, req: KvReaderRegReq) -> R<KvReaderLease> {
    if req.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if req.reader_id == 0 || req.ttl_ms == 0 || (req.read_ms, req.read_log) == (u64::MAX, u32::MAX)
    {
      return Err(KvRpcErr::Internal(
        "invalid reader registration parameters".into(),
      ));
    }
    let now_ms = self.now_ms();
    let mut book = self.leases.borrow_mut();
    book.1.retain(|_, lease| lease.expire_ms > now_ms);
    book.0 = book.0.saturating_add(1).max(1);
    let lease = KvReaderLease {
      shard_id: shard.0,
      epoch: req.epoch.or_else(|| epoch.map(|e| e.0)).unwrap_or(1),
      coverage_ver: 1,
      reader_id: req.reader_id,
      token: book.0,
      member: req.member,
      read_ms: req.read_ms,
      read_log: req.read_log,
      expire_ms: now_ms.saturating_add(req.ttl_ms),
    };
    book.1.insert(lease.token, lease);
    Ok(lease)
  }
  async fn reader_renew(&self, shard: Sh, epoch: Ep, req: KvReaderRenewReq) -> R<KvReaderLease> {
    if req.ttl_ms == 0 {
      return Err(KvRpcErr::Internal("invalid reader renew ttl".into()));
    }
    self.touch_lease(shard, epoch, &req.lease, Some(req.ttl_ms), false)
  }
  async fn reader_release(&self, shard: Sh, epoch: Ep, req: KvReaderReleaseReq) -> R<()> {
    self.touch_lease(shard, epoch, &req.lease, None, true)?;
    Ok(())
  }
  async fn reader_report_safe(
    &self,
    shard: Sh,
    _epoch: Ep,
    req: KvMemberSafeReportReq,
  ) -> R<KvMemberSafeReportResp> {
    if req.shard_id != shard.0 {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    Ok(KvMemberSafeReportResp {
      accepted: true,
      coverage_ver: req.coverage_ver.max(1),
    })
  }
  async fn txn_get_leased(&self, s: Sh, e: Ep, req: KvTxnGetLeasedReq) -> R<KvTxnGetResp> {
    self.touch_lease(s, e, &req.lease, None, false)?;
    self
      .txn_get_at(&req.key, req.lease.read_ms, req.lease.read_log)
      .await
  }
  async fn txn_batch_get_leased(
    &self,
    s: Sh,
    e: Ep,
    req: KvTxnBatchGetLeasedReq,
  ) -> R<KvTxnBatchGetLeasedResp> {
    self.touch_lease(s, e, &req.lease, None, false)?;
    let item_li = self
      .txn_batch_get_at(&req.key_li, req.lease.read_ms, req.lease.read_log)
      .await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li,
      lock_li: Vec::new(),
    })
  }
  async fn txn_scan_leased(&self, s: Sh, e: Ep, req: KvTxnScanLeasedReq) -> R<KvTxnScanResp> {
    self.touch_lease(s, e, &req.lease, None, false)?;
    self
      .txn_scan_at(
        (&req.start, &req.end, req.reverse, req.key_only, req.limit),
        req.lease.read_ms,
        req.lease.read_log,
      )
      .await
  }
}

pub(super) fn drain_cnt(rx: &MRx<mpmc::Ring<()>>) -> usize {
  from_fn(|| rx.try_recv().ok()).count()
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
  let (puts, _puts_rx) = mpmc::bounded_block(256);
  let (gets, _gets_rx) = mpmc::bounded_block(256);
  let (lists, _lists_rx) = mpmc::bounded_block(256);
  let cnt = ObjTx { puts, gets, lists };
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
          let srv = ObjRpcServer::new(
            ep,
            CountingMemObj {
              inner: MemObjStore::new(),
              cnt,
            },
          );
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
