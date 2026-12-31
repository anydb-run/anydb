#![cfg(feature = "role-kv")]
#![recursion_limit = "256"]

use core::cell::{Cell, RefCell};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvCoverageMember, KvLocalStore, KvMemberSafeReportReq, KvMemberSafeReportResp, KvPollCdcReq,
  KvPollCdcResp, KvReaderLease, KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient,
  KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetLeasedReq,
  KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCleanupReq, KvTxnCleanupResp,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnConfirmShardsReq, KvTxnConfirmShardsResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnRegisterShardsReq,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore,
};
use anydb_kv_shard::{CoverageMember, CoverageRoster, HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseSpi, NodeRoleMask,
  ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{
  KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, current_net_core, spawn_local, try_current_driver};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

const SHARD: ShardId = ShardId(0);
const SHARD_CNT: u32 = 1;
const SRV_NODE: NodeId = NodeId(2);
const CLI_NODE: NodeId = NodeId(1);
const KEY_CNT: usize = 128;
const VAL_LEN: usize = 8 * 1024;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-la5-38-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Default)]
struct SharedConsensusLog {
  entries: Vec<CommittedEntry>,
}

struct SharedConsensusDriver {
  node: NodeId,
  log: Rc<RefCell<SharedConsensusLog>>,
  cursor: usize,
  seq: u64,
  fenced: bool,
}

impl SharedConsensusDriver {
  fn new(node: NodeId, log: Rc<RefCell<SharedConsensusLog>>) -> Self {
    Self {
      node,
      log,
      cursor: 0,
      seq: 0,
      fenced: false,
    }
  }
}

impl ConsensusDriver for SharedConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    if self.fenced {
      return Err(DriverErr::Fenced);
    }
    self.seq += 1;
    let key = ValueKey {
      origin: self.node,
      incarnation: 1,
      seq: self.seq,
    };
    let mut log = self.log.borrow_mut();
    let slot = Slot(log.entries.len() as u64);
    log.entries.push(CommittedEntry {
      slot,
      key,
      payload: payload.to_vec(),
    });
    Ok(ProposalTicket { key, slot })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let log = self.log.borrow();
    let mut out = Vec::new();
    while self.cursor < log.entries.len() {
      out.push(ConsensusEvent::Commit(log.entries[self.cursor].clone()));
      self.cursor += 1;
    }
    out
  }

  fn committed_slot(&self) -> Option<Slot> {
    let len = self.log.borrow().entries.len();
    (len > 0).then(|| Slot((len - 1) as u64))
  }

  async fn compact_through(&mut self, _through: Slot, _state_byte: &[u8]) -> DriverResult<()> {
    Ok(())
  }

  fn fence(&mut self) {
    self.fenced = true;
  }

  fn is_fenced(&self) -> bool {
    self.fenced
  }
}

/// Business-value byte and projection totals observed on shard scan replies.
#[derive(Default)]
struct ScanAudit {
  plain_scan_calls: usize,
  leased_scan_calls: usize,
  full_scan_calls: usize,
  resp_val_bytes: usize,
}

impl ScanAudit {
  fn reset(&mut self) {
    *self = Self::default();
  }

  fn record(&mut self, key_only: bool, leased: bool, resp: &KvTxnScanResp) {
    if leased {
      self.leased_scan_calls += 1;
    } else {
      self.plain_scan_calls += 1;
    }
    if !key_only {
      self.full_scan_calls += 1;
    }
    self.resp_val_bytes += resp
      .item_li
      .iter()
      .map(|item| item.val.len())
      .sum::<usize>();
  }
}

#[derive(Clone)]
struct AuditedStore<S> {
  inner: S,
  audit: Rc<RefCell<ScanAudit>>,
}

impl<S: KvLocalStore> KvLocalStore for AuditedStore<S> {
  fn local_commit_floor(&self, shard: ShardId, epoch: Epoch) -> Result<HlcTs, KvRpcErr> {
    self.inner.local_commit_floor(shard, epoch)
  }

  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.inner.get(shard, epoch, key).await
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.put(shard, epoch, key, val).await
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.delete(shard, epoch, key).await
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.inner.scan(shard, epoch, req).await
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.inner.txn_prepare(shard, epoch, req).await
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.inner.txn_commit(shard, epoch, req).await
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_abort(shard, epoch, req).await
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    self.inner.txn_status(shard, epoch, req).await
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock(shard, epoch, req).await
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.inner.txn_get(shard, epoch, req).await
  }

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    self.inner.txn_batch_get(shard, epoch, req).await
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self
      .inner
      .txn_single_commit(shard, epoch, req, commit_ts)
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let key_only = req.key_only;
    let resp = self.inner.txn_scan(shard, epoch, req).await?;
    self.audit.borrow_mut().record(key_only, false, &resp);
    Ok(resp)
  }

  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    self.inner.txn_lock(shard, epoch, req, deadline).await
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock_pess(shard, epoch, req).await
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    self.inner.txn_delete_range(shard, epoch, req).await
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    self.inner.poll_cdc(shard, epoch, req).await
  }

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_register(shard, epoch, req).await
  }

  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_renew(shard, epoch, req).await
  }

  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.reader_release(shard, epoch, req).await
  }

  async fn reader_report_safe(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvMemberSafeReportReq,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    self.inner.reader_report_safe(shard, epoch, req).await
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.inner.txn_get_leased(shard, epoch, req).await
  }

  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let key_only = req.key_only;
    let resp = self.inner.txn_scan_leased(shard, epoch, req).await?;
    self.audit.borrow_mut().record(key_only, true, &resp);
    Ok(resp)
  }

  async fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    self.inner.txn_batch_get_leased(shard, epoch, req).await
  }

  async fn txn_register_shards(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnRegisterShardsReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_register_shards(shard, epoch, req).await
  }

  async fn txn_confirm_shards(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnConfirmShardsReq,
  ) -> Result<KvTxnConfirmShardsResp, KvRpcErr> {
    self.inner.txn_confirm_shards(shard, epoch, req).await
  }

  async fn txn_cleanup_txns(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCleanupReq,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    self.inner.txn_cleanup_txns(shard, epoch, req).await
  }
}

struct TestEnv {
  dir: PathBuf,
  srv_task: Option<JoinHandle<()>>,
}

impl Drop for TestEnv {
  fn drop(&mut self) {
    if let Some(task) = self.srv_task.take() {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

async fn setup(
  tag: &str,
) -> (
  TestEnv,
  NodeKvBackend,
  Rc<RefCell<ScanAudit>>,
  Vec<ShardFence>,
) {
  let dir = next_dir(tag);
  let obj = MemObjStore::new();
  let log = Rc::new(RefCell::new(SharedConsensusLog::default()));
  let driver = try_current_driver().expect("active hio driver");
  let disk = open_region_cache(
    driver,
    RegionCfg::new(dir.join("cache"), 2, 4 * hio_buf::io_align() as u64),
  )
  .await
  .expect("open region cache");
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(SRV_NODE, 60_000, obj, cache, HotCfg::default()).expect("create shard mgr"),
  );
  let mut lease_client =
    ShardLeaseClient::new(Rc::clone(&mgr), SharedConsensusDriver::new(SRV_NODE, log));
  let grant = lease_client.acquire(SHARD).await.expect("acquire shard");
  mgr
    .set_coverage_roster(
      SHARD,
      grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![CoverageMember {
          node_id: CLI_NODE,
          core_id: 0,
          keyspace_id: 0,
        }],
      },
    )
    .await
    .expect("install coverage roster");

  let mut topo = TopoView::default();
  let ep_set = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).expect("ep");
  topo
    .join_member(SRV_NODE, 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
    .expect("join member");
  topo
    .activate_member(SRV_NODE, 1, NodeRoleMask::DATA, DeadlineMs(2))
    .expect("activate member");
  topo
    .set_shard_override_at_ver(
      SHARD,
      OwnerOverride {
        owner: grant.owner,
        epoch: grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )
    .expect("set override");

  let audit = Rc::new(RefCell::new(ScanAudit::default()));
  let store = AuditedStore {
    inner: ShardKvStore::try_new(Rc::clone(&mgr)).expect("create shard kv store"),
    audit: Rc::clone(&audit),
  };
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(10_000),
  )
  .expect("bind server ep");
  let srv_addr = ep.local_addr().expect("server addr");
  let srv = KvRpcServer::new(ep, store);
  let srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let router = ClusterRouter::new(CLI_NODE, SHARD_CNT, topo).expect("router");
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(3),
    2,
  ));
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(10_000),
  )
  .expect("bind client ep");
  let conn = cli_ep.connect(srv_addr).await.expect("connect");
  client.add_peer(SRV_NODE, RpcClient::new(conn));
  let store = RemoteKvStore::new(client)
    .expect("remote store")
    .with_coverage_member(KvCoverageMember {
      node_id: CLI_NODE.0,
      core_id: 0,
      keyspace_id: 0,
    });
  let backend = NodeKvBackend::remote(store);
  let fences = vec![ShardFence::new(SHARD, grant.owner, grant.epoch)];
  let env = TestEnv {
    dir,
    srv_task: Some(srv_task),
  };
  (env, backend, audit, fences)
}

fn put_item(key: Vec<u8>, val_len: usize) -> WriteItem {
  WriteItem {
    key,
    op: WriteOp::Put(vec![b'v'; val_len]),
    cond: WriteCond::None,
  }
}

#[hio::test]
async fn la5_38_remote_lease_delete_range_projects_keys_only() {
  let (_env, backend, audit, fences) = setup("remote-lease").await;
  let keys: Vec<Vec<u8>> = (0..KEY_CNT)
    .map(|i| format!("rk:{i:03}").into_bytes())
    .collect();
  let items: Vec<WriteItem> = keys.into_iter().map(|key| put_item(key, VAL_LEN)).collect();
  let hist_ts = backend
    .write_batch(&fences, &items, None)
    .await
    .expect("seed range");
  audit.borrow_mut().reset();

  let deleted = backend
    .delete_range(&fences, b"rk:", b"rk;", None)
    .await
    .expect("remote delete_range");
  assert_eq!(deleted, u64::try_from(KEY_CNT).expect("key count fits u64"));
  {
    let st = audit.borrow();
    assert!(
      st.leased_scan_calls > 0,
      "remote range delete must page through leased shard scans"
    );
    assert_eq!(st.plain_scan_calls, 0);
    assert_eq!(
      st.full_scan_calls, 0,
      "range delete scans must request the key-only projection"
    );
    assert_eq!(
      st.resp_val_bytes, 0,
      "range delete scan replies carried {} business value bytes",
      st.resp_val_bytes
    );
  }

  audit.borrow_mut().reset();
  assert!(
    backend
      .scan(&KeyRange::forward(b"rk:", b"rk;", 4), None, None)
      .await
      .expect("latest scan")
      .is_empty()
  );
  let hist = backend
    .scan(
      &KeyRange::forward(b"rk:", b"rk;", KEY_CNT + 8),
      Some(hist_ts),
      None,
    )
    .await
    .expect("historical scan");
  assert_eq!(hist.len(), KEY_CNT);
  assert!(hist.iter().all(|pair| pair.val.len() == VAL_LEN));
  assert!(
    audit.borrow().resp_val_bytes > 0,
    "historical value scan must still return business values"
  );
}

#[hio::test]
async fn la5_38_remote_delete_range_keeps_lock_conflict() {
  let (_env, backend, audit, fences) = setup("remote-lock").await;
  let lock_key = b"lk:000".to_vec();
  let items: Vec<WriteItem> = (0..4_u32)
    .map(|i| put_item(format!("lk:{i:03}").into_bytes(), VAL_LEN))
    .collect();
  backend
    .write_batch(&fences, &items, None)
    .await
    .expect("seed locked range");
  let mut txn = backend.begin(None).await.expect("begin");
  txn
    .lock_keys(
      &[lock_key.as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .expect("lock key");
  audit.borrow_mut().reset();

  let err = backend
    .delete_range(&fences, b"lk:", b"lk;", None)
    .await
    .expect_err("locked range must reject delete_range");
  assert_eq!(err, KvErr::KeyLocked);
  assert_eq!(audit.borrow().full_scan_calls, 0);
  assert_eq!(
    backend
      .scan(&KeyRange::forward(b"lk:", b"lk;", 8), None, None)
      .await
      .expect("scan locked range")
      .len(),
    4
  );
  txn.rollback().await.expect("rollback");
}
