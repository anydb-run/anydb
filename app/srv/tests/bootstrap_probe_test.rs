#![cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-sql"))]
#![recursion_limit = "256"]

//! Regression tests for `PassiveBootstrapKv` startup probe behavior.

use core::cell::RefCell;
use std::{
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq, KvReaderReleaseReq,
  KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq,
  KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK,
};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  admin_uds::ensure_startup_bootstrap_wait_with,
  kv_adapter::{NodeKvBackend, NodeLocalKv, PassiveBootstrapKv, RemoteKvStore},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use anydb_tenant::{Error as TenantPlanErr, TenantPlane};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

const SHARD_CNT: u32 = 2;

#[derive(Default)]
struct SpyState {
  shards: BTreeMap<ShardId, BTreeMap<Vec<u8>, Vec<u8>>>,
  txn_get_calls: usize,
}

#[derive(Clone, Default)]
struct SpyStore(Rc<RefCell<SpyState>>);

impl SpyStore {
  fn txn_get_calls(&self) -> usize {
    self.0.borrow().txn_get_calls
  }

  fn seed_key(&self, shard: ShardId, key: &[u8], val: &[u8]) {
    self
      .0
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .insert(key.to_vec(), val.to_vec());
  }

  fn read_one(&self, shard: ShardId, key: &[u8]) -> KvTxnGetResp {
    let st = self.0.borrow();
    let found_val = st.shards.get(&shard).and_then(|m| m.get(key).cloned());
    let (found, val, ver_ms) = match found_val {
      Some(bytes) => (true, bytes, 1),
      None => (false, Vec::new(), 0),
    };
    KvTxnGetResp {
      state: TXN_GET_OK,
      found,
      val,
      ver_ms,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    }
  }

  fn read_items(
    &self,
    shard: ShardId,
    keys: &[Vec<u8>],
  ) -> Result<Vec<KvTxnBatchGetItem>, KvRpcErr> {
    let st = self.0.borrow();
    let mut out = Vec::with_capacity(keys.len());
    for (idx, key) in keys.iter().enumerate() {
      let slot = u32::try_from(idx).map_err(|_| KvRpcErr::Internal("idx overflow".into()))?;
      let found_val = st.shards.get(&shard).and_then(|m| m.get(key).cloned());
      let (found, val) = match found_val {
        Some(bytes) => (true, bytes),
        None => (false, Vec::new()),
      };
      out.push(KvTxnBatchGetItem {
        idx: slot,
        found,
        val,
        ver_ms: 1,
        ver_log: 0,
      });
    }
    Ok(out)
  }
}

impl KvLocalStore for SpyStore {
  async fn get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(
      self
        .0
        .borrow()
        .shards
        .get(&shard)
        .and_then(|m| m.get(key).cloned()),
    )
  }

  async fn put(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self
      .0
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .insert(key, val);
    Ok(())
  }

  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let mut st = self.0.borrow_mut();
    let map = st.shards.entry(shard).or_default();
    for item in &req.item_li {
      if item.cond_kind == 1 && map.contains_key(&item.key) {
        return Err(KvRpcErr::AlreadyExists);
      }
    }
    for item in req.item_li {
      if item.op_kind == 1 {
        map.insert(item.key, item.val);
      } else {
        map.remove(&item.key);
      }
    }
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms,
      observed_log: req.start_log,
    })
  }

  async fn txn_commit(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Ok(KvTxnCommitResp {
      commit_ms: req.commit_ms,
      commit_log: req.commit_log,
    })
  }

  async fn txn_abort(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_status(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::KeyNotFound)
  }

  async fn txn_unlock(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.0.borrow_mut().txn_get_calls += 1;
    Ok(self.read_one(shard, &req.key))
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Ok(self.read_one(shard, &req.key))
  }

  async fn txn_scan_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    Ok(KvTxnBatchGetResp {
      item_li: self.read_items(shard, &req.key_li)?,
      lock_li: Vec::new(),
    })
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let _ = self.txn_prepare(shard, epoch, req).await?;
    Ok(KvTxnCommitResp {
      commit_ms: commit_ts.physical_ms,
      commit_log: commit_ts.logical,
    })
  }

  async fn txn_scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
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
    _req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Ok(KvPollCdcResp {
      event_li: Vec::new(),
      next_ms: 0,
      next_log: 0,
      next_seq: 0,
      has_more: false,
      resolved_ms: 0,
      resolved_log: 0,
    })
  }

  async fn reader_register(
    &self,
    shard: ShardId,
    ep: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    let epoch = match req.epoch {
      Some(val) => val,
      None => ep.map_or(1, |e| e.0),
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
    _ep: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    Ok(req.lease)
  }

  async fn reader_release(
    &self,
    _shard: ShardId,
    _ep: Option<Epoch>,
    _req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    _ep: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    Ok(KvTxnBatchGetLeasedResp {
      item_li: self.read_items(shard, &req.key_li)?,
      lock_li: Vec::new(),
    })
  }
}

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-bootstrap-probe-{tag}-{}-{nonce}",
    process::id()
  ));
  // reason: remove any stale directory before opening a fresh disk store
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn active_topo(with_overrides: bool) -> TopoView {
  let mut topo = TopoView::default();
  let ep_set = single_endpoint_set(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19001),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .expect("ep");
  topo
    .join_member(NodeId(2), 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
    .expect("join");
  topo
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .expect("activate");
  if with_overrides {
    let ov = OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    for sid in 0..u64::from(SHARD_CNT) {
      let ver = topo.ver();
      // reason: test setup installs authoritative shard overrides for writer backend
      let _ = topo
        .set_shard_override_at_ver(ShardId(sid), ov, ver)
        .expect("override");
    }
  }
  topo
}

async fn connect_backend(srv_addr: SocketAddr, with_overrides: bool) -> NodeKvBackend {
  let router =
    ClusterRouter::new(NodeId(1), SHARD_CNT, active_topo(with_overrides)).expect("router");
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::Absent,
    Duration::from_secs(2),
    1,
  ));
  let cli_ep: PlainEndpoint<PlatDriver> = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind cli");
  let conn = cli_ep.connect(srv_addr).await.expect("connect");
  // reason: single test peer registration returns previous slot option
  let _ = client.add_peer(NodeId(2), RpcClient::new(conn));
  NodeKvBackend::remote(RemoteKvStore::new(client).expect("remote"))
}

async fn start_spy_server(local: SpyStore) -> (SocketAddr, JoinHandle<()>) {
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind srv");
  let srv_addr = srv_ep.local_addr().expect("srv addr");
  let srv = KvRpcServer::new(srv_ep, local);
  let srv_task = spawn_local(async move {
    // reason: background RPC server runs until test teardown drops handle
    let _ = srv.serve().await;
  });
  (srv_addr, srv_task)
}

#[hio::test]
async fn passive_probe_does_not_cache_negative_and_recovers_on_persisted_shard_object() {
  let dir = unique_dir("no-neg-cache");
  let disk = DiskObjStore::open(DiskCfg::new(dir.join("obj")))
    .await
    .expect("open disk obj");
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);

  let spy = SpyStore::default();
  let (srv_addr, _srv_task) = start_spy_server(spy.clone()).await;

  let admin_backend = connect_backend(srv_addr, true).await;
  let admin_plane = TenantPlane::new(admin_backend).expect("admin plane");
  let _ = Box::pin(admin_plane.bootstrap_root_atomic("root", 1, b"init-secret", EngineMask::ALL))
    .await
    .expect("seed root bootstrap");

  let probe_key = b"probe-boot-key";
  let probe_sid = ClusterRouter::new(NodeId(1), SHARD_CNT, active_topo(false))
    .expect("router")
    .shard_for_key(probe_key)
    .expect("shard");
  spy.seed_key(probe_sid, probe_key, b"ready");
  let calls_before = spy.txn_get_calls();

  let passive_backend = connect_backend(srv_addr, false).await;
  let passive = PassiveBootstrapKv::new(passive_backend, Some(obj_store.clone()));
  let passive_plane = TenantPlane::new(passive.clone()).expect("passive plane");

  assert_eq!(
    passive
      .get_versioned(probe_key, None, None)
      .await
      .expect("probe empty shard 1"),
    None
  );
  assert_eq!(
    passive
      .get_versioned(probe_key, None, None)
      .await
      .expect("probe empty shard 2"),
    None
  );
  assert!(
    !Box::pin(passive_plane.is_bootstrap_completed())
      .await
      .expect("tenant probe empty 1")
  );
  assert!(
    !Box::pin(passive_plane.is_bootstrap_completed())
      .await
      .expect("tenant probe empty 2")
  );
  assert_eq!(spy.txn_get_calls(), calls_before);

  let key_obj = ObjKey::parse(&format!("shard/{}/000001.wal", probe_sid.0)).expect("obj key");
  let _ = obj_store
    .put(&key_obj, b"wal-bytes", PutCond::default())
    .await
    .expect("put shard object");

  let recovered = passive
    .get_versioned(probe_key, None, None)
    .await
    .expect("probe after object appears")
    .expect("value present after object appears");
  assert_eq!(recovered.val, b"ready");
  assert_eq!(spy.txn_get_calls(), calls_before + 1);

  for sid in 0..u64::from(SHARD_CNT) {
    let wal_key = ObjKey::parse(&format!("shard/{sid}/000002.wal")).expect("wal key");
    let _ = obj_store
      .put(&wal_key, b"boot-wal", PutCond::default())
      .await
      .expect("put bootstrap shard object");
  }
  assert!(
    Box::pin(passive_plane.is_bootstrap_completed())
      .await
      .expect("tenant recheck after object appears must succeed")
  );
  assert_eq!(spy.txn_get_calls(), calls_before + 2);

  // reason: test owns temporary object directory
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn passive_probe_propagates_no_active_node_as_unavailable() {
  let dir = unique_dir("no-active-node");
  let disk = DiskObjStore::open(DiskCfg::new(dir.join("obj")))
    .await
    .expect("open disk obj");
  let obj_store = NodeObjStore::Local(LocalDiskObj::new(disk), None);

  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, TopoView::default()).expect("router");
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::Absent,
    Duration::from_secs(2),
    1,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(client).expect("remote"));
  let passive = PassiveBootstrapKv::new(backend, Some(obj_store));

  let err_ver = passive
    .get_versioned(b"probe-boot-key", None, None)
    .await
    .expect_err("NoActiveNode must not succeed as Ok(None)");
  assert!(
    matches!(err_ver, KvErr::Unavailable(_)),
    "expected KvErr::Unavailable, got {err_ver:?}"
  );

  let err_get = passive
    .get(b"probe-boot-key", None, None)
    .await
    .expect_err("get must propagate Unavailable");
  assert!(
    matches!(err_get, KvErr::Unavailable(_)),
    "expected KvErr::Unavailable, got {err_get:?}"
  );

  let plane = TenantPlane::new(passive).expect("plane");
  let err_plane = plane
    .is_bootstrap_completed()
    .await
    .expect_err("TenantPlane must observe Unavailable");
  assert!(
    matches!(err_plane, TenantPlanErr::Kv(KvErr::Unavailable(_))),
    "expected TenantPlanErr::Kv(KvErr::Unavailable), got {err_plane:?}"
  );

  let stop = Shutdown::new();
  let err_wait = ensure_startup_bootstrap_wait_with(&plane, true, Duration::from_millis(80), &stop)
    .await
    .expect_err("multi-node wait must retry Unavailable until budget expires");
  let msg = err_wait.to_string();
  assert!(
    msg.contains("unavailable") || msg.contains("no active node") || msg.contains("timed out"),
    "unexpected wait error: {msg}"
  );

  // reason: test owns temporary object directory
  let _ = fs::remove_dir_all(&dir);
}
