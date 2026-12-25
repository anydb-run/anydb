use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvCdcEvent, KvLocalStore, KvPollCdcReq, KvPollCdcResp,
  KvRpcClient, KvRpcErr, KvRpcHandler, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  LOCK_MODE_EXCLUSIVE, LOCK_WAIT_NO_WAIT, M_TXN_COMMIT, M_TXN_DELETE_RANGE, SVC_KV,
  TXN_DECISION_ABORTED, TXN_DECISION_COMMITTED, TXN_GET_LOCKED, TXN_GET_OK, TXN_SCAN_LOCKED,
  TXN_SCAN_OK, TXN_STATUS_ABORTED, TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN,
  TxnCommitCtx, map_kv_to_rpc_err, map_rpc_to_kv_err, merge_write_cond,
};
use anydb_kv_txn::{
  CdcPollErr, IntentReadAction, PrepareReq, TxnDecision, TxnStatus, check_intent_for_read,
  decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_mvcc_val_with_source, encode_user_end,
  encode_user_prefix, is_meta_key, participant_abort, participant_commit, participant_prepare,
  participant_status, participant_unlock, poll_shard_cdc_raw, scan_intents_in_range,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyRange, KeyVersion, KvErr, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, ERR_DEADLINE_EXCEEDED, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer,
  decode_msg, send_err,
};
use hlc_clock::{HlcClock, HlcTs};

mod support;
use support::MockWallClock;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type MemMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;
type RedirectSlot = Rc<RefCell<Option<(ShardId, Epoch, NodeId)>>>;

#[derive(Clone)]
struct MockKv {
  data: MemMap,
  redirect_once: RedirectSlot,
}

impl MockKv {
  fn new() -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      redirect_once: Rc::new(RefCell::new(None)),
    }
  }
}

impl KvLocalStore for MockKv {
  async fn get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    if let Some((s, expected, hint)) = self.redirect_once.borrow_mut().take()
      && s == shard
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner: Some(hint),
      });
    }
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().insert(key, val);
    Ok(())
  }

  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().remove(&key);
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    let map = self.data.borrow();
    let mut out: Vec<KvScanItem> = map
      .iter()
      .filter(|(k, _)| {
        k.as_slice() >= req.start.as_slice()
          && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
      })
      .map(|(k, v)| KvScanItem {
        key: k.clone(),
        val: v.clone(),
      })
      .collect();
    if req.reverse {
      out.reverse();
    }
    out.truncate(req.limit as usize);
    Ok(out)
  }

  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

#[hio::test]
async fn local_short_circuit_remote_forward_and_stale_epoch_retry() {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }

  let router = ClusterRouter::new(NodeId(1), 16, topo.clone()).unwrap();
  let local_kv = MockKv::new();
  let node2_kv = MockKv::new();
  let node3_kv = MockKv::new();

  // Start node 2 and node 3 RPC servers over plaintext QUIC.
  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, node2_kv.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep3 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr3 = ep3.local_addr().unwrap();
  let srv3 = KvRpcServer::new(ep3, node3_kv.clone());
  let _t3 = spawn_local(async move {
    let _ = srv3.serve().await;
  });

  let ep_c = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let rpc2 = RpcClient::new(ep_c.connect(addr2).await.unwrap());
  let rpc3 = RpcClient::new(ep_c.connect(addr3).await.unwrap());

  let client: KvRpcClient<PlatDriver, MockKv> =
    KvRpcClient::new(router.clone(), local_kv, Duration::from_secs(2), 2);
  client.add_peer(NodeId(2), rpc2);
  client.add_peer(NodeId(3), rpc3);

  // Pick a key owned by node 1 (local short-circuit).
  let mut local_key = b"local:0".to_vec();
  for i in 0..100 {
    let cand = format!("local:{i}").into_bytes();
    if router.route(&cand, DeadlineMs(100)).unwrap().owner == NodeId(1) {
      local_key = cand;
      break;
    }
  }
  client
    .put(local_key.clone(), b"fast".to_vec(), 100)
    .await
    .unwrap();
  assert_eq!(
    client.get(&local_key, 100).await.unwrap(),
    Some(b"fast".to_vec())
  );
  assert_eq!(client.local_hit_cnt(), 2);
  assert_eq!(client.remote_rpc_cnt(), 0);

  // Force prefix override to node 2 -> remote RPC round-trip.
  let rem_shard = router.shard_for_key(b"rem:a").unwrap();
  let v = topo.ver();
  let d_n2 = topo
    .set_prefix_override_at_ver(
      b"rem:".to_vec(),
      rem_shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  client.apply_delta(&d_n2).unwrap();
  client
    .put(b"rem:a".to_vec(), b"1".to_vec(), 100)
    .await
    .unwrap();
  client
    .put(b"rem:b".to_vec(), b"2".to_vec(), 100)
    .await
    .unwrap();
  assert_eq!(
    client.get(b"rem:a", 100).await.unwrap(),
    Some(b"1".to_vec())
  );
  let rows = client
    .scan(b"rem:", b"rem:~", false, 10, 100)
    .await
    .unwrap();
  assert_eq!(rows.len(), 2);
  assert!(client.remote_rpc_cnt() >= 4);

  // Simulate failover: node 2 responds StaleEpoch hinting node 3 -> client retries transparently.
  node3_kv
    .data
    .borrow_mut()
    .insert(b"rem:a".to_vec(), b"from-n3".to_vec());
  *node2_kv.redirect_once.borrow_mut() = Some((rem_shard, Epoch(50), NodeId(3)));
  let d_clear = topo
    .clear_prefix_override(b"rem:".to_vec(), topo.ver())
    .unwrap();
  let v = topo.ver();
  let d_shard2 = topo
    .set_shard_override_at_ver(
      rem_shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(2),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  client.apply_delta(&d_clear).unwrap();
  client.apply_delta(&d_shard2).unwrap();

  let got = client.get(b"rem:a", 100).await.unwrap();
  assert_eq!(got, Some(b"from-n3".to_vec()));
}

#[hio::test]
async fn local_and_remote_carry_same_epoch_and_reject_stale_commit() {
  #[derive(Clone)]
  struct FencedMockKv {
    data: MemMap,
    live_epoch: RedirectSlot,
  }

  impl FencedMockKv {
    fn new(shard: ShardId, epoch: Epoch, owner: NodeId) -> Self {
      Self {
        data: Rc::new(RefCell::new(BTreeMap::new())),
        live_epoch: Rc::new(RefCell::new(Some((shard, epoch, owner)))),
      }
    }
  }

  impl KvLocalStore for FencedMockKv {
    async fn get(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      key: &[u8],
    ) -> Result<Option<Vec<u8>>, KvRpcErr> {
      if let Some((s, expected, owner)) = *self.live_epoch.borrow()
        && s == shard
        && epoch != Some(expected)
      {
        return Err(KvRpcErr::StaleEpoch {
          shard,
          expected,
          hint_owner: Some(owner),
        });
      }
      Ok(self.data.borrow().get(key).cloned())
    }

    async fn put(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      key: Vec<u8>,
      val: Vec<u8>,
    ) -> Result<(), KvRpcErr> {
      if let Some((s, expected, owner)) = *self.live_epoch.borrow()
        && s == shard
        && epoch != Some(expected)
      {
        return Err(KvRpcErr::StaleEpoch {
          shard,
          expected,
          hint_owner: Some(owner),
        });
      }
      self.data.borrow_mut().insert(key, val);
      Ok(())
    }

    async fn delete(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      key: Vec<u8>,
    ) -> Result<(), KvRpcErr> {
      if let Some((s, expected, owner)) = *self.live_epoch.borrow()
        && s == shard
        && epoch != Some(expected)
      {
        return Err(KvRpcErr::StaleEpoch {
          shard,
          expected,
          hint_owner: Some(owner),
        });
      }
      self.data.borrow_mut().remove(&key);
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
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnPrepareReq,
    ) -> Result<KvTxnPrepareResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_commit(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnCommitReq,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_abort(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnAbortReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_status(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnStatusReq,
    ) -> Result<KvTxnStatusResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnUnlockReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_get(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnGetReq,
    ) -> Result<KvTxnGetResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_single_commit(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnPrepareReq,
      _ts: HlcTs,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_scan(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnScanReq,
    ) -> Result<KvTxnScanResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_lock(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnLockReq,
      _d: Option<DeadlineMs>,
    ) -> Result<KvTxnLockResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_unlock_pess(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnUnlockPessReq,
    ) -> Result<(), KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn txn_delete_range(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvTxnDeleteRangeReq,
    ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
    async fn poll_cdc(
      &self,
      s: ShardId,
      _e: Option<Epoch>,
      _r: KvPollCdcReq,
    ) -> Result<KvPollCdcResp, KvRpcErr> {
      Err(KvRpcErr::NotHeld(s))
    }
  }

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let base_router = ClusterRouter::new(NodeId(1), 16, topo.clone()).unwrap();
  let shard = base_router.shard_for_key(b"fenced:k").unwrap();
  // Route claims Epoch(1) owned by NodeId(1), while server moved to Epoch(2) on NodeId(2).
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let node2_kv = FencedMockKv::new(shard, Epoch(2), NodeId(2));
  let srv2 = KvRpcServer::new(ep2, node2_kv.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_c = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let rpc2 = RpcClient::new(ep_c.connect(addr2).await.unwrap());

  // Local client (max_retry = 0) fails at commit point when local store advanced to Epoch(2).
  let local_kv = FencedMockKv::new(shard, Epoch(2), NodeId(2));
  let local_client: KvRpcClient<PlatDriver, FencedMockKv> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 16, topo.clone()).unwrap(),
    local_kv,
    Duration::from_secs(2),
    0,
  );
  assert!(
    local_client
      .put(b"fenced:k".to_vec(), b"stale".to_vec(), 100)
      .await
      .is_err()
  );

  // Remote client (max_retry = 0, router points to NodeId(2) at Epoch(1)) also fails at Epoch(2) store.
  let mut stale_only = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    stale_only
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    stale_only
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let v = stale_only.ver();
  stale_only
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let remote_client: KvRpcClient<PlatDriver, FencedMockKv> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 16, stale_only).unwrap(),
    FencedMockKv::new(shard, Epoch(2), NodeId(2)),
    Duration::from_secs(2),
    0,
  );
  remote_client.add_peer(NodeId(2), rpc2);
  assert!(
    remote_client
      .put(b"fenced:k".to_vec(), b"stale".to_vec(), 100)
      .await
      .is_err()
  );
}

thread_local! {
  static KV_RPC_TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_test_dir(tag: &str) -> PathBuf {
  let seq = KV_RPC_TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-kvrpc-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

type LsmShardMap = Rc<RefCell<BTreeMap<u64, (Epoch, LsmEngine<MemObjStore, PlatDriver>)>>>;
type TestLockMap = Rc<RefCell<BTreeMap<(u64, Vec<u8>), (u64, u8)>>>;

#[derive(Clone)]
struct TestLsmStore {
  dir: PathBuf,
  tag: String,
  obj: MemObjStore,
  clock: Rc<HlcClock<MockWallClock>>,
  shards: LsmShardMap,
  locks: TestLockMap,
}

impl TestLsmStore {
  fn new(dir: &Path, tag: &str, obj: MemObjStore, clock: Rc<HlcClock<MockWallClock>>) -> Self {
    Self {
      dir: dir.to_path_buf(),
      tag: tag.to_owned(),
      obj,
      clock,
      shards: Rc::new(RefCell::new(BTreeMap::new())),
      locks: Rc::new(RefCell::new(BTreeMap::new())),
    }
  }

  async fn attach_shard(&self, shard_id: u64, epoch: Epoch) {
    let driver = hio::try_current_driver().expect("active hio driver");
    let cache_dir = self
      .dir
      .join(format!("cache-{}-s{shard_id}-e{}", self.tag, epoch.0));
    let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, self.obj.clone());
    let eng = LsmEngine::open(LsmCfg::new(shard_id, epoch), self.obj.clone(), cache)
      .await
      .unwrap();
    self.shards.borrow_mut().insert(shard_id, (epoch, eng));
  }

  async fn drain_shard(&self, shard_id: u64) {
    let removed = self.shards.borrow_mut().remove(&shard_id);
    if let Some((_, eng)) = removed {
      let _ = eng.flush_wal().await;
      let _ = eng.flush().await;
    }
  }

  fn engine_checked(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
  ) -> Result<LsmEngine<MemObjStore, PlatDriver>, KvRpcErr> {
    let map = self.shards.borrow();
    let Some((held_epoch, eng)) = map.get(&shard.0) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    if let Some(req_ep) = epoch
      && req_ep != *held_epoch
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: *held_epoch,
        hint_owner: None,
      });
    }
    Ok(eng.clone())
  }

  async fn total_intents(&self) -> usize {
    let engines: Vec<_> = self
      .shards
      .borrow()
      .values()
      .map(|(_, eng)| eng.clone())
      .collect();
    let mut cnt = 0_usize;
    for eng in engines {
      cnt += scan_intents_in_range(&eng, b"", b"").await.unwrap().len();
    }
    cnt
  }

  fn lock_cnt(&self) -> usize {
    self.locks.borrow().len()
  }
}

fn map_kv_err_rpc(err: KvErr) -> KvRpcErr {
  match err {
    KvErr::AlreadyExists => KvRpcErr::AlreadyExists,
    KvErr::KeyNotFound => KvRpcErr::KeyNotFound,
    KvErr::VersionMismatch => KvRpcErr::VersionMismatch,
    KvErr::KeyLocked => KvRpcErr::KeyLocked,
    KvErr::Conflict => KvRpcErr::Conflict,
    KvErr::LockTimeout => KvRpcErr::Timeout,
    KvErr::InvalidRange => KvRpcErr::InvalidRange,
    KvErr::KeyTooLarge => KvRpcErr::KeyTooLarge,
    KvErr::NotOwner { expected, actual } => KvRpcErr::NotOwner { expected, actual },
    KvErr::StaleEpoch { expected, .. } => KvRpcErr::StaleEpoch {
      shard: ShardId(0),
      expected,
      hint_owner: None,
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

impl KvLocalStore for TestLsmStore {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = self.clock.now().unwrap();
    let rows = eng
      .scan(&encode_user_prefix(key), &encode_user_end(key), false, 8)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    for (rk, rv) in rows {
      if let Some((uk, ts)) = decode_mvcc_key(&rk)
        && uk == key
        && ts <= read_ts
      {
        return Ok(decode_mvcc_val(&rv).flatten().map(<[u8]>::to_vec));
      }
    }
    Ok(None)
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let ts = self.clock.now().unwrap();
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val_with_source(&WriteOp::Put(val), 0),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(())
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let ts = self.clock.now().unwrap();
    eng
      .write_batch(
        vec![WalOp::put(
          encode_mvcc_key(&key, ts),
          encode_mvcc_val_with_source(&WriteOp::Delete, 0),
        )],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(())
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    let resp = self
      .txn_scan(
        shard,
        epoch,
        KvTxnScanReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: req.shard_id,
          epoch: req.epoch,
          start: req.start.clone(),
          end: req.end.clone(),
          reverse: req.reverse,
          limit: req.limit,
          read_ms: u64::MAX,
          read_log: u32::MAX,
        },
      )
      .await?;
    Ok(resp.item_li)
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let mut items = Vec::with_capacity(req.item_li.len());
    for raw in req.item_li {
      let item = raw.into_prepare_item()?;
      if let Some((holder, _)) = self.locks.borrow().get(&(shard.0, item.key.clone()))
        && *holder != req.txn_id
      {
        return Err(KvRpcErr::KeyLocked);
      }
      items.push(item);
    }
    let observed = participant_prepare(
      &eng,
      &self.clock,
      PrepareReq {
        txn_id: req.txn_id,
        start_ts: HlcTs::new(req.start_ms, req.start_log),
        primary_key: req.primary_key,
        is_primary: req.is_primary,
        lock_ttl_ms: req.lock_ttl_ms,
        item_li: items,
      },
    )
    .await
    .map_err(map_kv_err_rpc)?;
    Ok(KvTxnPrepareResp {
      observed_ms: observed.physical_ms,
      observed_log: observed.logical,
    })
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let res = participant_commit(
      &eng,
      &self.clock,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      HlcTs::new(req.commit_ms, req.commit_log),
    )
    .await
    .map_err(map_kv_err_rpc)?;
    Ok(KvTxnCommitResp {
      commit_ms: res.commit_ts.physical_ms,
      commit_log: res.commit_ts.logical,
    })
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    participant_abort(
      &eng,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.primary_key,
    )
    .await
    .map_err(map_kv_err_rpc)
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let st = participant_status(&eng, req.txn_id, HlcTs::new(req.start_ms, req.start_log))
      .await
      .map_err(map_kv_err_rpc)?;
    let hlc_now_ms = self.clock.now().unwrap().physical_ms;
    Ok(match st {
      TxnStatus::Committed { commit_ts } => KvTxnStatusResp {
        status: TXN_STATUS_COMMITTED,
        commit_ms: commit_ts.physical_ms,
        commit_log: commit_ts.logical,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
      TxnStatus::Aborted => KvTxnStatusResp {
        status: TXN_STATUS_ABORTED,
        commit_ms: 0,
        commit_log: 0,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
      TxnStatus::Pending {
        expire_ms,
        primary_key,
      } => KvTxnStatusResp {
        status: TXN_STATUS_PENDING,
        commit_ms: 0,
        commit_log: 0,
        expire_ms,
        hlc_now_ms,
        primary_key,
      },
      TxnStatus::Unknown => KvTxnStatusResp {
        status: TXN_STATUS_UNKNOWN,
        commit_ms: 0,
        commit_log: 0,
        expire_ms: 0,
        hlc_now_ms,
        primary_key: Vec::new(),
      },
    })
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let hint = match req.decision_kind {
      TXN_DECISION_COMMITTED => Some(TxnDecision::Committed {
        commit_ts: HlcTs::new(req.commit_ms, req.commit_log),
      }),
      TXN_DECISION_ABORTED => Some(TxnDecision::Aborted),
      _ => None,
    };
    participant_unlock(
      &eng,
      &self.clock,
      req.txn_id,
      HlcTs::new(req.start_ms, req.start_log),
      &req.key_li,
      hint,
    )
    .await
    .map_err(map_kv_err_rpc)
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    if let IntentReadAction::Resolve(intent) = check_intent_for_read(&eng, &req.key, read_ts)
      .await
      .map_err(map_kv_err_rpc)?
    {
      return Ok(KvTxnGetResp {
        state: TXN_GET_LOCKED,
        found: false,
        val: Vec::new(),
        ver_ms: 0,
        ver_log: 0,
        lock_txn_id: intent.txn_id,
        lock_start_ms: intent.start_ts.physical_ms,
        lock_start_log: intent.start_ts.logical,
        lock_primary: intent.primary_key,
        lock_expire_ms: intent.expire_ms,
      });
    }
    let rows = eng
      .scan(
        &encode_user_prefix(&req.key),
        &encode_user_end(&req.key),
        false,
        usize::MAX,
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    for (rk, rv) in rows {
      if let Some((uk, ts)) = decode_mvcc_key(&rk)
        && uk == req.key
        && ts <= read_ts
      {
        return Ok(match decode_mvcc_val(&rv).flatten() {
          Some(v) => KvTxnGetResp {
            state: TXN_GET_OK,
            found: true,
            val: v.to_vec(),
            ver_ms: ts.physical_ms,
            ver_log: ts.logical,
            lock_txn_id: 0,
            lock_start_ms: 0,
            lock_start_log: 0,
            lock_primary: Vec::new(),
            lock_expire_ms: 0,
          },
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
        });
      }
    }
    Ok(KvTxnGetResp {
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
    })
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.txn_prepare(shard, epoch, req.clone()).await?;
    self
      .txn_commit(
        shard,
        epoch,
        KvTxnCommitReq {
          shard_id: shard.0,
          epoch: epoch.map(|e| e.0),
          txn_id: req.txn_id,
          start_ms: req.start_ms,
          start_log: req.start_log,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
      )
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let eng = self.engine_checked(shard, epoch)?;
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let end_bound = if req.end.is_empty() {
      Vec::new()
    } else {
      encode_user_prefix(&req.end)
    };
    let rows = eng
      .scan(
        &encode_user_prefix(&req.start),
        &end_bound,
        false,
        usize::MAX,
      )
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let mut visible: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for (rk, rv) in rows {
      if is_meta_key(&rk) {
        continue;
      }
      let Some((uk, ts)) = decode_mvcc_key(&rk) else {
        continue;
      };
      if uk.as_slice() < req.start.as_slice()
        || (!req.end.is_empty() && uk.as_slice() >= req.end.as_slice())
      {
        continue;
      }
      if ts > read_ts || visible.contains_key(&uk) {
        continue;
      }
      if let IntentReadAction::Resolve(intent) = check_intent_for_read(&eng, &uk, read_ts)
        .await
        .map_err(map_kv_err_rpc)?
      {
        return Ok(KvTxnScanResp {
          state: TXN_SCAN_LOCKED,
          item_li: Vec::new(),
          has_more: false,
          lock_key: uk,
          lock_txn_id: intent.txn_id,
          lock_start_ms: intent.start_ts.physical_ms,
          lock_start_log: intent.start_ts.logical,
          lock_primary: intent.primary_key,
          lock_expire_ms: intent.expire_ms,
        });
      }
      visible.insert(uk, decode_mvcc_val(&rv).flatten().map(<[u8]>::to_vec));
    }
    let mut out: Vec<KvScanItem> = visible
      .into_iter()
      .filter_map(|(k, v)| v.map(|val| KvScanItem { key: k, val }))
      .collect();
    if req.reverse {
      out.reverse();
    }
    let limit = req.limit as usize;
    let has_more = out.len() > limit;
    if has_more {
      out.truncate(limit);
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: out,
      has_more,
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
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    let mut locks = self.locks.borrow_mut();
    for k in &req.key_li {
      if let Some((holder, mode)) = locks.get(&(shard.0, k.clone()))
        && *holder != req.txn_id
        && (*mode == LOCK_MODE_EXCLUSIVE || req.mode == LOCK_MODE_EXCLUSIVE)
      {
        return Err(KvRpcErr::KeyLocked);
      }
    }
    for k in req.key_li {
      locks.insert((shard.0, k), (req.txn_id, req.mode));
    }
    let ts = self.clock.now().unwrap();
    Ok(KvTxnLockResp {
      lock_ms: ts.physical_ms,
      lock_log: ts.logical,
    })
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    let mut locks = self.locks.borrow_mut();
    if req.key_li.is_empty() {
      locks.retain(|(s, _), (h, _)| !(*s == shard.0 && *h == req.txn_id));
    } else {
      for k in req.key_li {
        if let Some((h, _)) = locks.get(&(shard.0, k.clone()))
          && *h == req.txn_id
        {
          locks.remove(&(shard.0, k));
        }
      }
    }
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    if req.wire_ver != KV_WIRE_VERSION {
      return Err(KvRpcErr::InvalidRange);
    }
    let _ = self.engine_checked(shard, epoch)?;
    if !req.end.is_empty() && req.start > req.end {
      return Err(KvRpcErr::InvalidRange);
    }
    for (s, k) in self.locks.borrow().keys() {
      if *s == shard.0
        && k.as_slice() >= req.start.as_slice()
        && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
      {
        return Err(KvRpcErr::KeyLocked);
      }
    }
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    let eng = self.engine_checked(shard, epoch)?;
    let after =
      anydb_spi_kv::CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
    let sp = poll_shard_cdc_raw(&eng, after, req.limit as usize, req.include_same_ts)
      .await
      .map_err(|err| match err {
        CdcPollErr::Expired(c) => KvRpcErr::CdcCursorExpired {
          shard,
          cursor_ms: c.commit_ts.physical_ms,
          cursor_log: c.commit_ts.logical,
          cursor_seq: c.seq,
        },
        CdcPollErr::Kv(e) => map_kv_to_rpc_err(e),
      })?;
    Ok(KvPollCdcResp {
      event_li: sp
        .page
        .event_li
        .into_iter()
        .map(KvCdcEvent::from_spi)
        .collect(),
      next_ms: sp.page.next_cursor.commit_ts.physical_ms,
      next_log: sp.page.next_cursor.commit_ts.logical,
      next_seq: sp.page.next_cursor.seq,
      has_more: sp.page.has_more,
      resolved_ms: sp.resolved_ts.physical_ms,
      resolved_log: sp.resolved_ts.logical,
    })
  }
}

#[derive(Clone)]
struct PrimaryCommitFaultHandler {
  inner: KvRpcHandler<TestLsmStore>,
  store: TestLsmStore,
  // 0 = normal, 1 = drop before commit, 2 = commit durably then return ambiguous err
  fault_mode: Rc<Cell<u8>>,
}

impl RpcHandler<PlatDriver> for PrimaryCommitFaultHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id == SVC_KV && first.method_id == M_TXN_COMMIT {
      let mode = self.fault_mode.replace(0);
      if mode == 1 {
        return send_err(
          &mut stream,
          SVC_KV,
          M_TXN_COMMIT,
          ERR_DEADLINE_EXCEEDED,
          "injected pre-commit drop",
        )
        .await;
      }
      if mode == 2 {
        let req: KvTxnCommitReq = decode_msg(&first.payload)?;
        self
          .store
          .txn_commit(ShardId(req.shard_id), req.epoch.map(Epoch), req)
          .await
          .unwrap();
        return send_err(
          &mut stream,
          SVC_KV,
          M_TXN_COMMIT,
          ERR_DEADLINE_EXCEEDED,
          "injected post-commit ack drop",
        )
        .await;
      }
    }
    self.inner.handle(ctx, first, stream).await
  }
}

#[hio::test]
async fn if17_fenced_commit_snapshot_isolation_and_cond_merge() {
  assert_eq!(
    merge_write_cond(WriteCond::None, WriteCond::IfAbsent).unwrap(),
    WriteCond::IfAbsent
  );
  assert_eq!(
    merge_write_cond(WriteCond::IfAbsent, WriteCond::None).unwrap(),
    WriteCond::IfAbsent
  );
  assert_eq!(
    merge_write_cond(WriteCond::IfPresent, WriteCond::IfPresent).unwrap(),
    WriteCond::IfPresent
  );
  assert_eq!(
    merge_write_cond(WriteCond::IfAbsent, WriteCond::IfPresent).unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    merge_write_cond(
      WriteCond::IfVersion(KeyVersion::new(HlcTs::new(10, 0))),
      WriteCond::IfVersion(KeyVersion::new(HlcTs::new(11, 0))),
    )
    .unwrap_err(),
    KvErr::Conflict
  );

  let dir = next_test_dir("if17-fenced");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(MockWallClock::new(10_000), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  for sid in 0..8_u64 {
    let owner = NodeId((sid % 2) + 1);
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
        OwnerOverride {
          owner,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }

  let store1 = TestLsmStore::new(&dir, "n1", obj.clone(), Rc::clone(&hlc));
  let store2 = TestLsmStore::new(&dir, "n2", obj.clone(), Rc::clone(&hlc));
  for sid in 0..8_u64 {
    if sid % 2 == 0 {
      store1.attach_shard(sid, Epoch(1)).await;
    } else {
      store2.attach_shard(sid, Epoch(1)).await;
    }
  }

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1.clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addr2).await.unwrap()),
  );
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Find a key on NodeId(1) and a key on NodeId(2).
  let mut k1 = Vec::new();
  let mut k2 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("fenced-key-{i}").into_bytes();
    let rt = client.route_key(&k, now_cell.get()).unwrap();
    if rt.owner == NodeId(1) && k1.is_empty() {
      k1 = k;
    } else if rt.owner == NodeId(2) && k2.is_empty() {
      k2 = k;
    }
    if !k1.is_empty() && !k2.is_empty() {
      break;
    }
  }
  assert!(!k1.is_empty() && !k2.is_empty());
  let t1 = client.route_key(&k1, now_cell.get()).unwrap();
  let t2 = client.route_key(&k2, now_cell.get()).unwrap();
  let f1 = ShardFence::new(t1.shard, t1.owner, t1.shard_epoch.unwrap());
  let f2 = ShardFence::new(t2.shard, t2.owner, t2.shard_epoch.unwrap());

  // 1. Empty, missing, wrong-owner, stale-epoch, and future-epoch fences all reject with zero visible writes.
  let item_pair = vec![
    WriteItem {
      key: k1.clone(),
      op: WriteOp::Put(b"v1".to_vec()),
      cond: WriteCond::None,
    },
    WriteItem {
      key: k2.clone(),
      op: WriteOp::Put(b"v2".to_vec()),
      cond: WriteCond::None,
    },
  ];
  let mk_ctx = |fences: Vec<ShardFence>, start_ts| TxnCommitCtx {
    txn_id: coord.alloc_txn_id(),
    start_ts,
    lock_ts_map: BTreeMap::new(),
    fence_li: fences,
    item_li: item_pair.clone(),
    txn_source: 0,
    deadline: None,
  };

  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(vec![], hlc.now().unwrap()))
        .await
        .unwrap_err(),
      Epoch::new(0)
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    }
  );
  assert!(matches!(
    coord
      .commit_items(mk_ctx(vec![f1], hlc.now().unwrap()))
      .await
      .unwrap_err(),
    KvRpcErr::StaleEpoch { .. }
  ));
  assert_eq!(
    coord
      .commit_items(mk_ctx(
        vec![f1, ShardFence::new(f2.shard, NodeId(1), Epoch(1))],
        hlc.now().unwrap()
      ))
      .await
      .unwrap_err(),
    KvRpcErr::NotOwner {
      expected: NodeId(2),
      actual: NodeId(1),
    }
  );
  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(
          vec![f1, ShardFence::new(f2.shard, f2.owner, Epoch(0))],
          hlc.now().unwrap()
        ))
        .await
        .unwrap_err(),
      Epoch::new(0),
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(1),
      actual: Epoch::new(0),
    }
  );
  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(
          vec![f1, ShardFence::new(f2.shard, f2.owner, Epoch(2))],
          hlc.now().unwrap()
        ))
        .await
        .unwrap_err(),
      Epoch::new(2),
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(1),
      actual: Epoch::new(2),
    }
  );
  assert_eq!(client.get(&k1, now_cell.get()).await.unwrap(), None);
  assert_eq!(client.get(&k2, now_cell.get()).await.unwrap(), None);

  // 2. Snapshot isolation A(start=10) -> B(commit=20) -> A(commit with start_ts=10) -> Conflict!
  let start_a = hlc.now().unwrap();
  let start_b = hlc.now().unwrap();
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: start_b,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f2],
      item_li: vec![WriteItem {
        key: k2.clone(),
        op: WriteOp::Put(b"b20".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();
  assert_eq!(
    coord
      .commit_items(TxnCommitCtx {
        txn_id: coord.alloc_txn_id(),
        start_ts: start_a,
        lock_ts_map: BTreeMap::new(),
        fence_li: vec![f1, f2],
        item_li: vec![
          WriteItem {
            key: k1.clone(),
            op: WriteOp::Put(b"a30".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k2.clone(),
            op: WriteOp::Put(b"a30".to_vec()),
            cond: WriteCond::None,
          },
        ],
        txn_source: 0,
        deadline: None,
      })
      .await
      .unwrap_err(),
    KvRpcErr::Conflict
  );
  assert_eq!(client.get(&k1, now_cell.get()).await.unwrap(), None);
  assert_eq!(
    client.get(&k2, now_cell.get()).await.unwrap(),
    Some(b"b20".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if17_100_round_ambiguous_primary_commit_reply_and_failover() {
  let dir = next_test_dir("if17-100r");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(MockWallClock::new(10_000), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  for sid in 0..8_u64 {
    let owner = NodeId((sid % 3) + 1);
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
        OwnerOverride {
          owner,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }

  let store1 = TestLsmStore::new(&dir, "n1", obj.clone(), Rc::clone(&hlc));
  let store2 = TestLsmStore::new(&dir, "n2", obj.clone(), Rc::clone(&hlc));
  let store3 = TestLsmStore::new(&dir, "n3", obj.clone(), Rc::clone(&hlc));
  for sid in 0..8_u64 {
    match sid % 3 {
      0 => store1.attach_shard(sid, Epoch(1)).await,
      1 => store2.attach_shard(sid, Epoch(1)).await,
      _ => store3.attach_shard(sid, Epoch(1)).await,
    }
  }

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let fault2 = Rc::new(Cell::new(0_u8));
  let h2 = PrimaryCommitFaultHandler {
    inner: KvRpcHandler::new(store2.clone()),
    store: store2.clone(),
    fault_mode: Rc::clone(&fault2),
  };
  let srv2 = RpcServer::new(ep2);
  let _t2 = spawn_local(async move {
    let _ = srv2.serve(h2).await;
  });

  let ep3 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr3 = ep3.local_addr().unwrap();
  let srv3 = KvRpcServer::new(ep3, store3.clone());
  let _t3 = spawn_local(async move {
    let _ = srv3.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let c2 = RpcClient::new(cli_ep.connect(addr2).await.unwrap());
  let c3 = RpcClient::new(cli_ep.connect(addr3).await.unwrap());

  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1.clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), c2);
  client.add_peer(NodeId(3), c3);
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Choose primary key on NodeId(2) and secondary key on NodeId(3) such that k_p < k_s.
  let mut k_n2 = Vec::new();
  let mut k_n3 = Vec::new();
  for i in 0..400_u32 {
    let k = format!("p-{i:04}").into_bytes();
    let rt = client.route_key(&k, now_cell.get()).unwrap();
    if rt.owner == NodeId(2) && k_n2.is_empty() {
      k_n2 = k;
    } else if rt.owner == NodeId(3) && k_n3.is_empty() && !k_n2.is_empty() && k > k_n2 {
      k_n3 = k;
    }
    if !k_n2.is_empty() && !k_n3.is_empty() {
      break;
    }
  }
  assert!(!k_n2.is_empty() && !k_n3.is_empty() && k_n2 < k_n3);
  let t2 = client.route_key(&k_n2, now_cell.get()).unwrap();
  let t3 = client.route_key(&k_n3, now_cell.get()).unwrap();
  let f2 = ShardFence::new(t2.shard, t2.owner, t2.shard_epoch.unwrap());
  let f3 = ShardFence::new(t3.shard, t3.owner, t3.shard_epoch.unwrap());

  // 100 rounds alternating:
  // - even rounds: primary commits durably then ack drops -> coordinator resolves M_TXN_STATUS=Committed and rolls forward secondary!
  // - odd rounds: primary commit fails before WAL -> coordinator resolves M_TXN_STATUS=Pending and aborts secondary cleanly!
  let mut expected_val: Option<Vec<u8>> = None;
  for r in 0..100_u32 {
    if r % 2 == 0 {
      fault2.set(2);
      let tag = format!("committed-{r}").into_bytes();
      let res = coord
        .commit_items(TxnCommitCtx {
          txn_id: coord.alloc_txn_id(),
          start_ts: hlc.now().unwrap(),
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![f2, f3],
          item_li: vec![
            WriteItem {
              key: k_n2.clone(),
              op: WriteOp::Put(tag.clone()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: k_n3.clone(),
              op: WriteOp::Put(tag.clone()),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        })
        .await
        .unwrap();
      assert!(res.commit_ts > HlcTs::ZERO);
      expected_val = Some(tag);
    } else {
      fault2.set(1);
      let err = coord
        .commit_items(TxnCommitCtx {
          txn_id: coord.alloc_txn_id(),
          start_ts: hlc.now().unwrap(),
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![f2, f3],
          item_li: vec![
            WriteItem {
              key: k_n2.clone(),
              op: WriteOp::Put(format!("aborted-{r}").into_bytes()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: k_n3.clone(),
              op: WriteOp::Put(format!("aborted-{r}").into_bytes()),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        })
        .await
        .unwrap_err();
      assert!(
        !matches!(err, KvRpcErr::Conflict),
        "round {r} unexpected err: {err:?}"
      );
    }
    assert_eq!(
      coord.get_at(&k_n2, hlc.now().unwrap()).await.unwrap(),
      expected_val
    );
    assert_eq!(
      coord.get_at(&k_n3, hlc.now().unwrap()).await.unwrap(),
      expected_val
    );
    assert_eq!(store2.total_intents().await, 0);
    assert_eq!(store3.total_intents().await, 0);
  }

  // Also test KillAfterPrimaryCommit recovery across shard failover (n2 -> n3).
  let fault_err = coord
    .commit_items_with_fault(
      TxnCommitCtx {
        txn_id: coord.alloc_txn_id(),
        start_ts: hlc.now().unwrap(),
        lock_ts_map: BTreeMap::new(),
        fence_li: vec![f2, f3],
        item_li: vec![
          WriteItem {
            key: k_n2.clone(),
            op: WriteOp::Put(b"primary-committed".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k_n3.clone(),
            op: WriteOp::Put(b"primary-committed".to_vec()),
            cond: WriteCond::None,
          },
        ],
        txn_source: 0,
        deadline: None,
      },
      Some(anydb_kv_rpc::CoordFault::KillAfterPrimaryCommit),
    )
    .await
    .unwrap_err();
  assert!(matches!(fault_err, KvRpcErr::Internal(_)));

  // Fail over primary shard t2.shard from NodeId(2) -> NodeId(3) at Epoch(2).
  let new_epoch = Epoch(2);
  store2.drain_shard(t2.shard.0).await;
  store3.attach_shard(t2.shard.0, new_epoch).await;
  let mut new_topo = topo;
  let v = new_topo.ver();
  let delta = new_topo
    .set_shard_override_at_ver(
      t2.shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: new_epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  client.apply_delta(&delta).unwrap();

  // New coordinator resolves intents across failover shard & converges both keys.
  let coord2 = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));
  let commit_ts = hlc.now().unwrap();
  assert_eq!(
    coord2.get_at(&k_n2, commit_ts).await.unwrap(),
    Some(b"primary-committed".to_vec())
  );
  assert_eq!(
    coord2.get_at(&k_n3, hlc.now().unwrap()).await.unwrap(),
    Some(b"primary-committed".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if107_wire_version_scan_versioned_locks_and_empty_range_delete() {
  let dir = next_test_dir("if107-rpc");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(MockWallClock::new(10_000), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  for sid in 0..8_u64 {
    let owner = NodeId((sid % 2) + 1);
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
        OwnerOverride {
          owner,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }

  let store1 = TestLsmStore::new(&dir, "n1", obj.clone(), Rc::clone(&hlc));
  let store2 = TestLsmStore::new(&dir, "n2", obj.clone(), Rc::clone(&hlc));
  for sid in 0..8_u64 {
    if sid % 2 == 0 {
      store1.attach_shard(sid, Epoch(1)).await;
    } else {
      store2.attach_shard(sid, Epoch(1)).await;
    }
  }

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let raw_c2 = RpcClient::new(cli_ep.connect(addr2).await.unwrap());

  // Wire version mismatch must fail cleanly without mutating server.
  let bad_req = KvTxnDeleteRangeReq {
    wire_ver: KV_WIRE_VERSION + 1,
    shard_id: 1,
    epoch: Some(1),
    start: b"a".to_vec(),
    end: b"z".to_vec(),
    check_only: true,
  };
  let bad_res: Result<anydb_kv_rpc::KvTxnDeleteRangeResp, _> = raw_c2
    .unary(SVC_KV, M_TXN_DELETE_RANGE, &bad_req, None)
    .await;
  assert!(bad_res.is_err());

  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1.clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), raw_c2);
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Seed multi-shard logical rows, tombstone one, overwrite one, verify get_versioned_at and txn scan.
  let mut all_fences = Vec::new();
  for sid in 0..8_u64 {
    all_fences.push(ShardFence::new(
      ShardId(sid),
      NodeId((sid % 2) + 1),
      Epoch(1),
    ));
  }
  let c1 = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: all_fences.clone(),
      item_li: vec![
        WriteItem {
          key: b"k:1".to_vec(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:2".to_vec(),
          op: WriteOp::Put(b"v2".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:3".to_vec(),
          op: WriteOp::Put(b"v3".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();
  let snap1 = hlc.now().unwrap();
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: snap1,
      lock_ts_map: BTreeMap::new(),
      fence_li: all_fences.clone(),
      item_li: vec![
        WriteItem {
          key: b"k:2".to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:3".to_vec(),
          op: WriteOp::Put(b"v3-new".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  let vv = coord
    .get_versioned_at(b"k:1", hlc.now().unwrap(), None)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(vv.val, b"v1");
  assert_eq!(vv.version, KeyVersion::from_hlc(c1.commit_ts));
  assert!(
    coord
      .get_versioned_at(b"k:2", hlc.now().unwrap(), None)
      .await
      .unwrap()
      .is_none()
  );

  // Historical snapshot scan at snap1 still sees k:2 and v3; latest sees k:1 and v3-new.
  let (hist, hist_more) = coord
    .scan_page(&KeyRange::forward(b"k:", b"k:~", 10), snap1, None)
    .await
    .unwrap();
  assert!(!hist_more);
  assert_eq!(hist.len(), 3);
  assert_eq!(hist[1].val, b"v2");
  assert_eq!(hist[2].val, b"v3");

  let (page1, more1) = coord
    .scan_page(
      &KeyRange::reverse(b"k:", b"k:~", 1),
      hlc.now().unwrap(),
      None,
    )
    .await
    .unwrap();
  assert!(more1);
  assert_eq!(page1.len(), 1);
  assert_eq!(page1[0].key, b"k:3");
  assert_eq!(page1[0].val, b"v3-new");

  // Pessimistic lock NoWait vs Block + unlock wake on ShardId(1) owned by NodeId(2).
  let k_remote = b"pess-remote-k".to_vec();
  let t_rem = client.route_key(&k_remote, now_cell.get()).unwrap();
  let budget = client.call_budget(None).unwrap();
  let lock_req = |txn_id: u64| anydb_kv_rpc::KvTxnLockReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: t_rem.shard.0,
    epoch: t_rem.shard_epoch.map(|e| e.0),
    txn_id,
    key_li: vec![k_remote.clone()],
    primary_key: k_remote.clone(),
    mode: LOCK_MODE_EXCLUSIVE,
    wait: LOCK_WAIT_NO_WAIT,
    lease_ttl_ms: 5_000,
  };
  let lock_resp = client
    .txn_lock_with_budget(&k_remote, lock_req(111), now_cell.get(), budget)
    .await
    .unwrap();
  assert!(lock_resp.lock_ms > 0);
  assert_eq!(
    map_rpc_to_kv_err(
      client
        .txn_lock_with_budget(&k_remote, lock_req(222), now_cell.get(), budget)
        .await
        .unwrap_err(),
      Epoch::new(1),
    ),
    KvErr::KeyLocked
  );
  let unlock_req = |txn_id: u64| KvTxnUnlockPessReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: t_rem.shard.0,
    epoch: t_rem.shard_epoch.map(|e| e.0),
    txn_id,
    key_li: vec![k_remote.clone()],
  };
  client
    .txn_unlock_pess_with_budget(&k_remote, unlock_req(111), now_cell.get(), budget)
    .await
    .unwrap();
  client
    .txn_lock_with_budget(&k_remote, lock_req(222), now_cell.get(), budget)
    .await
    .unwrap();
  client
    .txn_unlock_pess_with_budget(&k_remote, unlock_req(222), now_cell.get(), budget)
    .await
    .unwrap();
  assert_eq!(store1.lock_cnt(), 0);
  assert_eq!(store2.lock_cnt(), 0);

  // Empty-range delete_range still checks shard epoch fence!
  let err_stale = client
    .txn_delete_range_fenced(
      NodeId(2),
      ShardId(1),
      Epoch(0),
      KvTxnDeleteRangeReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 1,
        epoch: Some(0),
        start: b"empty-a".to_vec(),
        end: b"empty-z".to_vec(),
        check_only: true,
      },
      budget,
    )
    .await
    .unwrap_err();
  assert!(format!("{err_stale:?}").contains("StaleEpoch"));

  let _ = fs::remove_dir_all(&dir);
}
