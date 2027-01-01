#![cfg(feature = "role-kv")]

use core::cell::RefCell;
use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq, KvReaderReleaseReq,
  KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq,
  KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  TXN_GET_OK, TXN_SCAN_OK,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

#[derive(Default)]
struct State {
  shards: BTreeMap<ShardId, BTreeMap<Vec<u8>, Vec<u8>>>,
  txn_batch_get_calls: usize,
  txn_batch_get_leased_calls: usize,
  reader_register_calls: usize,
  last_batch_get_ts: Option<(u64, u32)>,
  fail_next_unpinned_snapshot_too_old: bool,
}

#[derive(Clone, Default)]
struct SpyStore(Rc<RefCell<State>>);

impl SpyStore {
  fn reset(&self) {
    let mut st = self.0.borrow_mut();
    st.txn_batch_get_calls = 0;
    st.txn_batch_get_leased_calls = 0;
    st.reader_register_calls = 0;
    st.last_batch_get_ts = None;
  }

  fn read_items(
    &self,
    shard: ShardId,
    keys: &[Vec<u8>],
    leased: bool,
  ) -> Result<Vec<KvTxnBatchGetItem>, KvRpcErr> {
    let mut st = self.0.borrow_mut();
    if leased {
      st.txn_batch_get_leased_calls += 1;
    } else {
      st.txn_batch_get_calls += 1;
    }
    let mut out = Vec::with_capacity(keys.len());
    for (idx, key) in keys.iter().enumerate() {
      let slot = u32::try_from(idx).map_err(|_| KvRpcErr::Internal("idx overflow".into()))?;
      let val = st.shards.get(&shard).and_then(|m| m.get(key).cloned());
      out.push(KvTxnBatchGetItem {
        idx: slot,
        found: val.is_some(),
        val: val.unwrap_or_default(),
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
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(None)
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
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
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

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    {
      let mut st = self.0.borrow_mut();
      st.last_batch_get_ts = Some((req.read_ms, req.read_log));
      if st.fail_next_unpinned_snapshot_too_old {
        st.fail_next_unpinned_snapshot_too_old = false;
        return Err(KvRpcErr::SnapshotTooOld);
      }
    }
    Ok(KvTxnBatchGetResp {
      item_li: self.read_items(shard, &req.key_li, false)?,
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
    self.0.borrow_mut().reader_register_calls += 1;
    Ok(KvReaderLease {
      shard_id: shard.0,
      epoch: req.epoch.unwrap_or_else(|| ep.map_or(1, |e| e.0)),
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
      item_li: self.read_items(shard, &req.key_li, true)?,
      lock_li: Vec::new(),
    })
  }
}

async fn setup_backend(local: SpyStore) -> (NodeKvBackend, Vec<ShardFence>, JoinHandle<()>) {
  let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind srv");
  let srv_addr = srv_ep.local_addr().expect("srv addr");
  let srv = KvRpcServer::new(srv_ep, local);
  let srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let mut topo = TopoView::default();
  let ep_set = single_endpoint_set(srv_addr, NetClass::Private, PlaneMask::ALL).expect("ep");
  topo
    .join_member(NodeId(2), 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
    .expect("join");
  topo
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .expect("activate");
  let ov = OwnerOverride {
    owner: NodeId(2),
    epoch: Epoch(1),
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  for sid in 0..2_u64 {
    let ver = topo.ver();
    let _ = topo
      .set_shard_override_at_ver(ShardId(sid), ov, ver)
      .expect("override");
  }

  let router = ClusterRouter::new(NodeId(1), 2, topo).expect("router");
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::Absent,
    Duration::from_secs(2),
    1,
  ));
  let cli_ep: PlainEndpoint<PlatDriver> = PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind cli");
  let conn = cli_ep.connect(srv_addr).await.expect("connect");
  let _ = client.add_peer(NodeId(2), RpcClient::new(conn));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(client).expect("remote"));
  let fences = (0..2_u64)
    .map(|sid| ShardFence::new(ShardId(sid), NodeId(2), Epoch(1)))
    .collect();
  (backend, fences, srv_task)
}

#[hio::test]
async fn batch_get_unpinned_fast_uses_single_roundtrip_and_falls_back_on_snapshot_too_old() {
  let spy = SpyStore::default();
  let (backend, fences, _srv) = setup_backend(spy.clone()).await;

  let find_key = |sid: u64| -> Vec<u8> {
    (0..256_u32)
      .map(|i| format!("k:{i:03}").into_bytes())
      .find(|k| backend.shard_fence(k).expect("fence").shard == ShardId(sid))
      .expect("shard key")
  };
  let k0 = find_key(0);
  let k1 = find_key(1);

  let _ = backend
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(b"v0".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await
    .expect("seed");

  // Single-shard fast read uses LATEST with 1 txn_batch_get RPC and 0 leases.
  spy.reset();
  let single = backend
    .batch_get_unpinned_fast(&[k0.as_slice()], None)
    .await
    .expect("single fast");
  assert_eq!(single, vec![Some(b"v0".to_vec())]);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_calls, 1);
    assert_eq!(st.txn_batch_get_leased_calls, 0);
    assert_eq!(st.reader_register_calls, 0);
    assert_eq!(st.last_batch_get_ts, Some((u64::MAX, u32::MAX)));
  }

  // Multi-shard fast read uses 1 parallel txn_batch_get per shard with a concrete snapshot ts and 0 leases.
  spy.reset();
  let multi = backend
    .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], None)
    .await
    .expect("multi fast");
  assert_eq!(multi, vec![Some(b"v0".to_vec()), Some(b"v1".to_vec())]);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_calls, 2);
    assert_eq!(st.txn_batch_get_leased_calls, 0);
    assert_eq!(st.reader_register_calls, 0);
    assert!(st.last_batch_get_ts.is_some_and(|(ms, _)| ms < u64::MAX));
  }

  // Standard batch_get(&keys, None, None) remains on the leased path.
  spy.reset();
  let standard = backend
    .batch_get(&[k0.as_slice(), k1.as_slice()], None, None)
    .await
    .expect("standard batch_get");
  assert_eq!(standard, vec![Some(b"v0".to_vec()), Some(b"v1".to_vec())]);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_calls, 0);
    assert_eq!(st.txn_batch_get_leased_calls, 2);
    assert_eq!(st.reader_register_calls, 2);
  }

  // SnapshotTooOld during multi-shard fast read falls back cleanly to leased batch_get.
  spy.reset();
  spy.0.borrow_mut().fail_next_unpinned_snapshot_too_old = true;
  let fallback = backend
    .batch_get_unpinned_fast(&[k0.as_slice(), k1.as_slice()], None)
    .await
    .expect("fallback");
  assert_eq!(fallback, vec![Some(b"v0".to_vec()), Some(b"v1".to_vec())]);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_leased_calls, 2);
    assert_eq!(st.reader_register_calls, 2);
  }

  // `snapshot_ts` + `batch_get_unpinned_at` keeps exact pinned snapshot with 0 leases
  // and propagates `SnapshotTooOld` strictly without falling back to `batch_get`.
  spy.reset();
  let ts = backend
    .snapshot_ts()
    .expect("snapshot_ts")
    .expect("Some(read_ts)");
  let at_vals = backend
    .batch_get_unpinned_at(&[k0.as_slice(), k1.as_slice()], ts, None)
    .await
    .expect("unpinned_at");
  assert_eq!(at_vals, vec![Some(b"v0".to_vec()), Some(b"v1".to_vec())]);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_calls, 2);
    assert_eq!(st.txn_batch_get_leased_calls, 0);
    assert_eq!(st.reader_register_calls, 0);
    assert_eq!(st.last_batch_get_ts, Some((ts.physical_ms, ts.logical)));
  }

  spy.reset();
  spy.0.borrow_mut().fail_next_unpinned_snapshot_too_old = true;
  let stale_err = backend
    .batch_get_unpinned_at(&[k0.as_slice(), k1.as_slice()], ts, None)
    .await
    .expect_err("strict SnapshotTooOld propagation");
  assert_eq!(stale_err, KvErr::SnapshotTooOld);
  {
    let st = spy.0.borrow();
    assert_eq!(st.txn_batch_get_leased_calls, 0);
    assert_eq!(st.reader_register_calls, 0);
  }
}

#[cfg(feature = "role-sql")]
mod unique_autocommit_suite {
  use core::cell::{Cell, RefCell};
  use std::{collections::VecDeque, rc::Rc};

  use anydb_base::{TimeoutBudget, TimeoutCeiling, Tso};
  use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
  use anydb_mock_tenant::MockTenantPlane;
  use anydb_pg_engine::{
    AnyDbBuilder, AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup,
    cdc_feed::BackgroundCdcFeed,
  };
  use anydb_pg_proto::{ExecOutput, FLAT_NULL_START, SqlSessionSpi};
  use anydb_spi_kv::{
    CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
    ShardFence, VersionedVal, WriteItem,
  };
  use anydb_spi_type::{DeadlineMs, Epoch};
  use hio_sync::AbortSource;
  use hlc_clock::HlcTs;

  #[derive(Default)]
  struct ProbeMetrics {
    begin_calls: Cell<usize>,
    unpinned_at_calls: Cell<usize>,
    last_unpinned_ts: Cell<Option<HlcTs>>,
    fail_unpinned_q: RefCell<VecDeque<bool>>,
  }

  impl ProbeMetrics {
    fn reset(&self) {
      self.begin_calls.set(0);
      self.unpinned_at_calls.set(0);
      self.last_unpinned_ts.set(None);
      self.fail_unpinned_q.borrow_mut().clear();
    }
  }

  #[derive(Clone)]
  struct UnpinnedProbeKv {
    inner: ScopedMemKvStore,
    m: Rc<ProbeMetrics>,
  }

  impl CdcSource for UnpinnedProbeKv {
    async fn poll_cdc(
      &self,
      after: CdcCursor,
      limit: usize,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<CdcPage> {
      self.inner.poll_cdc(after, limit, deadline).await
    }
  }

  macro_rules! fwd_kv {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty);+ $(;)?) => {$(
      async fn $name(&self, $($arg: $ty),*) -> KvResult<$ret> { self.inner.$name($($arg),*).await }
    )+};
  }

  impl KvStore for UnpinnedProbeKv {
    type Txn = ScopedMemKvTxn;

    fn epoch(&self) -> Epoch {
      self.inner.epoch()
    }

    fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
      self.inner.shard_fence(key)
    }

    fn snapshot_ts(&self) -> KvResult<Option<HlcTs>> {
      Ok(Some(HlcTs::new(1_000_000, 0)))
    }

    async fn batch_get_unpinned_at(
      &self,
      key_li: &[&[u8]],
      read_ts: HlcTs,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<Vec<Option<Vec<u8>>>> {
      self
        .m
        .unpinned_at_calls
        .set(self.m.unpinned_at_calls.get() + 1);
      self.m.last_unpinned_ts.set(Some(read_ts));
      if self.m.fail_unpinned_q.borrow_mut().pop_front() == Some(true) {
        return Err(KvErr::SnapshotTooOld);
      }
      self.inner.batch_get(key_li, Some(read_ts), deadline).await
    }

    fwd_kv!(
      get(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> Option<Vec<u8>>;
      get_versioned(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> Option<VersionedVal>;
      batch_get(keys: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> Vec<Option<Vec<u8>>>;
      scan(range: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> Vec<KvPair>;
      scan_into(range: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> ScanStatus;
      write_batch(fences: &[ShardFence], items: &[WriteItem], dl: Option<DeadlineMs>) -> HlcTs;
      delete_range(fences: &[ShardFence], start: &[u8], end: &[u8], dl: Option<DeadlineMs>) -> u64;
    );

    async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
      self.m.begin_calls.set(self.m.begin_calls.get() + 1);
      self.inner.begin(dl).await
    }
  }

  async fn run_sql(
    sess: &mut EmbedSqlSession<UnpinnedProbeKv, MockTenantPlane>,
    sql: &str,
  ) -> Vec<String> {
    let abort = AbortSource::new();
    let outs = sess
      .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
      .await
      .expect("execute_simple");
    let mut vals = Vec::new();
    for out in outs {
      match out {
        ExecOutput::RowSet(b) => {
          for r in b.row_li {
            if let Some(cell) = r.first().and_then(|c| *c) {
              vals.push(String::from_utf8_lossy(cell).into_owned());
            }
          }
        }
        ExecOutput::FlatRowSet(b) => {
          for row_idx in 0..b.row_cnt {
            if let Some((start, len)) = b.row_spans(row_idx).and_then(|s| s.first()).copied()
              && start != FLAT_NULL_START
            {
              let end = (start as usize).saturating_add(len as usize);
              let slice = &b.flat_buf[start as usize..end];
              vals.push(String::from_utf8_lossy(slice).into_owned());
            }
          }
        }
        _ => {}
      }
    }
    vals
  }

  #[hio::test]
  async fn autocommit_unique_skips_txn_lease_and_falls_back_on_snapshot_too_old() {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = cluster
      .register_keyspace(&cfg.shared.keyspace)
      .expect("keyspace");
    let m = Rc::new(ProbeMetrics::default());
    let store = UnpinnedProbeKv {
      inner: cluster.scoped(keyspace.clone()),
      m: Rc::clone(&m),
    };
    let plane = Rc::new(MockTenantPlane::new());
    let engine = EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, plane, &cfg)
      .expect("engine");
    let instance = AnyDbBuilder::new(cfg)
      .build_with_engine::<_, _, BackgroundCdcFeed>(engine, Tso::ZERO)
      .await
      .expect("instance");
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("uniq_org", "uniq_db", "alice", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = try_auth_lookup(org, db, role).expect("auth").identity;
    let mut sess = EmbedSqlSession::new(engine, auth);

    let _ = run_sql(
      &mut sess,
      "CREATE TABLE u_items (id int4 PRIMARY KEY, ukey text UNIQUE, tag text)",
    )
    .await;
    let _ = run_sql(
      &mut sess,
      "INSERT INTO u_items VALUES (1, 'u1', 'alpha'), (2, 'u2', 'beta'), (3, 'u3', 'gamma')",
    )
    .await;
    assert_eq!(
      run_sql(&mut sess, "SELECT tag FROM u_items WHERE ukey = 'u2'").await,
      vec!["beta"]
    );

    // 1. Single-key unique lookup executes with 0 `begin` calls.
    m.reset();
    assert_eq!(
      run_sql(&mut sess, "SELECT tag FROM u_items WHERE ukey = 'u1'").await,
      vec!["alpha"]
    );
    assert_eq!(m.begin_calls.get(), 0);
    assert_eq!(m.unpinned_at_calls.get(), 2);
    assert_eq!(m.last_unpinned_ts.get(), Some(HlcTs::new(1_000_000, 0)));

    // 2. Multi-key IN unique lookup executes with 0 `begin` calls.
    m.reset();
    let mut multi = run_sql(
      &mut sess,
      "SELECT tag FROM u_items WHERE ukey IN ('u1', 'u3')",
    )
    .await;
    multi.sort();
    assert_eq!(multi, vec!["alpha", "gamma"]);
    assert_eq!(m.begin_calls.get(), 0);
    assert_eq!(m.unpinned_at_calls.get(), 2);

    // 3. SnapshotTooOld on step 1 falls back fail-closed to `begin`.
    m.reset();
    m.fail_unpinned_q.borrow_mut().push_back(true);
    assert_eq!(
      run_sql(&mut sess, "SELECT tag FROM u_items WHERE ukey = 'u1'").await,
      vec!["alpha"]
    );
    assert_eq!(m.unpinned_at_calls.get(), 1);
    assert_eq!(m.begin_calls.get(), 1);

    // 4. SnapshotTooOld on step 2 (row lookup) in multi-key IN falls back fail-closed to `begin`.
    m.reset();
    m.fail_unpinned_q.borrow_mut().extend([false, true]);
    let mut fb_multi = run_sql(
      &mut sess,
      "SELECT tag FROM u_items WHERE ukey IN ('u1', 'u2')",
    )
    .await;
    fb_multi.sort();
    assert_eq!(fb_multi, vec!["alpha", "beta"]);
    assert_eq!(m.unpinned_at_calls.get(), 2);
    assert_eq!(m.begin_calls.get(), 1);
  }
}
