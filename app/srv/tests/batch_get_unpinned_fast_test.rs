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
  KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
  KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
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
}
