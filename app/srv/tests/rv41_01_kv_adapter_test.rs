#![cfg(feature = "role-kv")]

use core::cell::RefCell;
use std::{
  collections::{BTreeMap, BTreeSet},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  ops::Bound,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvCdcEvent, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcServer,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcSource, KeyRange, KvBatch, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

#[derive(Default)]
struct ShardState {
  data: BTreeMap<Vec<u8>, Vec<u8>>,
  staged: BTreeMap<u64, Vec<KvTxnPrepareItem>>,
  cdc: Vec<CdcEvent>,
  locks: BTreeSet<Vec<u8>>,
}

#[derive(Default)]
struct MockClusterState {
  shards: BTreeMap<ShardId, ShardState>,
  txn_delete_range_calls: usize,
  txn_get_calls: usize,
  max_commit_items: usize,
  fail_unlock_pess: bool,
  cdc_seq: u64,
}

#[derive(Clone, Default)]
struct MockLocalStore {
  state: Rc<RefCell<MockClusterState>>,
}

impl MockLocalStore {
  fn apply_items(&self, shard: ShardId, items: Vec<KvTxnPrepareItem>, ts: HlcTs) {
    let mut st = self.state.borrow_mut();
    st.max_commit_items = st.max_commit_items.max(items.len());
    st.cdc_seq += 1;
    let seq = st.cdc_seq;
    let sh = st.shards.entry(shard).or_default();
    for (idx, item) in items.into_iter().enumerate() {
      let op = if item.op_kind == 1 {
        sh.data.insert(item.key.clone(), item.val.clone());
        CdcOp::Put
      } else {
        sh.data.remove(&item.key);
        CdcOp::Delete
      };
      let item_seq = u32::try_from(seq * 1000 + (idx as u64) + 1).unwrap_or(u32::MAX);
      sh.cdc.push(CdcEvent {
        seq: item_seq,
        commit_ts: ts,
        key: item.key,
        val: if op == CdcOp::Put {
          Some(item.val)
        } else {
          None
        },
        op,
        txn_source: 0,
      });
    }
  }
}

impl KvLocalStore for MockLocalStore {
  async fn get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(
      self
        .state
        .borrow()
        .shards
        .get(&shard)
        .and_then(|s| s.data.get(key).cloned()),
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
      .state
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .data
      .insert(key, val);
    Ok(())
  }

  async fn delete(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self
      .state
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .data
      .remove(&key);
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
    let mut st = self.state.borrow_mut();
    st.max_commit_items = st.max_commit_items.max(req.item_li.len());
    st.shards
      .entry(shard)
      .or_default()
      .staged
      .insert(req.txn_id, req.item_li);
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms.saturating_add(1),
      observed_log: 0,
    })
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let items = {
      let mut st = self.state.borrow_mut();
      st.shards
        .entry(shard)
        .or_default()
        .staged
        .remove(&req.txn_id)
        .unwrap_or_default()
    };
    let ts = HlcTs::new(req.commit_ms, req.commit_log);
    self.apply_items(shard, items, ts);
    Ok(KvTxnCommitResp {
      commit_ms: req.commit_ms,
      commit_log: req.commit_log,
    })
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self
      .state
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .staged
      .remove(&req.txn_id);
    Ok(())
  }

  async fn txn_status(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Ok(KvTxnStatusResp {
      status: 0,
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
    let mut st = self.state.borrow_mut();
    st.txn_get_calls += 1;
    let found = st
      .shards
      .get(&shard)
      .and_then(|s| s.data.get(&req.key).cloned());
    Ok(match found {
      Some(val) => KvTxnGetResp {
        state: TXN_GET_OK,
        found: true,
        val,
        ver_ms: 1,
        ver_log: 0,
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
    })
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.apply_items(shard, req.item_li, commit_ts);
    Ok(KvTxnCommitResp {
      commit_ms: commit_ts.physical_ms,
      commit_log: commit_ts.logical,
    })
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let st = self.state.borrow();
    let Some(sh) = st.shards.get(&shard) else {
      return Ok(KvTxnScanResp {
        state: TXN_SCAN_OK,
        item_li: Vec::new(),
        has_more: false,
        lock_key: Vec::new(),
        lock_txn_id: 0,
        lock_start_ms: 0,
        lock_start_log: 0,
        lock_primary: Vec::new(),
        lock_expire_ms: 0,
      });
    };
    let bounds = if req.end.is_empty() {
      sh.data
        .range::<[u8], _>((Bound::Included(req.start.as_slice()), Bound::Unbounded))
    } else {
      sh.data.range::<[u8], _>((
        Bound::Included(req.start.as_slice()),
        Bound::Excluded(req.end.as_slice()),
      ))
    };
    let lim = req.limit as usize;
    let mut rows: Vec<KvScanItem> = if req.reverse {
      bounds
        .rev()
        .take(lim + 1)
        .map(|(k, v)| KvScanItem {
          key: k.clone(),
          val: v.clone(),
        })
        .collect()
    } else {
      bounds
        .take(lim + 1)
        .map(|(k, v)| KvScanItem {
          key: k.clone(),
          val: v.clone(),
        })
        .collect()
    };
    let has_more = rows.len() > lim;
    if has_more {
      rows.truncate(lim);
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: rows,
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
    _epoch: Option<Epoch>,
    req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    let mut st = self.state.borrow_mut();
    let sh = st.shards.entry(shard).or_default();
    for k in req.key_li {
      sh.locks.insert(k);
    }
    Ok(KvTxnLockResp {
      lock_ms: 10,
      lock_log: 1,
    })
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    let mut st = self.state.borrow_mut();
    if st.fail_unlock_pess {
      return Err(KvRpcErr::Unavailable(Box::from("injected unlock failure")));
    }
    if let Some(sh) = st.shards.get_mut(&shard) {
      for k in &req.key_li {
        sh.locks.remove(k);
      }
    }
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    self.state.borrow_mut().txn_delete_range_calls += 1;
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    let st = self.state.borrow();
    let after = CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
    let mut events = Vec::new();
    let mut last_cursor = after;
    if let Some(sh) = st.shards.get(&shard) {
      for ev in &sh.cdc {
        let include = if req.include_same_ts {
          ev.commit_ts >= after.commit_ts && ev.cursor() > after
        } else {
          ev.cursor() > after
        };
        if include {
          last_cursor = ev.cursor();
          events.push(KvCdcEvent::from_spi(ev.clone()));
          if events.len() >= req.limit as usize {
            break;
          }
        }
      }
    }
    Ok(KvPollCdcResp {
      event_li: events,
      next_ms: last_cursor.commit_ts.physical_ms,
      next_log: last_cursor.commit_ts.logical,
      next_seq: last_cursor.seq,
      has_more: false,
      resolved_ms: last_cursor
        .commit_ts
        .physical_ms
        .max(after.commit_ts.physical_ms),
      resolved_log: last_cursor.commit_ts.logical,
    })
  }
}

async fn setup_backend(
  shard_cnt: u32,
  local: MockLocalStore,
) -> (NodeKvBackend, Vec<ShardFence>, JoinHandle<()>) {
  let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback,
    PlainCfg::new(DcidRoute::new(0, 2))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(10_000),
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
  for sid in 0..shard_cnt {
    let ver = topo.ver();
    let _ = topo
      .set_shard_override_at_ver(
        ShardId(u64::from(sid)),
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        ver,
      )
      .expect("override");
  }

  let router = ClusterRouter::new(NodeId(1), shard_cnt, topo).expect("router");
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
  let fences: Vec<ShardFence> = (0..shard_cnt)
    .map(|sid| ShardFence::new(ShardId(u64::from(sid)), NodeId(2), Epoch(1)))
    .collect();
  (backend, fences, srv_task)
}

#[hio::test]
async fn rv41_01_paged_delete_range_batch_get_scan_cdc_and_unlock_overflow() {
  let local = MockLocalStore::default();
  let (backend, fences, _srv) = setup_backend(20, local.clone()).await;

  let mut items = Vec::with_capacity(10_002);
  items.push(WriteItem {
    key: b"bulk0_keep_before".to_vec(),
    op: WriteOp::Put(b"keep0".to_vec()),
    cond: WriteCond::None,
  });
  items.push(WriteItem {
    key: b"bulk~_keep_after".to_vec(),
    op: WriteOp::Put(b"keep1".to_vec()),
    cond: WriteCond::None,
  });
  for i in 0..10_000_u32 {
    items.push(WriteItem {
      key: format!("bulk:{i:05}").into_bytes(),
      op: WriteOp::Put(format!("v:{i}").into_bytes()),
      cond: WriteCond::None,
    });
  }
  for chunk in items.chunks(512) {
    backend
      .write_batch(&fences, chunk, None)
      .await
      .expect("seed write_batch");
  }
  local.state.borrow_mut().max_commit_items = 0;

  let deleted = backend
    .delete_range(&fences, b"bulk:", b"bulk:~", None)
    .await
    .expect("paged delete_range");
  assert_eq!(deleted, 10_000);
  {
    let st = local.state.borrow();
    assert_eq!(
      st.txn_delete_range_calls, 0,
      "must not issue check_only=true preflight RPC"
    );
    assert!(
      st.max_commit_items <= 4096,
      "delete_range batch exceeded 4096 cap: {}",
      st.max_commit_items
    );
  }
  assert!(
    backend
      .scan(&KeyRange::forward(b"bulk:", b"bulk:~", 16), None, None)
      .await
      .expect("empty scan")
      .is_empty()
  );
  assert_eq!(
    backend
      .get(b"bulk0_keep_before", None, None)
      .await
      .expect("keep_before"),
    Some(b"keep0".to_vec())
  );
  assert_eq!(
    backend
      .get(b"bulk~_keep_after", None, None)
      .await
      .expect("keep_after"),
    Some(b"keep1".to_vec())
  );

  // Deduplicated cross-shard batch_get & RemoteKvTxn::batch_get / scan_into.
  let mut k_li = Vec::with_capacity(24);
  for i in 0..24_u32 {
    k_li.push(format!("bg:{i:02}").into_bytes());
  }
  let put_li: Vec<WriteItem> = k_li
    .iter()
    .enumerate()
    .map(|(idx, k)| WriteItem {
      key: k.clone(),
      op: WriteOp::Put(format!("val:{idx:02}").into_bytes()),
      cond: WriteCond::None,
    })
    .collect();
  backend
    .write_batch(&fences, &put_li, None)
    .await
    .expect("bg seed");

  local.state.borrow_mut().txn_get_calls = 0;
  let mut req_keys: Vec<&[u8]> = k_li.iter().map(Vec::as_slice).collect();
  req_keys.push(k_li[0].as_slice());
  req_keys.push(k_li[7].as_slice());
  let got = backend
    .batch_get(&req_keys, None, None)
    .await
    .expect("batch_get");
  assert_eq!(got.len(), 26);
  assert_eq!(got[0], got[24]);
  assert_eq!(got[7], got[25]);
  assert_eq!(local.state.borrow().txn_get_calls, 24);

  let mut batch = KvBatch::with_capacity(1024, 64);
  let st_rev = backend
    .scan_into(
      &KeyRange::reverse(b"bg:", b"bg:~", 5),
      None,
      &mut batch,
      None,
    )
    .await
    .expect("backend reverse scan_into");
  assert_eq!(st_rev, ScanStatus::More(ScanStop::Limit));
  let rev_keys: Vec<Vec<u8>> = batch.iter().map(|(k, _)| k.to_vec()).collect();
  assert_eq!(
    rev_keys,
    vec![
      b"bg:23".to_vec(),
      b"bg:22".to_vec(),
      b"bg:21".to_vec(),
      b"bg:20".to_vec(),
      b"bg:19".to_vec(),
    ]
  );

  let mut tx = backend.begin(None).await.expect("begin");
  tx.put(b"bg:01".to_vec(), b"overwritten".to_vec())
    .expect("put");
  tx.delete(b"bg:02".to_vec()).expect("del");
  tx.put(b"bg:025".to_vec(), b"inserted".to_vec())
    .expect("put_mid");
  let tx_got = tx
    .batch_get(&[b"bg:01", b"bg:02", b"bg:03"], None)
    .await
    .expect("tx batch_get");
  assert_eq!(
    tx_got,
    vec![
      Some(b"overwritten".to_vec()),
      None,
      Some(b"val:03".to_vec())
    ]
  );
  let st_tx = tx
    .scan_into(&KeyRange::forward(b"bg:00", b"bg:04", 10), &mut batch, None)
    .await
    .expect("tx scan_into");
  assert_eq!(st_tx, ScanStatus::Exhausted);
  type KvBytePair = (Vec<u8>, Vec<u8>);
  let tx_pairs: Vec<KvBytePair> = batch
    .iter()
    .map(|(k, v)| (k.to_vec(), v.to_vec()))
    .collect();
  assert_eq!(
    tx_pairs,
    vec![
      (b"bg:00".to_vec(), b"val:00".to_vec()),
      (b"bg:01".to_vec(), b"overwritten".to_vec()),
      (b"bg:025".to_vec(), b"inserted".to_vec()),
      (b"bg:03".to_vec(), b"val:03".to_vec()),
    ]
  );
  tx.rollback().await.expect("rollback");

  // Bounded multi-shard CDC across 20 shards (> MAX_SHARD_CONCURRENCY).
  let cdc = backend
    .poll_cdc(CdcCursor::ZERO, 128, None)
    .await
    .expect("poll_cdc");
  assert_eq!(cdc.event_li.len(), 128);

  // Background unlock queue overflow reports dropped_unlock_cnt and ExpBackoff drains once healthy.
  local.state.borrow_mut().fail_unlock_pess = true;
  let overflow_keys: Vec<Vec<u8>> = (0..4_100_u32)
    .map(|i| format!("ov:{i:04}").into_bytes())
    .collect();
  for chunk in overflow_keys.chunks(512) {
    let mut tx_ov = backend.begin(None).await.expect("begin ov");
    let refs: Vec<&[u8]> = chunk.iter().map(Vec::as_slice).collect();
    tx_ov
      .lock_keys(&refs, LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await
      .expect("lock chunk");
    drop(tx_ov);
  }
  assert!(backend.pending_unlock_cnt() <= 4096);
  assert!(
    backend.dropped_unlock_cnt() >= 4,
    "expected observable overflow count >= 4, got {}",
    backend.dropped_unlock_cnt()
  );

  local.state.borrow_mut().fail_unlock_pess = false;
  for _ in 0..40 {
    if backend.pending_unlock_cnt() == 0 {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(backend.pending_unlock_cnt(), 0);
}
