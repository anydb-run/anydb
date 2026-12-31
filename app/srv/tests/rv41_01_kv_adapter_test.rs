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
  KV_WIRE_VERSION, KvCdcEvent, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq,
  KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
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
  txn_batch_get_calls: usize,
  txn_batch_get_leased_calls: usize,
  txn_batch_get_keys: usize,
  txn_scan_calls: usize,
  txn_scan_leased_calls: usize,
  reader_register_calls: usize,
  last_batch_get_ts: Option<(u64, u32)>,
  last_scan_ts: Option<(u64, u32)>,
  max_commit_items: usize,
  fail_unlock_pess: bool,
  cdc_seq: u64,
}

#[derive(Clone, Default)]
struct MockLocalStore {
  state: Rc<RefCell<MockClusterState>>,
}

type Sh = ShardId;
type Ep = Option<Epoch>;
type Dl = Option<DeadlineMs>;
type R<T> = Result<T, KvRpcErr>;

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
        start_ts: ts,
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
  fn read_batch_items(
    &self,
    shard: Sh,
    key_li: &[Vec<u8>],
    leased: bool,
  ) -> R<Vec<KvTxnBatchGetItem>> {
    let mut st = self.state.borrow_mut();
    if leased {
      st.txn_batch_get_leased_calls += 1;
    } else {
      st.txn_batch_get_calls += 1;
    }
    st.txn_batch_get_keys += key_li.len();
    let mut out = Vec::with_capacity(key_li.len());
    for (idx, key) in key_li.iter().enumerate() {
      let slot = u32::try_from(idx)
        .map_err(|_| KvRpcErr::Internal("batch_get key list too large".into()))?;
      let found = st.shards.get(&shard).and_then(|s| s.data.get(key).cloned());
      out.push(KvTxnBatchGetItem {
        idx: slot,
        found: found.is_some(),
        val: found.unwrap_or_default(),
        ver_ms: 1,
        ver_log: 0,
      });
    }
    Ok(out)
  }

  fn reset_read_stats(&self) {
    let mut st = self.state.borrow_mut();
    st.txn_get_calls = 0;
    st.txn_batch_get_calls = 0;
    st.txn_batch_get_leased_calls = 0;
    st.txn_batch_get_keys = 0;
    st.txn_scan_calls = 0;
    st.txn_scan_leased_calls = 0;
    st.reader_register_calls = 0;
    st.last_batch_get_ts = None;
    st.last_scan_ts = None;
  }

  fn run_scan(&self, shard: Sh, req: KvTxnScanReq, leased: bool) -> R<KvTxnScanResp> {
    let mut st = self.state.borrow_mut();
    if leased {
      st.txn_scan_leased_calls += 1;
    } else {
      st.txn_scan_calls += 1;
    }
    st.last_scan_ts = Some((req.read_ms, req.read_log));
    let mk_resp = |item_li, has_more| {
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
    };
    let Some(sh) = st.shards.get(&shard) else {
      return mk_resp(Vec::new(), false);
    };
    let end = if req.end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(req.end.as_slice())
    };
    let bounds = sh
      .data
      .range::<[u8], _>((Bound::Included(req.start.as_slice()), end));
    let lim = req.limit as usize;
    let key_only = req.key_only;
    let to_item = |(k, v): (&Vec<u8>, &Vec<u8>)| KvScanItem {
      key: k.clone(),
      val: if key_only { Vec::new() } else { v.clone() },
    };
    let mut rows: Vec<KvScanItem> = if req.reverse {
      bounds.rev().take(lim + 1).map(to_item).collect()
    } else {
      bounds.take(lim + 1).map(to_item).collect()
    };
    let has_more = rows.len() > lim;
    rows.truncate(lim);
    mk_resp(rows, has_more)
  }
}

impl KvLocalStore for MockLocalStore {
  async fn get(&self, shard: Sh, _ep: Ep, key: &[u8]) -> R<Option<Vec<u8>>> {
    let st = self.state.borrow();
    Ok(st.shards.get(&shard).and_then(|s| s.data.get(key).cloned()))
  }

  async fn put(&self, shard: Sh, _ep: Ep, key: Vec<u8>, val: Vec<u8>) -> R<()> {
    let mut st = self.state.borrow_mut();
    st.shards.entry(shard).or_default().data.insert(key, val);
    Ok(())
  }

  async fn delete(&self, shard: Sh, _ep: Ep, key: Vec<u8>) -> R<()> {
    let mut st = self.state.borrow_mut();
    st.shards.entry(shard).or_default().data.remove(&key);
    Ok(())
  }

  async fn scan(&self, _sh: Sh, _ep: Ep, _req: &KvScanReq) -> R<Vec<KvScanItem>> {
    Ok(Vec::new())
  }

  async fn txn_prepare(&self, shard: Sh, _ep: Ep, req: KvTxnPrepareReq) -> R<KvTxnPrepareResp> {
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

  async fn txn_commit(&self, shard: Sh, _ep: Ep, req: KvTxnCommitReq) -> R<KvTxnCommitResp> {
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

  async fn txn_abort(&self, shard: Sh, _ep: Ep, req: KvTxnAbortReq) -> R<()> {
    let mut st = self.state.borrow_mut();
    st.shards
      .entry(shard)
      .or_default()
      .staged
      .remove(&req.txn_id);
    Ok(())
  }

  async fn txn_status(&self, _sh: Sh, _ep: Ep, _req: KvTxnStatusReq) -> R<KvTxnStatusResp> {
    Ok(KvTxnStatusResp {
      status: 0,
      commit_ms: 0,
      commit_log: 0,
      expire_ms: 0,
      hlc_now_ms: 0,
      primary_key: Vec::new(),
    })
  }

  async fn txn_unlock(&self, _sh: Sh, _ep: Ep, _req: KvTxnUnlockReq) -> R<()> {
    Ok(())
  }

  async fn txn_get(&self, shard: Sh, _ep: Ep, req: KvTxnGetReq) -> R<KvTxnGetResp> {
    let mut st = self.state.borrow_mut();
    st.txn_get_calls += 1;
    let found = st
      .shards
      .get(&shard)
      .and_then(|s| s.data.get(&req.key).cloned());
    Ok(KvTxnGetResp {
      state: TXN_GET_OK,
      found: found.is_some(),
      val: found.unwrap_or_default(),
      ver_ms: 1,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_batch_get(&self, shard: Sh, _ep: Ep, req: KvTxnBatchGetReq) -> R<KvTxnBatchGetResp> {
    self.state.borrow_mut().last_batch_get_ts = Some((req.read_ms, req.read_log));
    Ok(KvTxnBatchGetResp {
      item_li: self.read_batch_items(shard, &req.key_li, false)?,
      lock_li: Vec::new(),
    })
  }

  async fn txn_single_commit(
    &self,
    shard: Sh,
    _ep: Ep,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> R<KvTxnCommitResp> {
    self.apply_items(shard, req.item_li, commit_ts);
    Ok(KvTxnCommitResp {
      commit_ms: commit_ts.physical_ms,
      commit_log: commit_ts.logical,
    })
  }

  async fn txn_scan(&self, shard: Sh, _ep: Ep, req: KvTxnScanReq) -> R<KvTxnScanResp> {
    self.run_scan(shard, req, false)
  }

  async fn txn_lock(&self, shard: Sh, _ep: Ep, req: KvTxnLockReq, _dl: Dl) -> R<KvTxnLockResp> {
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

  async fn txn_unlock_pess(&self, shard: Sh, _ep: Ep, req: KvTxnUnlockPessReq) -> R<()> {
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
    _sh: Sh,
    _ep: Ep,
    _req: KvTxnDeleteRangeReq,
  ) -> R<KvTxnDeleteRangeResp> {
    self.state.borrow_mut().txn_delete_range_calls += 1;
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(&self, shard: Sh, _ep: Ep, req: KvPollCdcReq) -> R<KvPollCdcResp> {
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

  async fn reader_register(&self, shard: Sh, ep: Ep, req: KvReaderRegReq) -> R<KvReaderLease> {
    check_shard(req.shard_id, shard)?;
    self.state.borrow_mut().reader_register_calls += 1;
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

  async fn reader_renew(&self, shard: Sh, _ep: Ep, req: KvReaderRenewReq) -> R<KvReaderLease> {
    check_shard(req.lease.shard_id, shard)?;
    Ok(req.lease)
  }

  async fn reader_release(&self, shard: Sh, _ep: Ep, req: KvReaderReleaseReq) -> R<()> {
    check_shard(req.lease.shard_id, shard)?;
    Ok(())
  }

  async fn txn_get_leased(&self, shard: Sh, ep: Ep, req: KvTxnGetLeasedReq) -> R<KvTxnGetResp> {
    check_shard(req.lease.shard_id, shard)?;
    let get_req = KvTxnGetReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: Some(req.lease.epoch),
      key: req.key,
      read_ms: req.lease.read_ms,
      read_log: req.lease.read_log,
    };
    self.txn_get(shard, ep, get_req).await
  }

  async fn txn_batch_get_leased(
    &self,
    shard: Sh,
    _ep: Ep,
    req: KvTxnBatchGetLeasedReq,
  ) -> R<KvTxnBatchGetLeasedResp> {
    check_shard(req.lease.shard_id, shard)?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: self.read_batch_items(shard, &req.key_li, true)?,
      lock_li: Vec::new(),
    })
  }

  async fn txn_scan_leased(&self, shard: Sh, _ep: Ep, req: KvTxnScanLeasedReq) -> R<KvTxnScanResp> {
    check_shard(req.lease.shard_id, shard)?;
    let scan_req = KvTxnScanReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: Some(req.lease.epoch),
      start: req.start,
      end: req.end,
      reverse: req.reverse,
      key_only: req.key_only,
      limit: req.limit,
      read_ms: req.lease.read_ms,
      read_log: req.lease.read_log,
    };
    self.run_scan(shard, scan_req, true)
  }
}

fn check_shard(actual: u64, shard: Sh) -> R<()> {
  (actual == shard.0)
    .then_some(())
    .ok_or(KvRpcErr::SnapshotTooOld)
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
  let ov = OwnerOverride {
    owner: NodeId(2),
    epoch: Epoch(1),
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  for sid in 0..shard_cnt {
    let ver = topo.ver();
    let _ = topo
      .set_shard_override_at_ver(ShardId(u64::from(sid)), ov, ver)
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

  let put_item = |key: Vec<u8>, val: Vec<u8>| WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  let mut items = Vec::with_capacity(10_002);
  items.push(put_item(b"bulk0_keep_before".to_vec(), b"keep0".to_vec()));
  items.push(put_item(b"bulk~_keep_after".to_vec(), b"keep1".to_vec()));
  for i in 0..10_000_u32 {
    items.push(put_item(
      format!("bulk:{i:05}").into_bytes(),
      format!("v:{i}").into_bytes(),
    ));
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
  let k_li: Vec<Vec<u8>> = (0..24_u32)
    .map(|i| format!("bg:{i:02}").into_bytes())
    .collect();
  let put_li: Vec<WriteItem> = k_li
    .iter()
    .enumerate()
    .map(|(idx, k)| put_item(k.clone(), format!("val:{idx:02}").into_bytes()))
    .collect();
  let hist_ts = backend
    .write_batch(&fences, &put_li, None)
    .await
    .expect("bg seed");

  let assert_batch_stats = |batch_calls: usize,
                            leased_calls: usize,
                            reg_calls: usize,
                            ts: Option<(u64, u32)>,
                            keys: usize| {
    let st = local.state.borrow();
    assert_eq!(st.txn_get_calls, 0);
    assert_eq!(st.txn_batch_get_calls, batch_calls);
    assert_eq!(st.txn_batch_get_leased_calls, leased_calls);
    assert_eq!(st.reader_register_calls, reg_calls);
    assert_eq!(st.last_batch_get_ts, ts);
    assert_eq!(st.txn_batch_get_keys, keys);
  };

  // Single-shard unpinned batch_get stays on the 1-RPC LATEST fast path.
  local.reset_read_stats();
  let single_got = backend
    .batch_get(&[k_li[0].as_slice(), k_li[0].as_slice()], None, None)
    .await
    .expect("single-shard latest batch_get");
  assert_eq!(
    single_got,
    vec![Some(b"val:00".to_vec()), Some(b"val:00".to_vec())]
  );
  assert_batch_stats(1, 0, 0, Some((u64::MAX, u32::MAX)), 1);

  // Multi-shard unpinned batch_get pins a fresh HLC snapshot on the leased path.
  local.reset_read_stats();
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
  let expected_shards: BTreeSet<ShardId> = k_li
    .iter()
    .filter_map(|k| backend.shard_fence(k).ok().map(|f| f.shard))
    .collect();
  assert_batch_stats(0, expected_shards.len(), expected_shards.len(), None, 24);

  local.reset_read_stats();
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
  let rev_keys: Vec<&[u8]> = batch.iter().map(|(k, _)| k).collect();
  let want_rev: [&[u8]; 5] = [b"bg:23", b"bg:22", b"bg:21", b"bg:20", b"bg:19"];
  assert_eq!(rev_keys, want_rev);
  let scanned = backend
    .scan(&KeyRange::forward(b"bg:", b"bg:~", 4), None, None)
    .await
    .expect("backend latest scan");
  assert_eq!(scanned.len(), 4);
  {
    let st = local.state.borrow();
    assert!(st.txn_scan_calls >= 2);
    assert_eq!(st.txn_scan_leased_calls, 0);
    assert_eq!(st.reader_register_calls, 0);
    assert_eq!(st.last_scan_ts, Some((u64::MAX, u32::MAX)));
  }

  // Explicit historical read_ts stays on the leased path for batch_get, scan, and scan_into.
  local.reset_read_stats();
  let got_hist = backend
    .batch_get(&req_keys, Some(hist_ts), None)
    .await
    .expect("historical batch_get");
  assert_eq!(got_hist, got);
  let scan_hist = backend
    .scan(&KeyRange::forward(b"bg:", b"bg:~", 4), Some(hist_ts), None)
    .await
    .expect("historical scan");
  assert_eq!(scan_hist, scanned);
  let st_hist = backend
    .scan_into(
      &KeyRange::reverse(b"bg:", b"bg:~", 5),
      Some(hist_ts),
      &mut batch,
      None,
    )
    .await
    .expect("historical scan_into");
  assert_eq!(st_hist, ScanStatus::More(ScanStop::Limit));
  {
    let st = local.state.borrow();
    assert_eq!(st.txn_batch_get_calls, 0);
    assert_eq!(st.txn_batch_get_leased_calls, expected_shards.len());
    assert_eq!(st.txn_scan_calls, 0);
    assert!(st.txn_scan_leased_calls >= 2);
    assert!(st.reader_register_calls > 0);
    assert_eq!(
      st.last_scan_ts,
      Some((hist_ts.physical_ms, hist_ts.logical))
    );
  }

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
    [
      Some(b"overwritten".as_slice()),
      None,
      Some(b"val:03".as_slice())
    ]
    .map(|v| v.map(<[u8]>::to_vec))
  );
  let st_tx = tx
    .scan_into(&KeyRange::forward(b"bg:00", b"bg:04", 10), &mut batch, None)
    .await
    .expect("tx scan_into");
  assert_eq!(st_tx, ScanStatus::Exhausted);
  let tx_pairs: Vec<(&[u8], &[u8])> = batch.iter().collect();
  let want_pairs: [(&[u8], &[u8]); 4] = [
    (b"bg:00", b"val:00"),
    (b"bg:01", b"overwritten"),
    (b"bg:025", b"inserted"),
    (b"bg:03", b"val:03"),
  ];
  assert_eq!(tx_pairs, want_pairs);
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
