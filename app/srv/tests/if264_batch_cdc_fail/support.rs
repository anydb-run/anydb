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
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, KvErr, ShardFence};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  kv_remote::RemoteKvStore as GenericRemoteKvStore,
};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

pub(super) const SHARD_CNT: u32 = 20;
const DELAY_STEP_MS: u64 = 3;

#[derive(Default)]
pub(super) struct ShardState {
  pub(super) data: BTreeMap<Vec<u8>, Vec<u8>>,
  staged: BTreeMap<u64, Vec<KvTxnPrepareItem>>,
  pub(super) cdc: Vec<CdcEvent>,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum FaultKind {
  Unavailable,
  Internal,
}

impl FaultKind {
  fn rpc_err(self, op: &str) -> KvRpcErr {
    let msg: Box<str> = format!("injected {op} failure").into();
    match self {
      Self::Unavailable => KvRpcErr::Unavailable(msg),
      Self::Internal => KvRpcErr::Internal(msg),
    }
  }

  pub(super) fn matches(self, err: &KvErr) -> bool {
    matches!(
      (self, err),
      (Self::Unavailable, KvErr::Unavailable(_)) | (Self::Internal, KvErr::Internal(_))
    )
  }
}

#[derive(Default)]
pub(super) struct MockClusterState {
  pub(super) shards: BTreeMap<ShardId, ShardState>,
  pub(super) txn_get_calls: usize,
  pub(super) txn_batch_get_calls: usize,
  pub(super) txn_batch_get_leased_calls: usize,
  pub(super) txn_batch_get_keys: usize,
  cdc_seq: u64,
  pub(super) txn_get_fault: Option<(ShardId, FaultKind)>,
  pub(super) poll_cdc_fault: Option<(ShardId, FaultKind)>,
  pub(super) cdc_panic_shard: Option<ShardId>,
  pub(super) cdc_delay_ms: BTreeMap<ShardId, u64>,
  pub(super) txn_get_delay_ms: BTreeMap<ShardId, u64>,
  pub(super) cdc_done_order: Vec<ShardId>,
}

impl MockClusterState {
  pub(super) fn reset_batch_counts(&mut self) {
    self.txn_get_calls = 0;
    self.txn_batch_get_calls = 0;
    self.txn_batch_get_leased_calls = 0;
    self.txn_batch_get_keys = 0;
  }
}

#[derive(Clone, Default)]
pub(super) struct MockLocalStore {
  pub(super) state: Rc<RefCell<MockClusterState>>,
}

type Sh = ShardId;
type Ep = Option<Epoch>;
type Dl = Option<DeadlineMs>;
type R<T> = Result<T, KvRpcErr>;

impl MockLocalStore {
  fn apply_items(&self, shard: ShardId, items: Vec<KvTxnPrepareItem>, ts: HlcTs) {
    let mut st = self.state.borrow_mut();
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
        val: (op == CdcOp::Put).then_some(item.val),
        op,
        txn_source: 0,
      });
    }
  }

  async fn await_read_gate(&self, shard: Sh, op: &str) -> R<()> {
    let (delay_ms, fault) = {
      let st = self.state.borrow();
      (
        st.txn_get_delay_ms.get(&shard).copied().unwrap_or(0),
        st.txn_get_fault,
      )
    };
    if let Some((fault_shard, kind)) = fault
      && fault_shard == shard
    {
      return Err(kind.rpc_err(op));
    }
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
    Ok(())
  }

  async fn read_batch(
    &self,
    shard: Sh,
    key_li: &[Vec<u8>],
    leased: bool,
  ) -> R<Vec<KvTxnBatchGetItem>> {
    let op = if leased {
      "txn_batch_get_leased"
    } else {
      "txn_batch_get"
    };
    self.await_read_gate(shard, op).await?;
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
}

fn txn_get_resp(found: Option<Vec<u8>>) -> KvTxnGetResp {
  KvTxnGetResp {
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
  }
}

fn check_shard(actual: u64, shard: Sh) -> R<()> {
  (actual == shard.0)
    .then_some(())
    .ok_or(KvRpcErr::SnapshotTooOld)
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
    let sh = st.shards.entry(shard).or_default();
    sh.staged.insert(req.txn_id, req.item_li);
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms.saturating_add(1),
      observed_log: 0,
    })
  }

  async fn txn_commit(&self, shard: Sh, _ep: Ep, req: KvTxnCommitReq) -> R<KvTxnCommitResp> {
    let items = self
      .state
      .borrow_mut()
      .shards
      .entry(shard)
      .or_default()
      .staged
      .remove(&req.txn_id)
      .unwrap_or_default();
    self.apply_items(shard, items, HlcTs::new(req.commit_ms, req.commit_log));
    Ok(KvTxnCommitResp {
      commit_ms: req.commit_ms,
      commit_log: req.commit_log,
    })
  }

  async fn txn_abort(&self, shard: Sh, _ep: Ep, req: KvTxnAbortReq) -> R<()> {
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
    self.await_read_gate(shard, "txn_get").await?;
    let mut st = self.state.borrow_mut();
    st.txn_get_calls += 1;
    let found = st
      .shards
      .get(&shard)
      .and_then(|s| s.data.get(&req.key).cloned());
    Ok(txn_get_resp(found))
  }

  async fn txn_batch_get(&self, shard: Sh, _ep: Ep, req: KvTxnBatchGetReq) -> R<KvTxnBatchGetResp> {
    Ok(KvTxnBatchGetResp {
      item_li: self.read_batch(shard, &req.key_li, false).await?,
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

  async fn txn_scan(&self, _sh: Sh, _ep: Ep, _req: KvTxnScanReq) -> R<KvTxnScanResp> {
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

  async fn txn_lock(&self, _sh: Sh, _ep: Ep, _req: KvTxnLockReq, _dl: Dl) -> R<KvTxnLockResp> {
    Ok(KvTxnLockResp {
      lock_ms: 10,
      lock_log: 1,
    })
  }

  async fn txn_unlock_pess(&self, _sh: Sh, _ep: Ep, _req: KvTxnUnlockPessReq) -> R<()> {
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    _sh: Sh,
    _ep: Ep,
    _req: KvTxnDeleteRangeReq,
  ) -> R<KvTxnDeleteRangeResp> {
    Ok(KvTxnDeleteRangeResp { deleted: 0 })
  }

  async fn poll_cdc(&self, shard: Sh, _ep: Ep, req: KvPollCdcReq) -> R<KvPollCdcResp> {
    let (delay_ms, panic_shard, fault) = {
      let st = self.state.borrow();
      let delay_ms = st.cdc_delay_ms.get(&shard).copied().unwrap_or(0);
      (delay_ms, st.cdc_panic_shard, st.poll_cdc_fault)
    };
    if let Some((fault_shard, kind)) = fault
      && fault_shard == shard
    {
      return Err(kind.rpc_err("poll_cdc"));
    }
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
    if panic_shard == Some(shard) {
      panic!("injected poll_cdc panic on shard {}", shard.0);
    }
    let mut st = self.state.borrow_mut();
    st.cdc_done_order.push(shard);
    let after = CdcCursor::new(HlcTs::new(req.after_ms, req.after_log), req.after_seq);
    let mut events = Vec::new();
    let mut last_cursor = after;
    let resolved_ts = st
      .shards
      .values()
      .flat_map(|s| &s.cdc)
      .fold(after.commit_ts, |acc, ev| acc.max(ev.commit_ts));
    if let Some(shard_state) = st.shards.get(&shard) {
      for ev in &shard_state.cdc {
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
      resolved_ms: resolved_ts.physical_ms,
      resolved_log: resolved_ts.logical,
    })
  }

  async fn reader_register(&self, shard: Sh, ep: Ep, req: KvReaderRegReq) -> R<KvReaderLease> {
    check_shard(req.shard_id, shard)?;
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
      item_li: self.read_batch(shard, &req.key_li, true).await?,
      lock_li: Vec::new(),
    })
  }

  async fn txn_scan_leased(&self, shard: Sh, ep: Ep, req: KvTxnScanLeasedReq) -> R<KvTxnScanResp> {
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
    self.txn_scan(shard, ep, scan_req).await
  }
}

fn make_topo(node: NodeId, shard_cnt: u32, addr: SocketAddr) -> TopoView {
  let mut topo = TopoView::default();
  let ep_set = single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("ep set");
  topo
    .join_member(node, 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
    .expect("join member");
  topo
    .activate_member(node, 1, NodeRoleMask::DATA, DeadlineMs(2))
    .expect("activate member");
  for sid in 0..shard_cnt {
    let ver = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(u64::from(sid)),
        OwnerOverride {
          owner: node,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        ver,
      )
      .expect("set shard override");
  }
  topo
}

pub(super) fn setup_local_cdc(
  local: MockLocalStore,
  shard_cnt: u32,
) -> GenericRemoteKvStore<MockLocalStore> {
  let topo = make_topo(
    NodeId(1),
    shard_cnt,
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40_001),
  );
  let router = ClusterRouter::new(NodeId(1), shard_cnt, topo).expect("local router");
  let client: Rc<KvRpcClient<PlatDriver, MockLocalStore>> =
    Rc::new(KvRpcClient::new(router, local, Duration::from_secs(2), 1));
  GenericRemoteKvStore::<MockLocalStore>::new(client).expect("local remote store")
}

pub(super) async fn setup_backend(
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
  let topo = make_topo(NodeId(2), shard_cnt, srv_addr);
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
  let fences = (0..shard_cnt)
    .map(|sid| ShardFence::new(ShardId(u64::from(sid)), NodeId(2), Epoch(1)))
    .collect();
  (backend, fences, srv_task)
}

pub(super) fn stagger_per_shard_delay(local: &MockLocalStore, shard_cnt: u32) {
  let mut st = local.state.borrow_mut();
  st.cdc_delay_ms.clear();
  st.txn_get_delay_ms.clear();
  for sid in 0..shard_cnt {
    let delay_ms = u64::from(shard_cnt.saturating_sub(1).saturating_sub(sid)) * DELAY_STEP_MS;
    let shard = ShardId(u64::from(sid));
    st.cdc_delay_ms.insert(shard, delay_ms);
    st.txn_get_delay_ms.insert(shard, delay_ms);
  }
}

pub(super) fn seed_local_cdc(local: &MockLocalStore, shard_cnt: u32) -> Vec<CdcEvent> {
  let mut events = Vec::with_capacity(shard_cnt as usize);
  let mut st = local.state.borrow_mut();
  for sid in 0..shard_cnt {
    let event = CdcEvent {
      start_ts: HlcTs::new(1_000 + u64::from(sid), 0),
      commit_ts: HlcTs::new(1_000 + u64::from(sid), 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: format!("cdc:{sid:02}").into_bytes(),
      val: Some(format!("cv:{sid:02}").into_bytes()),
    };
    let sh = st.shards.entry(ShardId(u64::from(sid))).or_default();
    sh.cdc.push(event.clone());
    events.push(event);
  }
  events
}
