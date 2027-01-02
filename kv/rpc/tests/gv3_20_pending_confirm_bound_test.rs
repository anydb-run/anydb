//! GV3_20 tests for bounded deferred 2PC confirmations and non-blocking single-round flush.

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  CONFIRM_ALL_CONFIRMED, ClusterTxnCoord, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient,
  KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnConfirmShardsReq, KvTxnConfirmShardsResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
  TxnCommitCtx,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::PlatDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};

const NOW_MS: u64 = 10_000;
const PENDING_CAP: usize = 4096;

#[derive(Clone)]
struct FixedWall(Rc<Cell<u64>>);

impl WallClock for FixedWall {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Clone)]
struct ConfirmMockKv {
  fail_txn_id: Rc<Cell<u64>>,
  confirm_calls: Rc<RefCell<Vec<u64>>>,
}

impl ConfirmMockKv {
  fn new() -> Self {
    Self {
      fail_txn_id: Rc::new(Cell::new(0)),
      confirm_calls: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl KvLocalStore for ConfirmMockKv {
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
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    _val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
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
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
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
    Err(KvRpcErr::Internal("unused".into()))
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
    Err(KvRpcErr::Internal("unused".into()))
  }

  async fn txn_single_commit(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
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
    Err(KvRpcErr::Internal("unused".into()))
  }

  async fn txn_lock(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::Internal("unused".into()))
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
    Err(KvRpcErr::Internal("unused".into()))
  }

  async fn poll_cdc(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::Internal("unused".into()))
  }

  async fn txn_confirm_shards(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnConfirmShardsReq,
  ) -> Result<KvTxnConfirmShardsResp, KvRpcErr> {
    self.confirm_calls.borrow_mut().push(req.txn_id);
    if req.txn_id == self.fail_txn_id.get() {
      return Err(KvRpcErr::Internal("injected confirm failure".into()));
    }
    Ok(KvTxnConfirmShardsResp {
      status: CONFIRM_ALL_CONFIRMED,
      remaining_cnt: 0,
    })
  }
}

type Coord = ClusterTxnCoord<PlatDriver, ConfirmMockKv, FixedWall>;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn build_topo() -> TopoView {
  let mut topo = TopoView::default();
  let ep_set_res = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL);
  assert!(ep_set_res.is_ok());
  let Ok(ep_set) = ep_set_res else {
    return topo;
  };
  let joined = topo.join_member(NodeId(1), 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1));
  assert!(joined.is_ok());
  let activated = topo.activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2));
  assert!(activated.is_ok());
  for sid in 0..2_u64 {
    let ver = topo.ver();
    let overridden = topo.set_shard_override_at_ver(
      ShardId(sid),
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    );
    assert!(overridden.is_ok());
  }
  topo
}

struct Harness {
  coord: Coord,
  clock: Rc<HlcClock<FixedWall>>,
  client: Rc<KvRpcClient<PlatDriver, ConfirmMockKv>>,
  mock: ConfirmMockKv,
  keys: [Vec<u8>; 2],
  fences: Vec<ShardFence>,
}

fn build_harness(sequential: bool) -> Option<Harness> {
  let mock = ConfirmMockKv::new();
  let router = ClusterRouter::new(NodeId(1), 2, build_topo()).ok()?;
  let client = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    router,
    mock.clone(),
    Duration::from_secs(1),
    2,
  ));
  let now = Rc::new(Cell::new(NOW_MS));
  let clock = Rc::new(HlcClock::new(FixedWall(Rc::clone(&now)), 500).ok()?);
  let mut coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&clock), Rc::clone(&now));
  if sequential {
    coord = coord.with_next_txn_id(1);
  }
  let mut keys: [Vec<u8>; 2] = [Vec::new(), Vec::new()];
  let mut found = [false, false];
  for i in 0..4096_u32 {
    let key = format!("gv3_20_key_{i:04}").into_bytes();
    if let Ok(target) = client.route_key(&key, NOW_MS) {
      let slot = target.shard.0 as usize;
      if slot < 2 && !found[slot] {
        keys[slot] = key;
        found[slot] = true;
        if found[0] && found[1] {
          break;
        }
      }
    }
  }
  if !found[0] || !found[1] {
    return None;
  }
  let mut fences = Vec::new();
  for key in &keys {
    let target = client.route_key(key, NOW_MS).ok()?;
    let epoch = match target.shard_epoch {
      Some(epoch) => epoch,
      None => Epoch(1),
    };
    fences.push(ShardFence {
      shard: target.shard,
      owner: target.owner,
      epoch,
    });
  }
  Some(Harness {
    coord,
    clock,
    client,
    mock,
    keys,
    fences,
  })
}

async fn commit_once(h: &Harness) -> Option<u64> {
  let start_ts = h.clock.now().ok()?;
  let txn_id = h.coord.alloc_txn_id();
  let ctx = TxnCommitCtx {
    txn_id,
    start_ts,
    lock_ts_map: BTreeMap::new(),
    fence_li: h.fences.clone(),
    item_li: vec![
      WriteItem {
        key: h.keys[0].clone(),
        op: WriteOp::Put(b"v0".to_vec()),
        cond: WriteCond::None,
      },
      WriteItem {
        key: h.keys[1].clone(),
        op: WriteOp::Put(b"v1".to_vec()),
        cond: WriteCond::None,
      },
    ],
    txn_source: 0,
    deadline: None,
  };
  let res = h.coord.commit_items(ctx).await;
  if res.is_err() {
    return None;
  }
  Some(txn_id)
}

#[hio::test]
async fn gv3_20_100k_cross_shard_commits_keep_pending_queue_bounded() {
  let harness = build_harness(true);
  assert!(harness.is_some(), "local harness setup failed");
  let Some(h) = harness else {
    return;
  };
  for _ in 0..100_000_u32 {
    let committed = commit_once(&h).await;
    assert!(committed.is_some());
    assert!(h.coord.pending_confirm_cnt() <= PENDING_CAP);
  }
  assert_eq!(h.coord.pending_confirm_cnt(), PENDING_CAP);
  assert_eq!(
    h.coord.pending_confirm_evicted_cnt(),
    100_000 - PENDING_CAP as u64
  );
  assert_eq!(h.coord.cross_shard_2pc_cnt(), 100_000);
}

#[hio::test]
async fn gv3_20_single_round_flush_advances_past_failed_first_entry() {
  let harness = build_harness(true);
  assert!(harness.is_some(), "local harness setup failed");
  let Some(h) = harness else {
    return;
  };
  let first = commit_once(&h).await;
  assert!(first.is_some(), "first commit failed");
  let Some(txn1) = first else {
    return;
  };
  let second = commit_once(&h).await;
  assert!(second.is_some(), "second commit failed");
  let Some(txn2) = second else {
    return;
  };
  assert_ne!(txn1, txn2);
  assert_eq!(h.coord.pending_confirm_cnt(), 2);

  h.mock.fail_txn_id.set(txn1);
  let budget = h.client.call_budget(None);
  assert!(budget.is_ok(), "budget allocation failed");
  let Ok(budget) = budget else {
    return;
  };
  let first_round = h.coord.flush_pending_confirmations(budget).await;
  assert!(first_round.is_err());
  assert_eq!(h.coord.pending_confirm_cnt(), 1);
  assert_eq!(*h.mock.confirm_calls.borrow(), vec![txn1, txn2]);

  h.mock.fail_txn_id.set(0);
  let budget = h.client.call_budget(None);
  assert!(budget.is_ok(), "budget allocation failed");
  let Ok(budget) = budget else {
    return;
  };
  let second_round = h.coord.flush_pending_confirmations(budget).await;
  assert!(second_round.is_ok());
  assert_eq!(h.coord.pending_confirm_cnt(), 0);
  assert_eq!(*h.mock.confirm_calls.borrow(), vec![txn1, txn2, txn1]);
}
