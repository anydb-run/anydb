//! Regression tests for GV5_32 `M_TXN_MULTI_BATCH_GET` shard bounds,
//! terminal error propagation, and fail-closed route fallback.

#[path = "support/net.rs"]
mod net;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, ERR_INTERNAL, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp,
  KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnBatchGetItem,
  KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, MAX_MULTI_BATCH_GET_SHARDS, SVC_KV,
  TXN_GET_OK, TXN_SCAN_OK, TXN_STATUS_COMMITTED, decode_err, encode_err,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, send_rpc_err,
};
use hlc_clock::{HlcClock, HlcTs, WallClock};
use net::loopback;

const M_TXN_BATCH_GET: u32 = 25;
const M_TXN_MULTI_BATCH_GET: u32 = 28;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct WireShardBatchGet {
  shard_id: u64,
  epoch: Option<u64>,
  key_li: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct WireMultiBatchGetReq {
  wire_ver: u16,
  read_ms: u64,
  read_log: u32,
  shard_li: Vec<WireShardBatchGet>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct WireShardBatchGetResp {
  shard_id: u64,
  err_code: u16,
  err_msg: String,
  item_li: Vec<KvTxnBatchGetItem>,
  lock_li: Vec<KvTxnBatchGetLock>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct WireMultiBatchGetResp {
  shard_li: Vec<WireShardBatchGetResp>,
}

type OnBatchFn = Rc<RefCell<Option<Box<dyn FnMut()>>>>;

#[derive(Clone, Default)]
struct SpyStore {
  batch_calls: Rc<RefCell<Vec<ShardId>>>,
  stale_once: Rc<Cell<bool>>,
  on_stale: OnBatchFn,
}

macro_rules! stub_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty => $body:expr);+ $(;)?) => {$(
    async fn $name(&self, $($arg: $ty),*) -> Result<$ret, KvRpcErr> { $body }
  )+};
}

impl KvLocalStore for SpyStore {
  stub_kv!(
    get(_s: ShardId, _e: Option<Epoch>, _k: &[u8]) -> Option<Vec<u8>> => Ok(None);
    put(_s: ShardId, _e: Option<Epoch>, _k: Vec<u8>, _v: Vec<u8>) -> () => Ok(());
    delete(_s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> () => Ok(());
    scan(_s: ShardId, _e: Option<Epoch>, _r: &KvScanReq) -> Vec<KvScanItem> => Ok(Vec::new());
    txn_prepare(_s: ShardId, _e: Option<Epoch>, r: KvTxnPrepareReq) -> KvTxnPrepareResp =>
      Ok(KvTxnPrepareResp { observed_ms: r.start_ms, observed_log: r.start_log });
    txn_commit(_s: ShardId, _e: Option<Epoch>, r: KvTxnCommitReq) -> KvTxnCommitResp =>
      Ok(KvTxnCommitResp { commit_ms: r.commit_ms, commit_log: r.commit_log });
    txn_abort(_s: ShardId, _e: Option<Epoch>, _r: KvTxnAbortReq) -> () => Ok(());
    txn_status(_s: ShardId, _e: Option<Epoch>, _r: KvTxnStatusReq) -> KvTxnStatusResp =>
      Ok(KvTxnStatusResp {
        status: TXN_STATUS_COMMITTED,
        commit_ms: 1,
        commit_log: 0,
        expire_ms: 0,
        hlc_now_ms: 10,
        primary_key: Vec::new(),
      });
    txn_unlock(_s: ShardId, _e: Option<Epoch>, _r: KvTxnUnlockReq) -> () => Ok(());
    txn_get(_s: ShardId, _e: Option<Epoch>, _r: KvTxnGetReq) -> KvTxnGetResp =>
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
      });
    txn_single_commit(_s: ShardId, _e: Option<Epoch>, _r: KvTxnPrepareReq, ts: HlcTs) -> KvTxnCommitResp =>
      Ok(KvTxnCommitResp { commit_ms: ts.physical_ms, commit_log: ts.logical });
    txn_scan(_s: ShardId, _e: Option<Epoch>, _r: KvTxnScanReq) -> KvTxnScanResp =>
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
      });
    txn_lock(_s: ShardId, _e: Option<Epoch>, _r: KvTxnLockReq, _d: Option<DeadlineMs>) -> KvTxnLockResp =>
      Ok(KvTxnLockResp { lock_ms: 1, lock_log: 0 });
    txn_unlock_pess(_s: ShardId, _e: Option<Epoch>, _r: KvTxnUnlockPessReq) -> () => Ok(());
    txn_delete_range(_s: ShardId, _e: Option<Epoch>, _r: KvTxnDeleteRangeReq) -> KvTxnDeleteRangeResp =>
      Ok(KvTxnDeleteRangeResp { deleted: 0 });
    poll_cdc(_s: ShardId, _e: Option<Epoch>, _r: KvPollCdcReq) -> KvPollCdcResp =>
      Ok(KvPollCdcResp {
        event_li: Vec::new(), next_ms: 0, next_log: 0, next_seq: 0,
        has_more: false, resolved_ms: 0, resolved_log: 0,
      });
  );

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    self.batch_calls.borrow_mut().push(shard);
    if shard == ShardId(1) && self.stale_once.replace(false) {
      if let Some(cb) = self.on_stale.borrow_mut().as_mut() {
        cb();
      }
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: Epoch(2),
        hint_owner: None,
      });
    }
    let item_li = (0..req.key_li.len())
      .map(|i| KvTxnBatchGetItem {
        idx: i as u32,
        found: false,
        val: Vec::new(),
        ver_ms: 0,
        ver_log: 0,
      })
      .collect();
    Ok(KvTxnBatchGetResp {
      item_li,
      lock_li: Vec::new(),
    })
  }
}

fn bind_ep(id: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
  )?)
}

fn build_topo(
  owners: &[(u64, NodeId, Epoch)],
  down_node: Option<NodeId>,
) -> Result<TopoView, Box<dyn Error>> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    if down_node != Some(id) {
      topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
    }
  }
  for &(sid, owner, epoch) in owners {
    let ver = topo.ver();
    topo.set_shard_override_at_ver(
      ShardId(sid),
      OwnerOverride {
        owner,
        epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    )?;
  }
  Ok(topo)
}

fn find_key(
  client: &KvRpcClient<PlatDriver, SpyStore>,
  shard: ShardId,
  prefix: &str,
  now_ms: u64,
) -> Result<Vec<u8>, Box<dyn Error>> {
  if prefix.as_bytes().first() == Some(&COLOCATION_KEY_TAG) {
    return Err("reserved colocation prefix".into());
  }
  for seq in 0..4096_u32 {
    let key = format!("{prefix}-{seq:04}").into_bytes();
    if client.route_key(&key, now_ms)?.shard == shard {
      return Ok(key);
    }
  }
  Err("missing shard key".into())
}

#[hio::test]
async fn gv5_32_multi_batch_rejects_over_shard_limit_even_with_empty_keys()
-> Result<(), Box<dyn Error>> {
  let store2 = SpyStore::default();
  let ep2 = bind_ep(61)?;
  let addr2: SocketAddr = ep2.local_addr()?;
  let srv_task: JoinHandle<()> = spawn_local(async move {
    let _ = KvRpcServer::new(ep2, store2).serve().await;
  });
  let raw_cli = RpcClient::new(bind_ep(62)?.connect(addr2).await?);
  let req = WireMultiBatchGetReq {
    wire_ver: KV_WIRE_VERSION,
    read_ms: 100,
    read_log: 0,
    shard_li: (0..=MAX_MULTI_BATCH_GET_SHARDS as u64)
      .map(|sid| WireShardBatchGet {
        shard_id: sid,
        epoch: Some(1),
        key_li: Vec::new(),
      })
      .collect(),
  };
  let err = raw_cli
    .unary::<_, WireMultiBatchGetResp>(SVC_KV, M_TXN_MULTI_BATCH_GET, &req, None)
    .await
    .map_err(|e| match e {
      RpcErr::Status { code, msg } => (code, decode_err(code, &msg)),
      other => panic!("unexpected rpc error: {other:?}"),
    })
    .expect_err("over-shard multi_batch_get must fail");
  assert_eq!(
    err,
    (
      ERR_INTERNAL,
      KvRpcErr::Internal(
        format!(
          "multi_batch_get shard count {} exceeds limit {MAX_MULTI_BATCH_GET_SHARDS}",
          MAX_MULTI_BATCH_GET_SHARDS + 1
        )
        .into()
      )
    )
  );
  srv_task.abort();
  Ok(())
}

#[hio::test]
async fn gv5_32_stale_subshard_does_not_fallback_to_stale_route_when_unroutable()
-> Result<(), Box<dyn Error>> {
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let store1 = SpyStore::default();
  let store2 = SpyStore::default();
  store2.stale_once.set(true);

  let ep2 = bind_ep(63)?;
  let addr2 = ep2.local_addr()?;
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let topo = build_topo(
    &[
      (0, NodeId(1), Epoch(1)),
      (1, NodeId(2), Epoch(1)),
      (2, NodeId(2), Epoch(1)),
    ],
    None,
  )?;
  let down_topo = build_topo(
    &[
      (0, NodeId(1), Epoch(1)),
      (1, NodeId(2), Epoch(1)),
      (2, NodeId(2), Epoch(1)),
    ],
    Some(NodeId(2)),
  )?;
  let router = ClusterRouter::new(NodeId(1), 3, topo)?;
  let client = Rc::new(KvRpcClient::new(router, store1, Duration::from_secs(2), 2));
  client.add_peer(
    NodeId(2),
    RpcClient::new(bind_ep(64)?.connect(addr2).await?),
  );

  let cli_hook = Rc::clone(&client);
  let snap = down_topo.snapshot();
  *store2.on_stale.borrow_mut() = Some(Box::new(move || {
    let _ = cli_hook.install_snapshot(&snap);
  }));

  let coord = ClusterTxnCoord::new(Rc::clone(&client), clock, Rc::clone(&now));
  let k1 = find_key(&client, ShardId(1), "a1", now.get())?;
  let k2 = find_key(&client, ShardId(2), "a2", now.get())?;

  let err = coord
    .batch_get_at(&[&k1, &k2], LATEST, None)
    .await
    .expect_err("unroutable fallback must fail closed without hitting stale target");
  assert!(matches!(err, KvRpcErr::Unavailable(_)));
  let s1_calls = store2
    .batch_calls
    .borrow()
    .iter()
    .filter(|&&s| s == ShardId(1))
    .count();
  assert_eq!(s1_calls, 1, "must not retry shard 1 on stale target");
  task2.abort();
  Ok(())
}

#[derive(Clone, Default)]
struct TerminalMultiHandler {
  multi_calls: Rc<Cell<u32>>,
  single_calls: Rc<Cell<u32>>,
}

impl RpcHandler<PlatDriver> for TerminalMultiHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id == M_TXN_MULTI_BATCH_GET {
      self.multi_calls.set(self.multi_calls.get() + 1);
      let (code, msg) = encode_err(&KvRpcErr::InvalidRange);
      return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, &msg).await;
    }
    if first.method_id == M_TXN_BATCH_GET {
      self.single_calls.set(self.single_calls.get() + 1);
    }
    let (code, msg) = encode_err(&KvRpcErr::Internal("unexpected rpc".into()));
    send_rpc_err(&mut stream, SVC_KV, first.method_id, code, &msg).await
  }
}

#[hio::test]
async fn gv5_32_terminal_multi_batch_err_propagates_without_per_shard_fallback()
-> Result<(), Box<dyn Error>> {
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let handler = TerminalMultiHandler::default();
  let ep2 = bind_ep(65)?;
  let addr2 = ep2.local_addr()?;
  let srv_handler = handler.clone();
  let task2 = spawn_local(async move {
    let _ = RpcServer::new(ep2).serve(srv_handler).await;
  });

  let topo = build_topo(
    &[
      (0, NodeId(1), Epoch(1)),
      (1, NodeId(2), Epoch(1)),
      (2, NodeId(2), Epoch(1)),
    ],
    None,
  )?;
  let router = ClusterRouter::new(NodeId(1), 3, topo)?;
  let client = Rc::new(KvRpcClient::new(
    router,
    SpyStore::default(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(bind_ep(66)?.connect(addr2).await?),
  );
  let coord = ClusterTxnCoord::new(Rc::clone(&client), clock, Rc::clone(&now));
  let k1 = find_key(&client, ShardId(1), "t1", now.get())?;
  let k2 = find_key(&client, ShardId(2), "t2", now.get())?;

  let err = coord
    .batch_get_at(&[&k1, &k2], LATEST, None)
    .await
    .expect_err("terminal error must propagate directly");
  assert_eq!(err, KvRpcErr::InvalidRange);
  assert_eq!(handler.multi_calls.get(), 1);
  assert_eq!(handler.single_calls.get(), 0);
  task2.abort();
  Ok(())
}
