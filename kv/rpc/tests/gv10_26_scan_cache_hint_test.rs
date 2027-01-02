//! Regression tests for `GV10_26` (`ScanTargetCache` must probe hints/overrides read-only).

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_cluster_route::{ClusterRouter, RouteSource};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::PlatDriver;
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone, Default)]
struct DummyStore;

impl KvLocalStore for DummyStore {
  async fn get(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _k: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(None)
  }

  async fn put(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn delete(&self, _s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn scan(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: &KvScanReq,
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

fn setup_two_nodes() -> TopoView {
  let mut view = TopoView::default();
  let ep1 = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
  let ep2 = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
  view
    .join_member(NodeId(1), 1, ep1, NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  view
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  view
    .join_member(NodeId(2), 1, ep2, NodeRoleMask::DATA, DeadlineMs(3))
    .unwrap();
  view
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(4))
    .unwrap();
  view
}

#[test]
fn gv10_26_scan_targets_does_not_evict_active_expiring_shard_hint() {
  let mut view = setup_two_nodes();
  let base_router = ClusterRouter::new(NodeId(1), 4, view.clone()).unwrap();
  let default_s0 = base_router
    .route_shard(ShardId(0), DeadlineMs(100))
    .unwrap()
    .owner;
  let failover_owner = if default_s0 == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };

  let active_hint = OwnerOverride {
    owner: failover_owner,
    epoch: Epoch(7),
    expire_ms: Some(DeadlineMs(10_000)),
    reason: OverrideReason::Failover,
  };
  assert!(view.apply_override_hint(ShardId(0), active_hint));
  assert_eq!(view.shard_hint_len(), 1);

  let router = ClusterRouter::new(NodeId(1), 4, view).unwrap();
  let client: KvRpcClient<PlatDriver, DummyStore> =
    KvRpcClient::new(router, DummyStore, Duration::from_secs(1), 2);

  let targets = client.scan_targets(b"a", b"z", 100).unwrap();
  let s0 = targets.iter().find(|t| t.shard == ShardId(0)).unwrap();
  assert_eq!(
    s0.source,
    RouteSource::ShardHint,
    "scan_targets must not evict live expiring ShardHint during cache build"
  );
  assert_eq!(s0.owner, failover_owner);

  let post_route = client.route_shard(ShardId(0), 100).unwrap();
  assert_eq!(post_route.source, RouteSource::ShardHint);
  assert_eq!(post_route.owner, failover_owner);
}
