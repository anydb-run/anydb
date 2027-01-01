//! Regression tests ensuring local short-circuit RPCs strictly respect monotonic `CallBudget`.

use core::{future::pending, num::NonZeroU64, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread,
};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteRetryErr, TransportKind};
use anydb_cluster_topo::{TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
  KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{
  PlatDriver, RuntimeBuilder, spawn_local,
  time::{sleep, timeout},
  yield_now,
};
use hio_exec::now_ns;
use hio_rpc::CallBudget;
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone, Default)]
struct HangLocalKv {
  get_delay: Option<Duration>,
  renew_delay: Option<Duration>,
}

impl KvLocalStore for HangLocalKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    if let Some(delay) = self.get_delay {
      sleep(delay).await;
      return Ok(None);
    }
    pending().await
  }

  async fn put(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn delete(&self, s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_prepare(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    pending().await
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
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    pending().await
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

  async fn reader_renew(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    if let Some(delay) = self.renew_delay {
      sleep(delay).await;
      return Ok(sample_lease());
    }
    pending().await
  }

  async fn reader_release(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    pending().await
  }

  async fn txn_get_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    pending().await
  }

  async fn txn_scan_leased(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    pending().await
  }
}

fn local_client(store: HangLocalKv) -> KvRpcClient<PlatDriver, HangLocalKv> {
  let mut topo = TopoView::default();
  topo
    .join_member(
      NodeId(1),
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  topo
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let router = ClusterRouter::new(NodeId(1), 4, topo).unwrap();
  KvRpcClient::new(router, store, Duration::from_secs(2), 1)
}

fn single_local_client() -> KvRpcClient<PlatDriver, HangLocalKv> {
  local_client(HangLocalKv::default())
}

fn sample_lease() -> KvReaderLease {
  KvReaderLease {
    shard_id: 0,
    epoch: 1,
    coverage_ver: 1,
    reader_id: 9,
    token: 77,
    member: KvCoverageMember {
      node_id: 1,
      core_id: 0,
      keyspace_id: 0,
    },
    read_ms: 10,
    read_log: 0,
    expire_ms: 5_000,
  }
}

#[hio::test]
async fn hanging_local_target_respects_call_budget_deadline() {
  let client = single_local_client();
  let budget_ms = Duration::from_millis(40);
  let target = client.route_key(b"hang-key", 100).unwrap();
  assert!(target.is_local);

  // Routed point read hitting `exec_target_with_retry`.
  let get_res = timeout(
    Duration::from_secs(2),
    client.get_with_budget(b"hang-key", 100, CallBudget::from_timeout(budget_ms)),
  )
  .await
  .expect("local get must time out instead of hanging");
  assert!(
    matches!(
      get_res,
      Err(RouteRetryErr::Route(RouteErr::Transport {
        kind: TransportKind::Timeout,
        ref detail,
      })) if detail.as_ref() == "timeout"
    ),
    "unexpected get timeout result: {get_res:?}"
  );

  // Routed MVCC read hitting `exec_target_with_retry`.
  let txn_get_res = timeout(
    Duration::from_secs(2),
    client.txn_get_with_budget(b"hang-key", 10, 0, 100, CallBudget::from_timeout(budget_ms)),
  )
  .await
  .expect("local txn_get must time out instead of hanging");
  assert_eq!(txn_get_res, Err(KvRpcErr::Timeout));

  // Fenced unary RPC hitting `exec_fenced_unary`.
  let prep_res = timeout(
    Duration::from_secs(2),
    client.txn_prepare_fenced(
      NodeId(1),
      target.shard,
      Epoch(1),
      KvTxnPrepareReq {
        shard_id: target.shard.0,
        epoch: Some(1),
        txn_id: 42,
        start_ms: 10,
        start_log: 0,
        primary_key: b"hang-key".to_vec(),
        is_primary: true,
        lock_ttl_ms: 1_000,
        item_li: Vec::new(),
      },
      CallBudget::from_timeout(budget_ms),
    ),
  )
  .await
  .expect("local fenced prepare must time out instead of hanging");
  assert_eq!(prep_res, Err(KvRpcErr::Timeout));

  // Direct local reader lease RPCs.
  let lease = KvReaderLease {
    shard_id: target.shard.0,
    ..sample_lease()
  };
  let renew_res = timeout(
    Duration::from_secs(2),
    client.reader_renew_with_budget(
      target,
      KvReaderRenewReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        ttl_ms: 500,
      },
      CallBudget::from_timeout(budget_ms),
    ),
  )
  .await
  .expect("local reader_renew must time out instead of hanging");
  assert_eq!(renew_res, Err(KvRpcErr::Timeout));

  let release_res = timeout(
    Duration::from_secs(2),
    client.reader_release_with_budget(
      target,
      KvReaderReleaseReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
      },
      CallBudget::from_timeout(budget_ms),
    ),
  )
  .await
  .expect("local reader_release must time out instead of hanging");
  assert_eq!(release_res, Err(KvRpcErr::Timeout));

  let leased_get_res = timeout(
    Duration::from_secs(2),
    client.txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: b"hang-key".to_vec(),
      },
      CallBudget::from_timeout(budget_ms),
    ),
  )
  .await
  .expect("local txn_get_leased must time out instead of hanging");
  assert_eq!(leased_get_res, Err(KvRpcErr::Timeout));

  let leased_scan_res = timeout(
    Duration::from_secs(2),
    client.txn_scan_leased_with_budget(
      target,
      KvTxnScanLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        start: b"a".to_vec(),
        end: b"z".to_vec(),
        reverse: false,
        key_only: false,
        limit: 8,
      },
      CallBudget::from_timeout(budget_ms),
    ),
  )
  .await
  .expect("local txn_scan_leased must time out instead of hanging");
  assert_eq!(leased_scan_res, Err(KvRpcErr::Timeout));

  assert_eq!(client.local_hit_cnt(), 7);
}

#[hio::test]
async fn call_budget_prefers_tighter_nanosecond_deadline() {
  let client = single_local_client();
  let now_ms = hio_exec::try_now_ms().expect("executor clock");
  let now_ns = now_ns();

  let tight = client
    .call_budget(Some(DeadlineMs(now_ms.saturating_add(40))))
    .expect("tight wire deadline keeps a budget");
  let tight_ns = tight.deadline_ns().expect("bounded budget");
  assert!(!tight.is_expired());
  assert!(
    tight_ns < now_ns.saturating_add(500_000_000),
    "tight wire deadline must cap the 2s client timeout: {tight_ns}"
  );

  let loose = client
    .call_budget(Some(DeadlineMs(now_ms.saturating_add(60_000))))
    .expect("loose wire deadline keeps a budget");
  let loose_ns = loose.deadline_ns().expect("bounded budget");
  assert!(
    loose_ns >= now_ns.saturating_add(1_000_000_000)
      && loose_ns <= now_ns.saturating_add(2_500_000_000),
    "loose wire deadline must keep the 2s client timeout: {loose_ns}"
  );
  assert!(tight_ns < loose_ns, "tighter deadline must win");

  assert!(matches!(
    client.call_budget(Some(DeadlineMs(now_ms))),
    Err(KvRpcErr::Timeout)
  ));
}

#[test]
fn sub_millisecond_budget_deadline_is_not_rounded_up() {
  let rt = RuntimeBuilder::new()
    .tick_ns(NonZeroU64::new(10_000).unwrap())
    .build()
    .expect("sub-millisecond runtime");
  rt.block_on(async {
    let client = local_client(HangLocalKv {
      get_delay: Some(Duration::from_micros(800)),
      renew_delay: None,
    });
    let deadline_ns = now_ns().saturating_add(450_000);
    let budget = CallBudget::from_deadline_ns(deadline_ns);
    let res = timeout(
      Duration::from_secs(2),
      client.get_with_budget(b"key-sub-ms", 100, budget),
    )
    .await
    .expect("local get must time out instead of hanging");
    assert!(
      matches!(
        res,
        Err(RouteRetryErr::Route(RouteErr::Transport {
          kind: TransportKind::Timeout,
          ref detail,
        })) if detail.as_ref() == "timeout"
      ),
      "sub-millisecond budget must not round up to one millisecond: {res:?}"
    );
  });
}

#[test]
fn cofired_expired_budget_wins_over_local_completion() {
  let rt = RuntimeBuilder::new()
    .tick_ns(NonZeroU64::new(10_000).unwrap())
    .build()
    .expect("sub-millisecond runtime");
  rt.block_on(async {
    let client = local_client(HangLocalKv {
      get_delay: Some(Duration::from_micros(600)),
      renew_delay: Some(Duration::from_micros(600)),
    });
    let target = client.route_key(b"key-cofire", 100).unwrap();

    // Advance the wheel past both the 450 us budget and the 600 us local delay in one turn.
    let stall_get = spawn_local(async {
      yield_now().await;
      thread::sleep(Duration::from_millis(2));
    });
    let budget_get = CallBudget::from_deadline_ns(now_ns().saturating_add(450_000));
    let get_res = timeout(
      Duration::from_secs(2),
      client.get_with_budget(b"key-cofire", 100, budget_get),
    )
    .await
    .expect("cofired get must time out instead of hanging");
    assert!(
      matches!(
        get_res,
        Err(RouteRetryErr::Route(RouteErr::Transport {
          kind: TransportKind::Timeout,
          ref detail,
        })) if detail.as_ref() == "timeout"
      ),
      "expired budget must beat co-fired local get completion: {get_res:?}"
    );
    stall_get.await.expect("stall get task must complete");

    let lease = KvReaderLease {
      shard_id: target.shard.0,
      ..sample_lease()
    };
    let stall_renew = spawn_local(async {
      yield_now().await;
      thread::sleep(Duration::from_millis(2));
    });
    let budget_renew = CallBudget::from_deadline_ns(now_ns().saturating_add(450_000));
    let renew_res = timeout(
      Duration::from_secs(2),
      client.reader_renew_with_budget(
        target,
        KvReaderRenewReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          ttl_ms: 500,
        },
        budget_renew,
      ),
    )
    .await
    .expect("cofired reader_renew must time out instead of hanging");
    assert_eq!(
      renew_res,
      Err(KvRpcErr::Timeout),
      "expired budget must beat co-fired local reader_renew completion: {renew_res:?}"
    );
    stall_renew.await.expect("stall renew task must complete");
  });
}
