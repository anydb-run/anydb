//! Regression tests for bounded per-shard buffers in leased historical scan cursors.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  task::{Context, Waker},
};
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::KeyRange;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

const SHARD_CNT: u64 = 8;
const SHARD_HALF: u64 = SHARD_CNT / 2;
const KEYS_PER_SHARD: usize = 128;
const PAGE_ROWS: usize = 128;
const TOTAL_KEYS: usize = (SHARD_CNT as usize) * KEYS_PER_SHARD;
const READER_TTL_MS: u64 = 30_000;
/// Rows a full-scan cursor would refetch when every page retries all shards.
const OLD_REFETCH_ROWS: u64 = 4_608;

type RawStore = ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>;
type CountingStoreType = CountingStore<RawStore>;
type LeaseCli = ShardLeaseClient<MemObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

/// Wraps a shard store and counts rows carried by successful leased scan replies.
#[derive(Clone)]
struct CountingStore<S> {
  inner: S,
  rows: Rc<Cell<u64>>,
}

impl<S> CountingStore<S> {
  fn new(inner: S, rows: Rc<Cell<u64>>) -> Self {
    Self { inner, rows }
  }
}

impl<S: KvLocalStore> KvLocalStore for CountingStore<S> {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.inner.get(shard, epoch, key).await
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.put(shard, epoch, key, val).await
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.delete(shard, epoch, key).await
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.inner.scan(shard, epoch, req).await
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.inner.txn_prepare(shard, epoch, req).await
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.inner.txn_commit(shard, epoch, req).await
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_abort(shard, epoch, req).await
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    self.inner.txn_status(shard, epoch, req).await
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock(shard, epoch, req).await
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.inner.txn_get(shard, epoch, req).await
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self
      .inner
      .txn_single_commit(shard, epoch, req, commit_ts)
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.inner.txn_scan(shard, epoch, req).await
  }

  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    self.inner.txn_lock(shard, epoch, req, deadline).await
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock_pess(shard, epoch, req).await
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    self.inner.txn_delete_range(shard, epoch, req).await
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    self.inner.poll_cdc(shard, epoch, req).await
  }

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_register(shard, epoch, req).await
  }

  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_renew(shard, epoch, req).await
  }

  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.reader_release(shard, epoch, req).await
  }

  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let resp = self.inner.txn_scan_leased(shard, epoch, req).await?;
    self.rows.set(self.rows.get() + resp.item_li.len() as u64);
    Ok(resp)
  }
}

struct TestCluster {
  dir: PathBuf,
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  mgr1: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  lc1: LeaseCli,
  lc2: LeaseCli,
  grant_li: Vec<LeaseGrant>,
  topo: RefCell<TopoView>,
  rows: Rc<Cell<u64>>,
  client: Rc<KvRpcClient<PlatDriver, CountingStoreType>>,
  task2: Option<JoinHandle<()>>,
}

impl TestCluster {
  fn coord(&self) -> ClusterTxnCoord<PlatDriver, CountingStoreType, SharedWallClock> {
    ClusterTxnCoord::new(
      Rc::clone(&self.client),
      Rc::clone(&self.clock),
      Rc::clone(&self.now),
    )
    .with_coverage_member(KvCoverageMember {
      node_id: 1,
      core_id: 0,
      keyspace_id: 0,
    })
  }
}

impl Drop for TestCluster {
  fn drop(&mut self) {
    if let Some(task) = self.task2.take() {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

async fn setup_eight_shard_cluster(tag: &str) -> Result<TestCluster, Box<dyn Error>> {
  let dir = next_test_dir(tag);
  let now = Rc::new(Cell::new(10_000));
  let obj = MemObjStore::new();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let drv = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&now)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&now)).await;
  let mut lc1: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr1), drv(1));
  let mut lc2: LeaseCli = ShardLeaseClient::new(Rc::clone(&mgr2), drv(2));

  let mut grant_li = Vec::with_capacity(SHARD_CNT as usize);
  for sid in 0..SHARD_CNT {
    let shard = ShardId(sid);
    let grant = if sid < SHARD_HALF {
      lc1.acquire(shard).await?
    } else {
      lc2.acquire(shard).await?
    };
    let mgr = if sid < SHARD_HALF { &mgr1 } else { &mgr2 };
    install_test_roster(mgr, shard, grant.epoch, &[1, 2]).await;
    grant_li.push(grant);
  }

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for &grant in &grant_li {
    let owner = OwnerOverride {
      owner: grant.owner,
      epoch: grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    let ver = topo.ver();
    topo.set_prefix_override_at_ver(prefix_of(grant.shard), grant.shard, owner, ver)?;
  }

  let rows = Rc::new(Cell::new(0));
  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep2 = bind(2)?;
  let addr2 = ep2.local_addr()?;
  let store2 = CountingStore::new(
    ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now)),
    Rc::clone(&rows),
  );
  let srv2 = KvRpcServer::new(ep2, store2);
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep_cli = bind(1)?;
  let store1 = CountingStore::new(
    ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now)),
    Rc::clone(&rows),
  );
  let client = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), SHARD_CNT as u32, topo.clone())?,
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), RpcClient::new(ep_cli.connect(addr2).await?));

  Ok(TestCluster {
    dir,
    now,
    clock,
    mgr1,
    lc1,
    lc2,
    grant_li,
    topo: RefCell::new(topo),
    rows,
    client,
    task2: Some(task2),
  })
}

fn prefix_of(shard: ShardId) -> Vec<u8> {
  format!("p{}/", shard.0).into_bytes()
}

fn key_of(shard: ShardId, idx: usize) -> Vec<u8> {
  format!("p{}/{idx:03}", shard.0).into_bytes()
}

fn val_of(shard: ShardId, idx: usize) -> Vec<u8> {
  format!("v{}-{idx:03}", shard.0).into_bytes()
}

fn expect_pairs(reverse: bool) -> Vec<(Vec<u8>, Vec<u8>)> {
  let mut out = Vec::with_capacity(TOTAL_KEYS);
  for sid in 0..SHARD_CNT {
    let shard = ShardId(sid);
    for idx in 0..KEYS_PER_SHARD {
      out.push((key_of(shard, idx), val_of(shard, idx)));
    }
  }
  if reverse {
    out.reverse();
  }
  out
}

async fn populate_keys(env: &TestCluster) -> Result<HlcTs, Box<dyn Error>> {
  let now_ms = env.now.get();
  for sid in 0..SHARD_CNT {
    let shard = ShardId(sid);
    for idx in 0..KEYS_PER_SHARD {
      env
        .client
        .put(key_of(shard, idx), val_of(shard, idx), now_ms)
        .await?;
    }
  }
  Ok(env.clock.now()?)
}

async fn failover_shard_seven(env: &mut TestCluster) -> Result<(), Box<dyn Error>> {
  let shard = ShardId(7);
  let old_grant = env.grant_li[7];
  env.lc2.revoke(old_grant).await?;
  let new_grant = env.lc1.acquire(shard).await?;
  env.grant_li[7] = new_grant;
  install_test_roster(&env.mgr1, shard, new_grant.epoch, &[1, 2]).await;
  let owner = OwnerOverride {
    owner: new_grant.owner,
    epoch: new_grant.epoch,
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  let prefix_delta = {
    let mut topo = env.topo.borrow_mut();
    let ver = topo.ver();
    topo.set_prefix_override_at_ver(prefix_of(shard), shard, owner, ver)?
  };
  assert!(env.client.apply_delta(&prefix_delta)?);
  Ok(())
}

#[hio::test]
async fn la5_37_forward_and_reverse_scans_fetch_each_shard_once() -> Result<(), Box<dyn Error>> {
  let env = setup_eight_shard_cluster("la5-37-full").await?;
  let snapshot = populate_keys(&env).await?;
  let coord = env.coord();
  let mut reader = coord.open_reader(snapshot, READER_TTL_MS)?;
  for reverse in [false, true] {
    env.rows.set(0);
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), PAGE_ROWS)
    };
    let expected = expect_pairs(reverse);
    {
      let mut cursor = reader.scan_cursor(range, None)?;
      let mut offset = 0_usize;
      let mut page_cnt = 0_usize;
      loop {
        let (page, more) = cursor.next_page().await?;
        page_cnt += 1;
        assert_eq!(page.len(), PAGE_ROWS);
        for (idx, pair) in page.iter().enumerate() {
          assert_eq!(
            (&pair.key, &pair.val),
            (&expected[offset + idx].0, &expected[offset + idx].1)
          );
        }
        offset += page.len();
        if !more {
          break;
        }
        assert!(page_cnt <= TOTAL_KEYS / PAGE_ROWS);
      }
      assert_eq!(page_cnt, TOTAL_KEYS / PAGE_ROWS);
      assert_eq!(offset, TOTAL_KEYS);
      assert_eq!(env.rows.get(), TOTAL_KEYS as u64);
      assert!(
        env.rows.get() < OLD_REFETCH_ROWS,
        "per-shard buffers must avoid refetching all shards every page"
      );
      let (empty, more) = cursor.next_page().await?;
      assert!(empty.is_empty() && !more);
      assert_eq!(env.rows.get(), TOTAL_KEYS as u64);
    }
  }
  reader.release().await?;
  Ok(())
}

#[hio::test]
async fn la5_37_cancel_and_failover_never_deliver_buffered_rows() -> Result<(), Box<dyn Error>> {
  let mut env = setup_eight_shard_cluster("la5-37-drop").await?;
  let snapshot = populate_keys(&env).await?;
  let coord = env.coord();
  let range = KeyRange::forward(Vec::new(), Vec::new(), PAGE_ROWS);

  let mut cancel_reader = coord.open_reader(snapshot, READER_TTL_MS)?;
  {
    let mut cursor = cancel_reader.scan_cursor(range.clone(), None)?;
    let (first, more) = cursor.next_page().await?;
    assert_eq!(first.len(), PAGE_ROWS);
    assert_eq!(first[0].key, key_of(ShardId(0), 0));
    assert!(more);
    // Initial fan-out fetches `ceil(PAGE_ROWS / SHARD_CNT) + 1` per shard rather than full pages.
    let fetched_after_first = env.rows.get();
    assert!(fetched_after_first >= PAGE_ROWS as u64);
    assert!(
      fetched_after_first < TOTAL_KEYS as u64,
      "page 1 must not pull full page from every shard: fetched={fetched_after_first}"
    );
    {
      let mut pending = pin!(cursor.next_page());
      assert!(
        pending
          .as_mut()
          .poll(&mut Context::from_waker(Waker::noop()))
          .is_pending()
      );
    }
    let rows_before = env.rows.get();
    assert_eq!(
      cursor.next_page().await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert_eq!(env.rows.get(), rows_before);
  }
  drop(cancel_reader);

  let mut failover_reader = coord.open_reader(snapshot, READER_TTL_MS)?;
  {
    let mut cursor = failover_reader.scan_cursor(range, None)?;
    let (first, more) = cursor.next_page().await?;
    assert_eq!(first.len(), PAGE_ROWS);
    assert!(more);
    failover_shard_seven(&mut env).await?;
    env.rows.set(0);
    assert_eq!(
      cursor.next_page().await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert_eq!(env.rows.get(), 0);
    assert_eq!(
      cursor.next_page().await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert_eq!(env.rows.get(), 0);
  }
  drop(failover_reader);
  Ok(())
}
