//! Regression tests for LR1_11: streaming k-way merge, bounded fan-out,
//! server `txn_scan` limit/byte budgets, and cached ordered prefix target lookup.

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

use core::cell::{Cell, RefCell};
use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fs,
  path::PathBuf,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::{ClusterRouter, RouteSource};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient,
  KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, MAX_TXN_SCAN_BYTES, MAX_TXN_SCAN_LIMIT,
  ShardKvStore, TXN_SCAN_OK,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::KeyRange;
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::PlatDriver;
use hio_exec::sleep;
use hio_rpc::encode_msg;
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

const SHARD_CNT: u32 = 64;
const PAGE_LIMIT: usize = 1_000;
const KEYS_PER_SHARD: usize = 100;
const MAX_CONCURRENT_FANOUT: usize = 16;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

struct TestDir(PathBuf);

impl Drop for TestDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Default)]
struct ScanMetrics {
  fetched_rows: u64,
  rpc_calls: u64,
  in_flight: usize,
  max_in_flight: usize,
  max_req_limit: u32,
}

impl ScanMetrics {
  fn reset(&mut self) {
    self.fetched_rows = 0;
    self.rpc_calls = 0;
    self.in_flight = 0;
    self.max_in_flight = 0;
    self.max_req_limit = 0;
  }
}

type ShardMapList = Vec<BTreeMap<Vec<u8>, Vec<u8>>>;

#[derive(Clone)]
struct MockScanStore {
  shards: Rc<RefCell<ShardMapList>>,
  metrics: Rc<RefCell<ScanMetrics>>,
}

impl MockScanStore {
  fn new(shard_cnt: usize) -> Self {
    Self {
      shards: Rc::new(RefCell::new(vec![BTreeMap::new(); shard_cnt])),
      metrics: Rc::new(RefCell::new(ScanMetrics::default())),
    }
  }

  fn insert(&self, shard: ShardId, key: Vec<u8>, val: Vec<u8>) {
    let idx = usize::try_from(shard.0).unwrap_or(0);
    if let Some(map) = self.shards.borrow_mut().get_mut(idx) {
      map.insert(key, val);
    }
  }
}

impl KvLocalStore for MockScanStore {
  async fn get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _k: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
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
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    {
      let mut m = self.metrics.borrow_mut();
      m.rpc_calls = m.rpc_calls.saturating_add(1);
      m.in_flight = m.in_flight.saturating_add(1);
      m.max_in_flight = m.max_in_flight.max(m.in_flight);
      m.max_req_limit = m.max_req_limit.max(req.limit);
    }
    // Sleep briefly so `join_all` registers all concurrent wave futures before any finishes.
    sleep(Duration::from_millis(1)).await;
    let limit = usize::try_from(req.limit).unwrap_or(MAX_TXN_SCAN_LIMIT);
    let (item_li, has_more) = {
      let shards = self.shards.borrow();
      let idx = usize::try_from(shard.0).unwrap_or(0);
      let Some(map) = shards.get(idx) else {
        self.metrics.borrow_mut().in_flight = self.metrics.borrow().in_flight.saturating_sub(1);
        return Err(KvRpcErr::NotHeld(shard));
      };
      let filtered: Vec<KvScanItem> = if req.reverse {
        map
          .iter()
          .rev()
          .filter(|(k, _)| {
            k.as_slice() >= req.start.as_slice()
              && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
          })
          .take(limit.saturating_add(1))
          .map(|(k, v)| KvScanItem {
            key: k.clone(),
            val: v.clone(),
          })
          .collect()
      } else {
        map
          .iter()
          .filter(|(k, _)| {
            k.as_slice() >= req.start.as_slice()
              && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
          })
          .take(limit.saturating_add(1))
          .map(|(k, v)| KvScanItem {
            key: k.clone(),
            val: v.clone(),
          })
          .collect()
      };
      let more = filtered.len() > limit;
      let mut items = filtered;
      items.truncate(limit);
      (items, more)
    };
    {
      let mut m = self.metrics.borrow_mut();
      m.in_flight = m.in_flight.saturating_sub(1);
      m.fetched_rows = m.fetched_rows.saturating_add(item_li.len() as u64);
    }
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
  }

  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

fn build_single_node_topo(shard_cnt: u32) -> Result<TopoView, Box<dyn Error>> {
  let mut topo = TopoView::default();
  let id = NodeId(1);
  topo.join_member(
    id,
    1,
    single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
    NodeRoleMask::DATA,
    DeadlineMs(1),
  )?;
  topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(2))?;
  for sid in 0..shard_cnt {
    let ver = topo.ver();
    topo.set_shard_override_at_ver(
      ShardId(u64::from(sid)),
      OwnerOverride {
        owner: id,
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    )?;
  }
  Ok(topo)
}

#[hio::test]
async fn lr1_11_64_shard_cursor_and_page_bound_rows_and_concurrency() -> Result<(), Box<dyn Error>>
{
  let topo = build_single_node_topo(SHARD_CNT)?;
  let store = MockScanStore::new(SHARD_CNT as usize);
  let total_rows = (SHARD_CNT as usize) * KEYS_PER_SHARD;
  let mut expected = Vec::with_capacity(total_rows);
  for sid in 0..SHARD_CNT {
    let shard = ShardId(u64::from(sid));
    for seq in 0..KEYS_PER_SHARD {
      let global_idx = seq * (SHARD_CNT as usize) + (sid as usize);
      let key = format!("k{global_idx:06}").into_bytes();
      let val = format!("v{sid:02}-{seq:04}").into_bytes();
      store.insert(shard, key.clone(), val.clone());
      expected.push((key, val));
    }
  }
  expected.sort_by(|a, b| a.0.cmp(&b.0));

  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let client = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    ClusterRouter::new(NodeId(1), SHARD_CNT, topo)?,
    store.clone(),
    Duration::from_secs(5),
    2,
  ));
  let coord = ClusterTxnCoord::new(Rc::clone(&client), clock, now);

  // Single-page `scan_page` must cap per-shard initial fetch to `ceil(L / 64) + 1 = 17`.
  store.metrics.borrow_mut().reset();
  let (first_page, more) = coord
    .scan_page(&KeyRange::forward(b"", b"", PAGE_LIMIT), LATEST, None)
    .await?;
  assert!(more);
  assert_eq!(first_page.len(), PAGE_LIMIT);
  for (idx, pair) in first_page.iter().enumerate() {
    assert_eq!((&pair.key, &pair.val), (&expected[idx].0, &expected[idx].1));
  }
  {
    let m = store.metrics.borrow();
    let expected_init_lim = u32::try_from(PAGE_LIMIT.div_ceil(SHARD_CNT as usize) + 1)?;
    assert_eq!(m.max_req_limit, expected_init_lim);
    assert!(
      m.fetched_rows < (PAGE_LIMIT as u64) * 2,
      "single page fetched too many rows: {}",
      m.fetched_rows
    );
    assert!(m.max_in_flight <= MAX_CONCURRENT_FANOUT);
    assert!(m.max_in_flight > 1);
  }

  // Paginated cursor scan (forward and reverse) must fetch <= 1.2 * N rows total.
  for reverse in [false, true] {
    store.metrics.borrow_mut().reset();
    let range = KeyRange {
      reverse,
      ..KeyRange::forward(Vec::new(), Vec::new(), PAGE_LIMIT)
    };
    let mut cursor = coord.scan_cursor(range, LATEST, None)?;
    let mut collected = Vec::with_capacity(total_rows);
    loop {
      let (page, has_more) = cursor.next_page().await?;
      collected.extend(page.into_iter().map(|p| (p.key, p.val)));
      if !has_more {
        break;
      }
    }
    let want: Vec<(Vec<u8>, Vec<u8>)> = if reverse {
      expected.iter().rev().cloned().collect()
    } else {
      expected.clone()
    };
    assert_eq!(collected, want);
    let m = store.metrics.borrow();
    let max_allowed = (total_rows as u64) * 6 / 5;
    assert!(
      m.fetched_rows <= max_allowed,
      "reverse={reverse}: fetched {} > {max_allowed}",
      m.fetched_rows
    );
    assert!(
      m.max_in_flight <= MAX_CONCURRENT_FANOUT,
      "reverse={reverse}: max_in_flight {} > {MAX_CONCURRENT_FANOUT}",
      m.max_in_flight
    );
  }
  Ok(())
}

#[hio::test]
async fn lr1_11_server_txn_scan_clamps_limit_and_enforces_byte_budget() -> Result<(), Box<dyn Error>>
{
  let dir = TestDir(next_test_dir("lr1-11-server-budget"));
  let obj = MemObjStore::new();
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mgr = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mut lease = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
      cluster,
    },
  );
  let mut epochs = Vec::new();
  for sid in [0_u64, 1_u64] {
    let shard = ShardId(sid);
    let grant = lease.acquire(shard).await?;
    install_test_roster(&mgr, shard, grant.epoch, &[1]).await;
    epochs.push(grant.epoch);
  }
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), clock, now);

  // Case A: 96 * 64 KiB rows (~6 MiB) exceed MAX_TXN_SCAN_BYTES (4 MiB).
  let s0 = ShardId(0);
  let e0 = epochs[0];
  let big_val = vec![b'x'; 64 * 1024];
  for idx in 0..96_u32 {
    store
      .put(
        s0,
        Some(e0),
        format!("b{idx:04}").into_bytes(),
        big_val.clone(),
      )
      .await?;
  }
  let big_resp = store
    .txn_scan(
      s0,
      Some(e0),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: s0.0,
        epoch: Some(e0.0),
        start: Vec::new(),
        end: Vec::new(),
        reverse: false,
        key_only: false,
        limit: u32::MAX,
        read_ms: LATEST.physical_ms,
        read_log: LATEST.logical,
      },
    )
    .await?;
  assert_eq!(big_resp.state, TXN_SCAN_OK);
  assert!(big_resp.has_more);
  assert!(!big_resp.item_li.is_empty());
  let encoded = encode_msg(&big_resp)?;
  assert!(
    encoded.len() <= MAX_TXN_SCAN_BYTES,
    "encoded scan response {} exceeds budget {MAX_TXN_SCAN_BYTES}",
    encoded.len()
  );

  // Case B: MAX_TXN_SCAN_LIMIT + 100 tiny rows hit the constant count clamp.
  let s1 = ShardId(1);
  let e1 = epochs[1];
  for idx in 0..(MAX_TXN_SCAN_LIMIT + 100) {
    store
      .put(
        s1,
        Some(e1),
        format!("s{idx:05}").into_bytes(),
        b"v".to_vec(),
      )
      .await?;
  }
  let cnt_resp = store
    .txn_scan(
      s1,
      Some(e1),
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: s1.0,
        epoch: Some(e1.0),
        start: Vec::new(),
        end: Vec::new(),
        reverse: false,
        key_only: false,
        limit: u32::MAX,
        read_ms: LATEST.physical_ms,
        read_log: LATEST.logical,
      },
    )
    .await?;
  assert_eq!(cnt_resp.state, TXN_SCAN_OK);
  assert!(cnt_resp.has_more);
  assert_eq!(cnt_resp.item_li.len(), MAX_TXN_SCAN_LIMIT);
  Ok(())
}

#[test]
fn lr1_11_scan_targets_cache_and_ordered_prefix_lookup() -> Result<(), Box<dyn Error>> {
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
  let add_prefix = |t: &mut TopoView, p: &[u8], shard: u64, owner: u64, exp: Option<u64>| {
    let ver = t.ver();
    t.set_prefix_override_at_ver(
      p.to_vec(),
      ShardId(shard),
      OwnerOverride {
        owner: NodeId(owner),
        epoch: Epoch(10 + shard),
        expire_ms: exp.map(DeadlineMs),
        reason: OverrideReason::HotSplit,
      },
      ver,
    )
  };
  add_prefix(&mut topo, b"p/", 0, 1, None)?;
  add_prefix(&mut topo, b"p/b/", 1, 2, Some(20_000))?;
  add_prefix(&mut topo, &[0x7f, 0xff], 2, 2, None)?;
  for i in 0..32_u64 {
    add_prefix(&mut topo, format!("q_{i:02}/").as_bytes(), 10 + i, 1, None)?;
  }

  let cli = KvRpcClient::<PlatDriver, _>::new(
    ClusterRouter::new(NodeId(1), SHARD_CNT, topo.clone())?,
    MockScanStore::new(SHARD_CNT as usize),
    Duration::from_secs(2),
    2,
  );

  // Repeated queries reuse the topology-versioned cache cleanly.
  for _ in 0..2 {
    let covered = cli.scan_targets(b"p/a/0", b"p/a/9", 10_000)?;
    assert_eq!(covered.len(), 1);
    assert_eq!(covered[0].shard, ShardId(0));
    assert_eq!(covered[0].source, RouteSource::PrefixOverride);

    let split = cli.scan_targets(b"p/a/0", b"p/c/", 10_000)?;
    assert!(split.len() >= SHARD_CNT as usize);
    assert!(
      split
        .iter()
        .any(|t| t.shard == ShardId(1) && t.owner == NodeId(2))
    );

    let expired = cli.scan_targets(b"p/a/0", b"p/c/", 20_000)?;
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].shard, ShardId(0));

    let ff = cli.scan_targets(&[0x7f, 0xff, 0x01], &[0x80], 10_000)?;
    assert_eq!(ff.len(), 1);
    assert_eq!(ff[0].shard, ShardId(2));

    let ff_spill = cli.scan_targets(&[0x7f, 0xff, 0x01], &[0x80, 0x00], 10_000)?;
    assert!(ff_spill.len() >= SHARD_CNT as usize);

    let coloc = [COLOCATION_KEY_TAG, 2, b'a', b'b', 0];
    let coloc_end = [COLOCATION_KEY_TAG, 2, b'a', b'b', 9];
    assert_eq!(cli.scan_targets(&coloc, &coloc_end, 10_000)?.len(), 1);
  }

  let full = cli.scan_targets(b"", b"", 10_000)?;
  let seen: BTreeSet<_> = full
    .iter()
    .map(|t| (t.shard, t.owner, t.shard_epoch))
    .collect();
  assert_eq!(seen.len(), full.len());
  assert!(full.len() >= SHARD_CNT as usize);

  // Topology delta invalidates the cached prefix index immediately.
  let ver = topo.ver();
  let delta = topo.set_prefix_override_at_ver(
    b"p/a/hot/".to_vec(),
    ShardId(3),
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(99),
      expire_ms: None,
      reason: OverrideReason::HotSplit,
    },
    ver,
  )?;
  assert!(cli.apply_delta(&delta)?);
  let after_split = cli.scan_targets(b"p/a/0", b"p/a/z", 10_000)?;
  assert!(after_split.len() >= SHARD_CNT as usize);
  assert!(
    after_split
      .iter()
      .any(|t| t.shard == ShardId(3) && t.owner == NodeId(2) && t.shard_epoch == Some(Epoch(99)))
  );
  Ok(())
}
