//! Regression tests for GV3_21 latest reads under unrelated single-key writes
//! and concurrent intent resolution.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::{error::Error, fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnBatchGetReq, KvTxnCommitReq, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnScanReq, ShardKvStore, TXN_SCAN_LOCKED, TXN_SCAN_OK,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_kv_txn::{TxnStatus, participant_status};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_kv::{WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{PlatDriver, time::timeout};
use hio_exec::yield_now;
use hlc_clock::{HlcClock, HlcTs};
use roster::install_test_roster;
use shard::make_shard_mgr;

const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
const BUDGET: Duration = Duration::from_secs(3);
const TXN: u64 = 73;

type Mgr = Rc<ShardMgr<PausingStore, PlatDriver>>;
type Lease = ShardLeaseClient<PausingStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;
type Store = ShardKvStore<PausingStore, PlatDriver, SharedWallClock>;

struct TestDir(PathBuf);

impl Drop for TestDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Clone, Default)]
struct PausingStore {
  inner: MemObjStore,
  armed: Rc<Cell<bool>>,
  paused: Rc<Cell<bool>>,
  armed_wal: Rc<Cell<bool>>,
  paused_wal: Rc<Cell<bool>>,
}

impl PausingStore {
  async fn pause_sst(&self, key: &ObjKey) {
    if key.as_str().contains("/sst/") && self.armed.take() {
      self.paused.set(true);
      while self.paused.get() {
        yield_now().await;
      }
    }
  }

  async fn pause_wal(&self, key: &ObjKey) {
    if key.as_str().contains("/wal/") && self.armed_wal.take() {
      self.paused_wal.set(true);
      while self.paused_wal.get() {
        yield_now().await;
      }
    }
  }
}

impl ObjStore for PausingStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.pause_wal(key).await;
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.pause_sst(key).await;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.pause_sst(key).await;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for PausingStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.pause_sst(&req.key).await;
    self.inner.get_stream(req, on_chunk).await
  }
}

struct Rig {
  _dir: TestDir,
  obj: PausingStore,
  store: Store,
  mgr: Mgr,
  clock: Rc<HlcClock<SharedWallClock>>,
  epoch_li: Vec<Epoch>,
  _lease: Lease,
}

impl Rig {
  fn epoch(&self, idx: usize) -> Option<Epoch> {
    self.epoch_li.get(idx).copied()
  }
}

async fn setup(tag: &str) -> Result<Rig, Box<dyn Error>> {
  let dir = TestDir(next_test_dir(tag));
  let obj = PausingStore::default();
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
  let mut epoch_li = Vec::new();
  for shard in [ShardId(0), ShardId(1)] {
    let grant = lease.acquire(shard).await?;
    install_test_roster(&mgr, shard, grant.epoch, &[1]).await;
    epoch_li.push(grant.epoch);
  }
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&clock), Rc::clone(&now));
  Ok(Rig {
    _dir: dir,
    obj,
    store,
    mgr,
    clock,
    epoch_li,
    _lease: lease,
  })
}

async fn wait_until_paused<F>(rig: &Rig, fut: &mut F, label: &str) -> Result<(), Box<dyn Error>>
where
  F: Future + Unpin,
{
  rig.obj.armed.set(true);
  timeout(
    BUDGET,
    poll_fn(|cx| {
      let polled = Pin::new(&mut *fut).poll(cx);
      assert!(polled.is_pending(), "{label} completed before pausing");
      if rig.obj.paused.get() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    }),
  )
  .await
  .map_err(|_| "read did not reach storage pause")?;
  Ok(())
}

#[hio::test]
async fn gv3_21_latest_batch_get_ignores_unrelated_writes() -> Result<(), Box<dyn Error>> {
  let rig = setup("gv3-21-batch").await?;
  let shard = ShardId(0);
  let epoch = rig.epoch(0).ok_or("missing shard epoch")?;
  let mut keys = Vec::with_capacity(100);
  for idx in 0..100_usize {
    let key = format!("k-batch-{idx:04}").into_bytes();
    rig
      .store
      .put(
        shard,
        Some(epoch),
        key.clone(),
        format!("v-{idx}").into_bytes(),
      )
      .await?;
    keys.push(key);
  }
  let engine = rig.mgr.engine_live(shard)?;
  engine.flush().await?;

  let req = KvTxnBatchGetReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: Some(epoch.0),
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
    key_li: keys.clone(),
  };
  let mut scan = Box::pin(rig.store.txn_batch_get(shard, Some(epoch), req));
  wait_until_paused(&rig, &mut scan, "batch_get").await?;
  for round in 0..4_u32 {
    rig
      .store
      .put(
        shard,
        Some(epoch),
        b"zz-unrelated".to_vec(),
        format!("write-{round}").into_bytes(),
      )
      .await?;
  }
  assert!(rig.obj.paused.replace(false));
  let resp = timeout(BUDGET, scan)
    .await
    .map_err(|_| "batch_get timed out")??;

  assert_eq!(resp.item_li.len(), 100);
  assert!(resp.lock_li.is_empty());
  for item in &resp.item_li {
    let idx = item.idx as usize;
    assert!(item.found);
    assert_eq!(item.val, format!("v-{idx}").into_bytes());
  }
  Ok(())
}

#[hio::test]
async fn gv3_21_latest_scan_ignores_unrelated_writes() -> Result<(), Box<dyn Error>> {
  let rig = setup("gv3-21-scan").await?;
  let shard = ShardId(0);
  let epoch = rig.epoch(0).ok_or("missing shard epoch")?;
  for idx in 0..1000_usize {
    rig
      .store
      .put(
        shard,
        Some(epoch),
        format!("row-{idx:04}").into_bytes(),
        format!("val-{idx}").into_bytes(),
      )
      .await?;
  }
  let engine = rig.mgr.engine_live(shard)?;
  engine.flush().await?;

  let req = KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: Some(epoch.0),
    start: b"row-0000".to_vec(),
    end: b"row-1000".to_vec(),
    reverse: false,
    key_only: false,
    limit: 1000,
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
  };
  let mut scan = Box::pin(rig.store.txn_scan(shard, Some(epoch), req));
  wait_until_paused(&rig, &mut scan, "scan").await?;
  for round in 0..4_u32 {
    rig
      .store
      .put(
        shard,
        Some(epoch),
        b"zz-unrelated".to_vec(),
        format!("write-{round}").into_bytes(),
      )
      .await?;
  }
  assert!(rig.obj.paused.replace(false));
  let resp = timeout(BUDGET, scan)
    .await
    .map_err(|_| "scan timed out")??;

  assert_eq!(resp.state, TXN_SCAN_OK);
  assert_eq!(resp.item_li.len(), 1000);
  assert!(!resp.has_more);
  assert!(resp.lock_key.is_empty());
  for (idx, item) in resp.item_li.iter().enumerate() {
    assert_eq!(item.key, format!("row-{idx:04}").into_bytes());
    assert_eq!(item.val, format!("val-{idx}").into_bytes());
  }
  Ok(())
}

#[hio::test]
async fn gv3_21_latest_scan_is_linearizable_during_intent_resolution() -> Result<(), Box<dyn Error>>
{
  let rig = setup("gv3-21-resolve").await?;
  let primary_shard = ShardId(0);
  let secondary_shard = ShardId(1);
  let primary_epoch = rig.epoch(0).ok_or("missing primary epoch")?;
  let secondary_epoch = rig.epoch(1).ok_or("missing secondary epoch")?;
  let engine = rig.mgr.engine_live(secondary_shard)?;

  rig
    .store
    .put(
      secondary_shard,
      Some(secondary_epoch),
      b"z".to_vec(),
      b"old".to_vec(),
    )
    .await?;
  engine.flush().await?;

  let start = rig.clock.now()?;
  for (shard, epoch, key, is_primary) in [
    (primary_shard, primary_epoch, b"a".to_vec(), true),
    (secondary_shard, secondary_epoch, b"b".to_vec(), false),
  ] {
    let prepare = KvTxnPrepareReq {
      shard_id: shard.0,
      epoch: Some(epoch.0),
      txn_id: TXN,
      start_ms: start.physical_ms,
      start_log: start.logical,
      primary_key: b"a".to_vec(),
      is_primary,
      lock_ttl_ms: 5_000,
      item_li: vec![KvTxnPrepareItem::from_parts(
        key,
        WriteOp::Put(b"new".to_vec()),
        WriteCond::None,
        0,
        start,
      )],
    };
    let ack = rig.store.txn_prepare(shard, Some(epoch), prepare).await?;
    rig
      .clock
      .observe(HlcTs::new(ack.observed_ms, ack.observed_log))?;
  }
  let chosen = rig.clock.now()?;
  let commit = |shard: ShardId, epoch: Epoch| KvTxnCommitReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    txn_id: TXN,
    start_ms: start.physical_ms,
    start_log: start.logical,
    commit_ms: chosen.physical_ms,
    commit_log: chosen.logical,
  };
  let ack = rig
    .store
    .txn_commit(
      primary_shard,
      Some(primary_epoch),
      commit(primary_shard, primary_epoch),
    )
    .await?;
  assert_eq!(HlcTs::new(ack.commit_ms, ack.commit_log), chosen);
  assert!(matches!(
    participant_status(&engine, TXN, start).await?,
    TxnStatus::Pending { .. }
  ));
  assert_eq!(engine.min_in_flight_commit_ts(), None);

  let req = KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: secondary_shard.0,
    epoch: Some(secondary_epoch.0),
    start: b"b".to_vec(),
    end: Vec::new(),
    reverse: false,
    key_only: false,
    limit: 8,
    read_ms: LATEST.physical_ms,
    read_log: LATEST.logical,
  };
  let mut scan = Box::pin(
    rig
      .store
      .txn_scan(secondary_shard, Some(secondary_epoch), req.clone()),
  );
  wait_until_paused(&rig, &mut scan, "resolution scan").await?;
  let ack = rig
    .store
    .txn_commit(
      secondary_shard,
      Some(secondary_epoch),
      commit(secondary_shard, secondary_epoch),
    )
    .await?;
  assert_eq!(HlcTs::new(ack.commit_ms, ack.commit_log), chosen);
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  assert_eq!(
    participant_status(&engine, TXN, start).await?,
    TxnStatus::Committed { commit_ts: chosen }
  );
  assert!(rig.obj.paused.replace(false));
  let observed = timeout(BUDGET, scan)
    .await
    .map_err(|_| "resolution scan timed out")?;
  let after = rig
    .store
    .txn_scan(secondary_shard, Some(secondary_epoch), req)
    .await?;
  assert_eq!(after.state, TXN_SCAN_OK);
  assert!(!after.has_more);
  assert_eq!(after.item_li.len(), 2);
  assert_eq!(after.item_li[0].key, b"b");
  assert_eq!(after.item_li[0].val, b"new");
  assert_eq!(after.item_li[1].key, b"z");
  assert_eq!(after.item_li[1].val, b"old");
  match observed {
    Ok(page) if page.state == TXN_SCAN_LOCKED => {
      assert_eq!(page.lock_key, b"b");
      assert_eq!(page.lock_txn_id, TXN);
    }
    Err(KvRpcErr::KeyLocked) => {}
    other => assert_eq!(other, Ok(after)),
  }
  Ok(())
}

#[hio::test]
async fn gv3_21_latest_batch_get_ignores_in_flight_2pc_commit_on_other_key()
-> Result<(), Box<dyn Error>> {
  let rig = setup("gv3-21-2pc-track-keys").await?;
  let shard = ShardId(0);
  let epoch = rig.epoch(0).ok_or("missing shard epoch")?;
  let engine = rig.mgr.engine_live(shard)?;

  rig
    .store
    .put(shard, Some(epoch), b"z".to_vec(), b"old".to_vec())
    .await?;
  let start = rig.clock.now()?;
  let prepare = KvTxnPrepareReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    txn_id: TXN + 1,
    start_ms: start.physical_ms,
    start_log: start.logical,
    primary_key: b"b".to_vec(),
    is_primary: true,
    lock_ttl_ms: 5_000,
    item_li: vec![KvTxnPrepareItem::from_parts(
      b"b".to_vec(),
      WriteOp::Put(b"new".to_vec()),
      WriteCond::None,
      0,
      start,
    )],
  };
  let ack = rig.store.txn_prepare(shard, Some(epoch), prepare).await?;
  rig
    .clock
    .observe(HlcTs::new(ack.observed_ms, ack.observed_log))?;
  let chosen = rig.clock.now()?;

  let mut commit = Box::pin(rig.store.txn_commit(
    shard,
    Some(epoch),
    KvTxnCommitReq {
      shard_id: shard.0,
      epoch: Some(epoch.0),
      txn_id: TXN + 1,
      start_ms: start.physical_ms,
      start_log: start.logical,
      commit_ms: chosen.physical_ms,
      commit_log: chosen.logical,
    },
  ));
  rig.obj.armed_wal.set(true);
  timeout(
    BUDGET,
    poll_fn(|cx| {
      let polled = Pin::new(&mut commit).poll(cx);
      assert!(polled.is_pending(), "commit completed before WAL pause");
      if rig.obj.paused_wal.get() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    }),
  )
  .await
  .map_err(|_| "commit did not reach WAL pause")?;

  // Key `b` must be fenced while disjoint key `z` remains readable during the 2PC commit.
  assert!(engine.blocks_snapshot_keys((chosen.physical_ms, chosen.logical), &[b"b".to_vec()]));
  assert!(!engine.blocks_snapshot_keys((chosen.physical_ms, chosen.logical), &[b"z".to_vec()]));
  let batch = timeout(
    BUDGET,
    rig.store.txn_batch_get(
      shard,
      Some(epoch),
      KvTxnBatchGetReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(epoch.0),
        read_ms: LATEST.physical_ms,
        read_log: LATEST.logical,
        key_li: vec![b"z".to_vec()],
      },
    ),
  )
  .await
  .map_err(|_| "disjoint batch_get timed out during in-flight 2PC commit")??;
  assert!(batch.lock_li.is_empty());
  assert_eq!(batch.item_li.len(), 1);
  assert!(batch.item_li[0].found);
  assert_eq!(batch.item_li[0].val, b"old");

  assert!(rig.obj.paused_wal.replace(false));
  let commit_ack = timeout(BUDGET, commit)
    .await
    .map_err(|_| "commit timed out after WAL unpause")??;
  assert_eq!(
    HlcTs::new(commit_ack.commit_ms, commit_ack.commit_log),
    chosen
  );
  Ok(())
}
