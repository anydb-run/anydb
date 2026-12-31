//! A scan must not mix pre-resolution MVCC data with post-resolution intent absence.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/lease_scan.rs"]
mod lease_scan;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::{cell::Cell, future::poll_fn, pin::pin, task::Poll};
use std::{fs, path::PathBuf, rc::Rc, time::Duration};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq,
  KvTxnScanReq, ShardKvStore, TXN_SCAN_LOCKED, TXN_SCAN_OK,
};
use anydb_kv_shard::ShardLeaseClient;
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
use hio::time::timeout;
use hio_exec::yield_now;
use hlc_clock::{HlcClock, HlcTs};
use lease_scan::leased_txn_scan;
use roster::install_test_roster;
use shard::make_shard_mgr;

const TXN: u64 = 73;
const BUDGET: Duration = Duration::from_secs(3);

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
}

impl ObjStore for PausingStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

async fn check_resolution(reverse: bool) {
  let dir = TestDir(next_test_dir("st1-resolution"));
  let obj = PausingStore::default();
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500).unwrap());
  let cluster = MemConsensusCluster::new(&[NodeId(1)]);
  let mgr = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mut lease = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      inner: cluster.driver(NodeId(1)).unwrap(),
      cluster,
    },
  );
  let primary = lease.acquire(ShardId(0)).await.unwrap();
  let secondary = lease.acquire(ShardId(1)).await.unwrap();
  install_test_roster(&mgr, primary.shard, primary.epoch, &[1]).await;
  install_test_roster(&mgr, secondary.shard, secondary.epoch, &[1]).await;
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&clock), now);
  let engine = mgr.engine_live(secondary.shard).unwrap();
  let epoch = Some(secondary.epoch);
  // Only z touches the SST. Resolving b uses the participant record and intent
  // in the active memtable, so the resolver cannot depend on the paused read.
  store
    .put(secondary.shard, epoch, b"z".to_vec(), b"old".to_vec())
    .await
    .unwrap();
  assert!(engine.flush().await.unwrap().is_some());
  let start = clock.now().unwrap();
  for (grant, key) in [(primary, b"a"), (secondary, b"b")] {
    let prepare = KvTxnPrepareReq {
      shard_id: grant.shard.0,
      epoch: Some(grant.epoch.0),
      txn_id: TXN,
      start_ms: start.physical_ms,
      start_log: start.logical,
      primary_key: b"a".to_vec(),
      is_primary: grant.shard == primary.shard,
      lock_ttl_ms: 5_000,
      item_li: vec![KvTxnPrepareItem::from_parts(
        key.to_vec(),
        WriteOp::Put(b"new".to_vec()),
        WriteCond::None,
        0,
        start,
      )],
    };
    let ack = store
      .txn_prepare(grant.shard, Some(grant.epoch), prepare)
      .await
      .unwrap();
    clock
      .observe(HlcTs::new(ack.observed_ms, ack.observed_log))
      .unwrap();
  }
  let chosen = clock.now().unwrap();
  let commit = |shard: ShardId, epoch: Epoch| KvTxnCommitReq {
    shard_id: shard.0,
    epoch: Some(epoch.0),
    txn_id: TXN,
    start_ms: start.physical_ms,
    start_log: start.logical,
    commit_ms: chosen.physical_ms,
    commit_log: chosen.logical,
  };
  let ack = store
    .txn_commit(
      primary.shard,
      Some(primary.epoch),
      commit(primary.shard, primary.epoch),
    )
    .await
    .unwrap();
  assert_eq!(HlcTs::new(ack.commit_ms, ack.commit_log), chosen);
  assert!(matches!(
    participant_status(&engine, TXN, start).await.unwrap(),
    TxnStatus::Pending { .. }
  ));
  let request = KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: secondary.shard.0,
    epoch: Some(secondary.epoch.0),
    start: b"b".to_vec(),
    end: Vec::new(),
    reverse,
    key_only: false,
    limit: 8,
    read_ms: chosen.physical_ms,
    read_log: chosen.logical,
  };
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  obj.armed.set(true);
  let mut scan = pin!(leased_txn_scan(
    &store,
    secondary.shard,
    secondary.epoch,
    request.clone()
  ));
  // scan_inner has copied the active rows before it requests the first SST block.
  timeout(
    BUDGET,
    poll_fn(|cx| {
      let polled = scan.as_mut().poll(cx);
      assert!(
        polled.is_pending(),
        "did not suspend on cold storage: {polled:?}"
      );
      if obj.paused.get() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    }),
  )
  .await
  .unwrap();
  let ack = timeout(
    BUDGET,
    store.txn_commit(
      secondary.shard,
      epoch,
      commit(secondary.shard, secondary.epoch),
    ),
  )
  .await
  .unwrap()
  .unwrap();
  assert_eq!(HlcTs::new(ack.commit_ms, ack.commit_log), chosen);
  assert_eq!(engine.min_in_flight_commit_ts(), None);
  assert_eq!(
    participant_status(&engine, TXN, start).await.unwrap(),
    TxnStatus::Committed { commit_ts: chosen }
  );
  assert!(obj.paused.replace(false));
  let observed = timeout(BUDGET, scan).await.unwrap();
  let after = leased_txn_scan(&store, secondary.shard, secondary.epoch, request)
    .await
    .unwrap();
  assert_eq!(after.state, TXN_SCAN_OK);
  assert!(!after.has_more);
  let mut expected = [
    (b"b".to_vec(), b"new".to_vec()),
    (b"z".to_vec(), b"old".to_vec()),
  ];
  if reverse {
    expected.reverse();
  }
  assert!(
    after
      .item_li
      .iter()
      .map(|item| (&item.key, &item.val))
      .eq(expected.iter().map(|(k, v)| (k, v)))
  );
  match observed {
    Ok(page) if page.state == TXN_SCAN_LOCKED => {
      assert_eq!(page.lock_key, b"b");
      assert_eq!(page.lock_txn_id, TXN);
    }
    Err(KvRpcErr::KeyLocked) => {}
    other => assert_eq!(other, Ok(after)),
  }
}

#[hio::test]
async fn st1_05_forward_scan_preserves_primary_decision_during_resolution() {
  check_resolution(false).await;
}

#[hio::test]
async fn st1_05_reverse_scan_preserves_primary_decision_during_resolution() {
  check_resolution(true).await;
}
