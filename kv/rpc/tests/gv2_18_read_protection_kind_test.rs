//! Regression tests for `GV2_18`: structured `ReadProtectionKind` mapping in
//! `kv/rpc/src/server_shard/read_err.rs` with zero English substring matching.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/shard.rs"]
mod shard;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
};
use std::{fs, io::Error as StdIoError, path::PathBuf, rc::Rc};

use anydb_cache_hybrid::HybridCache;
use anydb_kv_rpc::{KvRpcErr, ShardKvStore};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, MemberSafeReport, ReadProtectionKind, ShardErr, ShardLeaseClient,
};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::PlatDriver;
use hlc_clock::HlcClock;
use shard::make_shard_mgr;

type TestResult = Result<(), Box<dyn Error>>;
type LeaseCli =
  ShardLeaseClient<FaultGuardObjStore, PlatDriver, HybridCache<PlatDriver>, AutoPumpDriver>;

const LOCAL_SHARD: ShardId = ShardId(0);
const REMOTE_SHARD: ShardId = ShardId(1);

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[derive(Clone, Default)]
struct FaultGuardObjStore {
  inner: MemObjStore,
  next_guard_put_err: Rc<RefCell<Option<ObjErr>>>,
}

impl FaultGuardObjStore {
  fn arm_guard_put_err(&self, err: ObjErr) {
    *self.next_guard_put_err.borrow_mut() = Some(err);
  }
}

impl ObjStreamStore for FaultGuardObjStore {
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
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for FaultGuardObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard")
      && !matches!(cond.match_cond, PutMatch::IfAbsent)
      && let Some(err) = self.next_guard_put_err.borrow_mut().take()
    {
      return Err(err);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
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

#[hio::test]
async fn map_reader_err_uses_structured_kind_and_never_misclassifies_fenced_text() -> TestResult {
  let dir = TempDir(next_test_dir("gv2-18-read-err"));
  let now = Rc::new(Cell::new(10_000));
  let obj = FaultGuardObjStore::default();
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mgr = make_shard_mgr(&dir.0, 1, obj.clone(), Rc::clone(&now)).await;
  let mut lc: LeaseCli = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).ok_or("missing consensus peer")?,
    },
  );
  let grant = lc.acquire(LOCAL_SHARD).await?;
  let store = ShardKvStore::with_clock(Rc::clone(&mgr), clock, Rc::clone(&now));
  let m1 = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 0,
  };

  // 1. Concurrent coverage rotation returns "coverage version changed" -> Unavailable (never Internal).
  mgr
    .set_coverage_roster(
      LOCAL_SHARD,
      grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m1],
      },
    )
    .await?;
  mgr
    .set_coverage_roster(
      LOCAL_SHARD,
      grant.epoch,
      CoverageRoster {
        coverage_ver: 2,
        member_li: vec![m1],
      },
    )
    .await?;
  let cov_err = mgr
    .advance_read_floor(
      LOCAL_SHARD,
      grant.epoch,
      1,
      &[MemberSafeReport {
        member: m1,
        owner_epoch: grant.epoch,
        coverage_ver: 1,
        oldest_active_ts: None,
        safe_upper_ts: HlcTs::new(500, 0),
        observed_at_ms: now.get(),
        ttl_ms: 5_000,
      }],
    )
    .await
    .unwrap_err();
  assert!(
    matches!(
      store.map_reader_err(LOCAL_SHARD, cov_err),
      KvRpcErr::Unavailable(_)
    ),
    "coverage version changed must map to retryable KvRpcErr::Unavailable"
  );

  // 2. Underlying object-store IO error containing "fenced"/"stale epoch"/"not held"
  // must map to Unavailable rather than false StaleEpoch or NotHeld routing errors.
  // Each injected guard loss poisons its epoch, so use a fresh shard per injection.
  let io_shard = ShardId(2);
  let io_grant = lc.acquire(io_shard).await?;
  mgr
    .set_coverage_roster(
      io_shard,
      io_grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m1],
      },
    )
    .await?;
  obj.arm_guard_put_err(ObjErr::Io(Box::new(StdIoError::other(
    "remote object backend fenced: stale epoch / not held",
  ))));
  let io_err = mgr
    .advance_read_floor(
      io_shard,
      io_grant.epoch,
      1,
      &[MemberSafeReport {
        member: m1,
        owner_epoch: io_grant.epoch,
        coverage_ver: 1,
        oldest_active_ts: None,
        safe_upper_ts: HlcTs::new(600, 0),
        observed_at_ms: now.get(),
        ttl_ms: 5_000,
      }],
    )
    .await
    .unwrap_err();
  assert!(
    matches!(
      store.map_reader_err(io_shard, io_err),
      KvRpcErr::Unavailable(_)
    ),
    "ObjErr::Io containing fenced text must map to Unavailable, never StaleEpoch/NotHeld"
  );

  // 3. Object checksum corruption maps to Internal even if text contains routing words.
  let corrupt_shard = ShardId(3);
  let corrupt_grant = lc.acquire(corrupt_shard).await?;
  mgr
    .set_coverage_roster(
      corrupt_shard,
      corrupt_grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m1],
      },
    )
    .await?;
  obj.arm_guard_put_err(ObjErr::Corrupt {
    expected: 1,
    actual: 2,
  });
  let corrupt_err = mgr
    .advance_read_floor(
      corrupt_shard,
      corrupt_grant.epoch,
      1,
      &[MemberSafeReport {
        member: m1,
        owner_epoch: corrupt_grant.epoch,
        coverage_ver: 1,
        oldest_active_ts: None,
        safe_upper_ts: HlcTs::new(700, 0),
        observed_at_ms: now.get(),
        ttl_ms: 5_000,
      }],
    )
    .await
    .unwrap_err();
  let mapped_corrupt = store.map_reader_err(corrupt_shard, corrupt_err);
  assert!(
    matches!(mapped_corrupt, KvRpcErr::Internal(_)),
    "ObjErr::Corrupt must map to Internal, got {mapped_corrupt:?}"
  );

  // 4. Verify `map_reader_err` dispatches strictly by `ReadProtectionKind`, ignoring text.
  let deceptive_msg = "fenced stale epoch not held invalid ttl_ms reader identity already retired";
  assert!(matches!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::ReadProtection {
        shard: LOCAL_SHARD,
        kind: ReadProtectionKind::Transient,
        reason: deceptive_msg.into(),
      },
    ),
    KvRpcErr::Unavailable(_)
  ));
  assert!(matches!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::ReadProtection {
        shard: LOCAL_SHARD,
        kind: ReadProtectionKind::Invalid,
        reason: deceptive_msg.into(),
      },
    ),
    KvRpcErr::Internal(_)
  ));
  assert_eq!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::ReadProtection {
        shard: LOCAL_SHARD,
        kind: ReadProtectionKind::TerminalLease,
        reason: deceptive_msg.into(),
      },
    ),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(
    store.map_reader_err(
      LOCAL_SHARD,
      ShardErr::ReadProtection {
        shard: LOCAL_SHARD,
        kind: ReadProtectionKind::Fenced,
        reason: "arbitrary detail".into(),
      },
    ),
    KvRpcErr::StaleEpoch {
      shard: LOCAL_SHARD,
      expected: grant.epoch,
      hint_owner: Some(NodeId(1)),
    }
  );
  assert_eq!(
    store.map_reader_err(
      REMOTE_SHARD,
      ShardErr::ReadProtection {
        shard: REMOTE_SHARD,
        kind: ReadProtectionKind::Fenced,
        reason: "arbitrary detail".into(),
      },
    ),
    KvRpcErr::NotHeld(REMOTE_SHARD)
  );

  Ok(())
}
