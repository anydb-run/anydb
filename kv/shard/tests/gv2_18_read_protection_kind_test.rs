//! Regression tests for `GV2_18`: structured `ReadProtectionKind` classification
//! produced by `ShardMgr` read-protection paths.

#[path = "common/dir.rs"]
mod common;

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{error::Error, fs, io::Error as StdIoError, path::PathBuf, rc::Rc};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, HotCfg, MemberSafeReport, ReadProtectionKind, ReaderRegReq,
  ShardErr, ShardLeaseClient, ShardMgr,
};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;

type TestResult = Result<(), Box<dyn Error>>;

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

#[derive(Clone, Default)]
struct FaultyGuardObjStore {
  inner: MemObjStore,
  next_guard_put_err: Rc<RefCell<Option<ObjErr>>>,
}

impl FaultyGuardObjStore {
  fn arm_guard_put_err(&self, err: ObjErr) {
    *self.next_guard_put_err.borrow_mut() = Some(err);
  }
}

impl ObjStreamStore for FaultyGuardObjStore {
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

impl ObjStore for FaultyGuardObjStore {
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

async fn make_mgr(
  tag: &str,
  obj: FaultyGuardObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<FaultyGuardObjStore, PlatDriver>>) {
  let dir = common::next_dir(tag);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(NodeId(1), 1_000_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  );
  (dir, mgr)
}

#[hio::test]
async fn read_protection_kind_distinguishes_transient_terminal_invalid_and_storage_fenced_text()
-> TestResult {
  let clock = Rc::new(Cell::new(10_000));
  let obj = FaultyGuardObjStore::default();
  let (dir, mgr) = make_mgr("gv2-18-kind", obj.clone(), Rc::clone(&clock)).await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut lc = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  );
  let shard = ShardId(7);
  let grant = lc.acquire(shard).await?;
  let m1 = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 0,
  };

  // Concurrent roster rotation causes advance_read_floor(ver=1) to emit ReadProtectionKind::Transient.
  mgr
    .set_coverage_roster(
      shard,
      grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m1],
      },
    )
    .await?;
  mgr
    .set_coverage_roster(
      shard,
      grant.epoch,
      CoverageRoster {
        coverage_ver: 2,
        member_li: vec![m1],
      },
    )
    .await?;
  let stale_ver_err = mgr
    .advance_read_floor(
      shard,
      grant.epoch,
      1,
      &[MemberSafeReport {
        member: m1,
        owner_epoch: grant.epoch,
        coverage_ver: 1,
        oldest_active_ts: None,
        safe_upper_ts: HlcTs::new(500, 0),
        observed_at_ms: clock.get(),
        ttl_ms: 5_000,
      }],
    )
    .await
    .unwrap_err();
  assert!(
    matches!(
      stale_ver_err,
      ShardErr::ReadProtection {
        kind: ReadProtectionKind::Transient,
        ref reason,
        ..
      } if reason.as_ref() == "coverage version changed"
    ),
    "unexpected coverage version changed error: {stale_ver_err:?}"
  );

  // Invalid caller parameters produce ReadProtectionKind::Invalid.
  let invalid_err = mgr
    .register_reader(&ReaderRegReq {
      shard,
      epoch: grant.epoch,
      reader_id: 0,
      member: m1,
      read_ts: HlcTs::new(100, 0),
      ttl_ms: 1_000,
    })
    .await
    .unwrap_err();
  assert!(matches!(
    invalid_err,
    ShardErr::ReadProtection {
      kind: ReadProtectionKind::Invalid,
      ..
    }
  ));

  // Unknown or released reader emits ReadProtectionKind::TerminalLease.
  let lease = mgr
    .register_reader(&ReaderRegReq {
      shard,
      epoch: grant.epoch,
      reader_id: 42,
      member: m1,
      read_ts: HlcTs::new(700, 0),
      ttl_ms: 5_000,
    })
    .await?;
  mgr.release_reader(&lease).await?;
  let dup_release_err = mgr.release_reader(&lease).await.unwrap_err();
  assert!(matches!(
    dup_release_err,
    ShardErr::ReadProtection {
      kind: ReadProtectionKind::TerminalLease,
      ..
    }
  ));

  // Underlying ObjErr::Io whose message includes "fenced" / "stale epoch" / "not held"
  // must preserve ReadProtectionKind::Transient (never misclassified as Fenced or Invalid).
  // This loss poisons the epoch guard, so it must be the final read-window mutation.
  obj.arm_guard_put_err(ObjErr::Io(Box::new(StdIoError::other(
    "backend node fenced; stale epoch; not held",
  ))));
  let io_err = mgr
    .advance_read_floor(
      shard,
      grant.epoch,
      2,
      &[MemberSafeReport {
        member: m1,
        owner_epoch: grant.epoch,
        coverage_ver: 2,
        oldest_active_ts: None,
        safe_upper_ts: HlcTs::new(600, 0),
        observed_at_ms: clock.get(),
        ttl_ms: 5_000,
      }],
    )
    .await
    .unwrap_err();
  assert!(
    matches!(
      io_err,
      ShardErr::ReadProtection {
        kind: ReadProtectionKind::Transient,
        ..
      }
    ),
    "ObjErr::Io with fenced substring must emit ReadProtectionKind::Transient, got {io_err:?}"
  );

  lc.revoke(grant).await?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
