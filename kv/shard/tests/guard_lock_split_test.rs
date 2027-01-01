//! Regression tests verifying `guard_write_lock` decouples ceiling writes from `op_lock`.

pub mod common;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::{Poll, Waker},
};
use std::{fs, rc::Rc};

use anydb_kv_shard::{
  CoverageMember, CoverageRoster, MemberSafeReport, READ_RESERVE_MS, ReaderRegReq, ShardLeaseClient,
};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use common::make_mgr;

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
struct PausedGuardObj {
  inner: MemObjStore,
  pause_next_ceiling: Rc<Cell<bool>>,
  paused_entered: Rc<Cell<bool>>,
  released: Rc<Cell<bool>>,
  waker: Rc<RefCell<Option<Waker>>>,
}

impl PausedGuardObj {
  fn arm_pause(&self) {
    self.paused_entered.set(false);
    self.released.set(false);
    self.pause_next_ceiling.set(true);
  }

  fn release(&self) {
    self.released.set(true);
    if let Some(w) = self.waker.borrow_mut().take() {
      w.wake();
    }
  }
}

impl ObjStreamStore for PausedGuardObj {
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

impl ObjStore for PausedGuardObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard")
      && !matches!(cond.match_cond, PutMatch::IfAbsent)
      && self.pause_next_ceiling.replace(false)
    {
      self.paused_entered.set(true);
      poll_fn(|cx| {
        if self.released.get() {
          Poll::Ready(())
        } else {
          *self.waker.borrow_mut() = Some(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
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
async fn reader_ops_do_not_block_behind_in_flight_ceiling_write() -> Result<(), Box<dyn Error>> {
  let obj = PausedGuardObj::default();
  let clock = Rc::new(Cell::new(10_000));
  let (dir, mgr) = make_mgr(
    "guard-lock-split",
    NodeId(1),
    10_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).ok_or("missing driver")?,
    },
  );

  let shard = ShardId(7100);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  let m = CoverageMember {
    node_id: NodeId(1),
    core_id: 0,
    keyspace_id: 0,
  };
  mgr
    .set_coverage_roster(
      shard,
      epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m],
      },
    )
    .await?;

  // Park `reserve_read` inside `publish_guard_record` while holding `guard_write_lock`.
  let t0 = clock.get();
  let g0 = mgr.admit_read(shard, epoch, HlcTs::new(t0, 1), t0)?;
  obj.arm_pause();
  let mut pending_ceiling = pin!(mgr.reserve_read(&g0));
  poll_fn(|cx| {
    assert!(pending_ceiling.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;
  assert!(obj.paused_entered.get());
  assert!(mgr.read_guard_in_flight(shard, epoch));

  // `register_reader`, `renew_reader`, and `release_reader` must complete immediately without blocking.
  let lease = mgr
    .register_reader(&ReaderRegReq {
      shard,
      epoch,
      reader_id: 1,
      member: m,
      read_ts: HlcTs::new(t0, 1),
      ttl_ms: 2_000,
    })
    .await?;
  let renewed = mgr.renew_reader(&lease, 2_000).await?;
  mgr.release_reader(&renewed).await?;

  // `advance_read_floor` must wait on `guard_write_lock` while the ceiling write is in flight.
  let reports = [MemberSafeReport {
    member: m,
    owner_epoch: epoch,
    coverage_ver: 1,
    oldest_active_ts: None,
    safe_upper_ts: HlcTs::new(t0, 1),
    observed_at_ms: t0,
    ttl_ms: 2_000,
  }];
  let mut pending_floor = pin!(mgr.advance_read_floor(shard, epoch, 1, &reports));
  poll_fn(|cx| {
    assert!(pending_floor.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;

  // Releasing the ceiling write lets both `reserve_read` and `advance_read_floor` succeed cleanly.
  obj.release();
  pending_ceiling.await?;
  let proof = pending_floor.await?;
  assert_eq!(proof.floor, HlcTs::new(t0, 1));
  assert_eq!(
    mgr.served_through(shard, epoch)?,
    HlcTs::new(t0, 1).max(HlcTs::ZERO)
  );
  assert!(HlcTs::new(t0 + READ_RESERVE_MS, 0) > HlcTs::new(t0, 1));

  let _ = fs::remove_dir_all(dir);
  Ok(())
}
