//! Regression tests for coalesced concurrent `reserve_read` ceiling publication.

pub mod common;

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  task::Poll,
};
use std::{error::Error, fs, rc::Rc};

use anydb_kv_shard::{READ_RESERVE_MS, ShardErr, ShardLeaseClient};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use common::make_mgr;
use hio::yield_now;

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

#[derive(Clone)]
struct CountingGuardObj {
  inner: MemObjStore,
  guard_puts: Rc<Cell<usize>>,
  fail_next_guard_put: Rc<Cell<bool>>,
}

impl ObjStreamStore for CountingGuardObj {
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

impl ObjStore for CountingGuardObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.guard") {
      self.guard_puts.set(self.guard_puts.get().saturating_add(1));
      // Yield so concurrent reserve_read callers join the in-flight batch.
      for _ in 0..8 {
        yield_now().await;
      }
      if self.fail_next_guard_put.replace(false) {
        return Err(ObjErr::Backend("injected guard put failure".into()));
      }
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
async fn cl1_02_concurrent_reserve_read_coalesces_single_publish() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let guard_puts = Rc::new(Cell::new(0_usize));
  let fail_next = Rc::new(Cell::new(false));
  let obj = CountingGuardObj {
    inner: store,
    guard_puts: Rc::clone(&guard_puts),
    fail_next_guard_put: Rc::clone(&fail_next),
  };
  let clock = Rc::new(Cell::new(1_000_u64));
  let (dir, mgr) = make_mgr("cl1-02-coalesce", NodeId(1), 5_000, obj, Rc::clone(&clock)).await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  );
  let shard = ShardId(6102);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  guard_puts.set(0);

  let low_ts = HlcTs::new(clock.get(), 1);
  let high_ts = HlcTs::new(clock.get(), 2);
  let mut tasks = Vec::new();
  for idx in 0..12_usize {
    let mgr = Rc::clone(&mgr);
    let clock = Rc::clone(&clock);
    let ts = if idx % 2 == 0 { low_ts } else { high_ts };
    tasks.push(hio::spawn_local(async move {
      let guard = mgr.admit_read(shard, epoch, ts, clock.get())?;
      mgr.reserve_read(&guard).await?;
      mgr.validate_read(&guard, clock.get())?;
      Ok::<HlcTs, ShardErr>(ts)
    }));
  }
  for task in tasks {
    let _ts = task.await??;
  }

  assert_eq!(
    guard_puts.get(),
    1,
    "concurrent reserve_read within the same ceiling must share one durable publish"
  );
  assert_eq!(mgr.served_through(shard, epoch)?, high_ts);
  let ceiling = HlcTs::new(low_ts.physical_ms + READ_RESERVE_MS, 0);
  assert!(ceiling >= high_ts);

  // A later timestamp beyond the ceiling still allocates one follow-up batch.
  guard_puts.set(0);
  let beyond = HlcTs::new(low_ts.physical_ms + READ_RESERVE_MS + 1, 0);
  let beyond_task = {
    let mgr = Rc::clone(&mgr);
    let clock = Rc::clone(&clock);
    hio::spawn_local(async move {
      let guard = mgr.admit_read(shard, epoch, beyond, clock.get())?;
      mgr.reserve_read(&guard).await?;
      Ok::<(), ShardErr>(())
    })
  };
  beyond_task.await??;
  assert_eq!(guard_puts.get(), 1);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn cl1_02_flight_drop_releases_window_slot_and_wakes_waiter() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let guard_puts = Rc::new(Cell::new(0_usize));
  let fail_next = Rc::new(Cell::new(false));
  let obj = CountingGuardObj {
    inner: store,
    guard_puts: Rc::clone(&guard_puts),
    fail_next_guard_put: Rc::clone(&fail_next),
  };
  let clock = Rc::new(Cell::new(3_000_u64));
  let (dir, mgr) = make_mgr(
    "cl1-02-flight-drop",
    NodeId(1),
    5_000,
    obj,
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  );
  let shard = ShardId(6104);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  guard_puts.set(0);

  let ts = HlcTs::new(clock.get(), 1);
  let leader_guard = mgr.admit_read(shard, epoch, ts, clock.get())?;
  let waiter_guard = mgr.admit_read(shard, epoch, ts, clock.get())?;
  let mut leader = Box::pin(mgr.reserve_read(&leader_guard));
  poll_fn(|cx| {
    assert!(leader.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;
  assert_eq!(guard_puts.get(), 1);

  let mut waiter = Box::pin(mgr.reserve_read(&waiter_guard));
  poll_fn(|cx| {
    assert!(waiter.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;
  assert_eq!(
    guard_puts.get(),
    1,
    "waiter must join the in-flight ceiling batch"
  );

  // Dropping the leader must release the window slot and notify coalesced waiters.
  drop(leader);
  let res = waiter.await;
  assert!(
    matches!(res, Err(ShardErr::ReadProtection { .. })),
    "waiter must fail closed after the leader is dropped: {res:?}"
  );
  assert_eq!(
    guard_puts.get(),
    1,
    "awakened waiter must not issue another ceiling write"
  );
  assert!(
    mgr
      .unconfirmed_read_guard(shard, epoch)
      .is_some_and(|detail| detail.contains("publish_ceiling")),
    "the cancelled ceiling receipt must remain visible"
  );
  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn cl1_02_coalesced_waiters_fail_closed_on_lost_ceiling_receipt() -> Result<(), Box<dyn Error>>
{
  let store = MemObjStore::new();
  let guard_puts = Rc::new(Cell::new(0_usize));
  let fail_next = Rc::new(Cell::new(false));
  let obj = CountingGuardObj {
    inner: store,
    guard_puts: Rc::clone(&guard_puts),
    fail_next_guard_put: Rc::clone(&fail_next),
  };
  let clock = Rc::new(Cell::new(2_000_u64));
  let (dir, mgr) = make_mgr(
    "cl1-02-fail-closed",
    NodeId(1),
    5_000,
    obj,
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster
        .driver(NodeId(1))
        .ok_or("missing consensus driver")?,
    },
  );
  let shard = ShardId(6103);
  let grant = client.acquire(shard).await?;
  let epoch = grant.epoch;
  guard_puts.set(0);
  fail_next.set(true);

  let ts = HlcTs::new(clock.get(), 1);
  let mut tasks = Vec::new();
  for _ in 0..8_usize {
    let mgr = Rc::clone(&mgr);
    let clock = Rc::clone(&clock);
    tasks.push(hio::spawn_local(async move {
      let guard = mgr.admit_read(shard, epoch, ts, clock.get())?;
      mgr.reserve_read(&guard).await
    }));
  }
  for task in tasks {
    let res = task.await?;
    assert!(
      matches!(res, Err(ShardErr::ReadProtection { .. })),
      "coalesced waiters must fail closed on an ambiguous ceiling receipt: {res:?}"
    );
  }
  assert_eq!(
    guard_puts.get(),
    1,
    "fail-closed waiters must not reissue additional ceiling writes"
  );
  assert!(
    mgr
      .unconfirmed_read_guard(shard, epoch)
      .is_some_and(|detail| detail.contains("publish_ceiling")),
    "the first lost ceiling receipt must remain visible"
  );
  let _ = fs::remove_dir_all(dir);
  Ok(())
}
