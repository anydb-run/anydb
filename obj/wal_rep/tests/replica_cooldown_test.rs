//! Tests for temporary per-replica cooldown circuit breaker and quorum recovery.

use core::{
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::Cell,
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

#[derive(Clone)]
struct FaultyReplica {
  inner: MemObjStore,
  hang_scan: Rc<Cell<bool>>,
  hang_commit_put: Rc<Cell<bool>>,
  fail_all: Rc<Cell<bool>>,
  scan_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
}

impl FaultyReplica {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      hang_scan: Rc::new(Cell::new(false)),
      hang_commit_put: Rc::new(Cell::new(false)),
      fail_all: Rc::new(Cell::new(false)),
      scan_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for FaultyReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    if self.hang_commit_put.get()
      && key.as_str().starts_with("m/")
      && data.get(..4) == Some(b"WRS2")
      && data.get(6).is_some_and(|&f| (f & 0b11) == 0b01)
    {
      pending::<()>().await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if matches!(req, ReadPageReq::Scan(_)) {
      self.scan_cnt.set(self.scan_cnt.get() + 1);
      if self.hang_scan.get() {
        pending::<()>().await;
      }
      if self.fail_all.get() {
        return Err(ObjErr::RpcTransient("simulated scan timeout"));
      }
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated list timeout"));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated fence timeout"));
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultyReplica {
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

fn make_store_with_writer_id(
  reps: &[FaultyReplica; 3],
  writer_id: u64,
  budget: Duration,
  cooldown: Duration,
) -> ObjResult<WalRepStore<FaultyReplica>> {
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  Ok(
    WalRepStore::with_writer_id(nodes, writer_id)?
      .with_resolve_budget(budget)
      .with_cooldown(cooldown),
  )
}

fn make_store(
  budget: Duration,
  cooldown: Duration,
) -> ObjResult<(WalRepStore<FaultyReplica>, [FaultyReplica; 3])> {
  let reps = [
    FaultyReplica::new(),
    FaultyReplica::new(),
    FaultyReplica::new(),
  ];
  let store = make_store_with_writer_id(&reps, 1, budget, cooldown)?;
  Ok((store, reps))
}

#[hio::test]
async fn consecutive_timeouts_trip_cooldown_and_skip_resolve_stalls() -> Result<(), Box<dyn Error>>
{
  let budget = Duration::from_millis(120);
  let cooldown = Duration::from_millis(220);
  let (wal, reps) = make_store(budget, cooldown)?;
  // Separate writer handle creates [r0, r2] divergence without resetting `wal`'s cooldown state.
  let writer2 = make_store_with_writer_id(&reps, 2, budget, cooldown)?;
  assert!(writer2.set_online("r1", false));

  // Hang r2 scans so diverged read_page probes burn resolve_budget on r2.
  reps[2].hang_scan.set(true);
  let scan = ListPageReq::prefix("cd/", 8);

  // First two consecutive scan timeouts on fresh divergence trip the cooldown circuit breaker on r2.
  for idx in 1..=2 {
    let key = ObjKey::parse(&format!("cd/item-{idx}"))?;
    writer2.put(&key, b"v1", PutCond::if_absent()).await?;
    let t0 = Instant::now();
    let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
    assert_eq!(page.item_li.len(), idx);
    assert!(
      t0.elapsed() >= Duration::from_millis(90),
      "expected initial resolve_budget wait before cooldown trips"
    );
  }
  assert_eq!(reps[2].scan_cnt.get(), 2);

  // Introduce fresh divergence between r0 and r1 while r2 is in cooldown.
  let k3 = ObjKey::parse("cd/item-3")?;
  writer2.put(&k3, b"v3", PutCond::if_absent()).await?;

  let t_fast = Instant::now();
  let fast_page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(fast_page.item_li.len(), 3);
  assert!(
    t_fast.elapsed() < Duration::from_millis(60),
    "cooled replica must be skipped without burning resolve_budget, took {:?}",
    t_fast.elapsed()
  );
  assert_eq!(reps[2].scan_cnt.get(), 2);

  // Quorum writes still succeed on [r0, r1] while r2 is cooled down.
  let k4 = ObjKey::parse("cd/item-4")?;
  wal.put(&k4, b"v4", PutCond::if_absent()).await?;
  assert_eq!(wal.get(&k4).await?.data, b"v4");

  // Once cooldown expires and r2 recovers, a newly diverged read_page probes r2 again.
  reps[2].hang_scan.set(false);
  sleep(cooldown + Duration::from_millis(40)).await;
  let k5 = ObjKey::parse("cd/item-5")?;
  writer2.put(&k5, b"v5", PutCond::if_absent()).await?;
  let after = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(after.item_li.len(), 5);
  assert!(reps[2].scan_cnt.get() >= 3);
  Ok(())
}

#[hio::test]
async fn cooldown_recovers_immediately_on_successful_rpc_and_protects_unresolved_prepare()
-> Result<(), Box<dyn Error>> {
  let budget = Duration::from_millis(80);
  let cooldown = Duration::from_secs(5);
  let (wal, reps) = make_store(budget, cooldown)?;
  let writer2 = make_store_with_writer_id(&reps, 2, budget, cooldown)?;

  let k1 = ObjKey::parse("cd/recover-1")?;
  wal.put(&k1, b"init", PutCond::if_absent()).await?;
  let k_prep = ObjKey::parse("prep/item-1")?;
  wal.put(&k_prep, b"v1", PutCond::if_absent()).await?;
  // Ensure r2 also holds committed v1 before cooling r2 down (quorum put drops the 3rd replica).
  assert!(wal.set_online("r0", false));
  assert_eq!(wal.get(&k_prep).await?.data, b"v1");
  assert!(wal.set_online("r0", true));

  // Trigger 2 consecutive RPC failures on r2 via get with r1 offline.
  reps[2].fail_all.set(true);
  assert!(wal.set_online("r1", false));
  for _ in 0..2 {
    let err = wal.get(&k1).await;
    assert!(matches!(err, Err(ObjErr::QuorumUnavailable(_))));
  }
  assert!(wal.set_online("r1", true));
  reps[2].fail_all.set(false);

  // Verify r2 is currently cooled down and skipped by diverged read_page.
  assert!(writer2.set_online("r1", false));
  let k2 = ObjKey::parse("cd/recover-2")?;
  writer2.put(&k2, b"v2", PutCond::if_absent()).await?;
  let prev_r2_scans = reps[2].scan_cnt.get();
  let scan = ListPageReq::prefix("cd/", 8);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li.len(), 2);
  assert_eq!(reps[2].scan_cnt.get(), prev_r2_scans);

  // Unresolved prepare on r1 while r2 is cooled down must fail fast with UnresolvedPrepare.
  let prep_wal = make_store_with_writer_id(&reps, 99, budget, cooldown)?;
  assert!(prep_wal.set_online("r0", false));
  reps[1].hang_commit_put.set(true);
  reps[2].hang_commit_put.set(true);
  {
    let mut fut = pin!(prep_wal.put(&k_prep, b"v2-prep", PutCond::if_version(1)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  reps[1].hang_commit_put.set(false);
  reps[2].hang_commit_put.set(false);

  let t_prep = Instant::now();
  let prep_res = wal.put(&k_prep, b"v2-race", PutCond::if_version(1)).await;
  assert!(matches!(prep_res, Err(ObjErr::UnresolvedPrepare(_))));
  assert!(t_prep.elapsed() < Duration::from_millis(50));

  // Force fallback by taking r1 offline; successful RPC must clear r2's cooldown immediately.
  assert!(wal.set_online("r1", false));
  assert_eq!(wal.get(&k1).await?.data, b"init");
  assert!(wal.set_online("r1", true));

  // Now create divergence again; r2 must be active immediately even though cooldown was 5s.
  assert!(writer2.set_online("r0", false));
  assert!(writer2.set_online("r1", true));
  let k3 = ObjKey::parse("cd/recover-3")?;
  writer2.put(&k3, b"v3", PutCond::if_absent()).await?;

  let before_r2_scans = reps[2].scan_cnt.get();
  let page2 = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page2.item_li.len(), 3);
  assert!(reps[2].scan_cnt.get() > before_r2_scans);
  Ok(())
}

#[hio::test]
async fn cooled_fallback_does_not_mask_failed_online_replica_with_committed_prepare()
-> Result<(), Box<dyn Error>> {
  let budget = Duration::from_millis(80);
  let cooldown = Duration::from_millis(200);
  let (wal, reps) = make_store(budget, cooldown)?;

  let key = ObjKey::parse("cd/fallback-unresolved")?;
  wal.put(&key, b"v1", PutCond::if_absent()).await?;

  // Leave r0 at (committed=v1, prepared=v2), commit v2 on r1, and leave r2 at committed=v1.
  let prep_wal = make_store_with_writer_id(&reps, 77, budget, cooldown)?;
  assert!(prep_wal.set_online("r2", false));
  reps[0].hang_commit_put.set(true);
  {
    let mut fut = pin!(prep_wal.put(&key, b"v2", PutCond::if_version(1)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  reps[0].hang_commit_put.set(false);

  // Trip cooldown on r2 using a separate key while r1 is offline, then restore r2 health.
  let trip_key = ObjKey::parse("cd/trip-cooldown")?;
  reps[2].fail_all.set(true);
  assert!(wal.set_online("r1", false));
  for _ in 0..2 {
    let err = wal.get(&trip_key).await;
    assert!(matches!(err, Err(ObjErr::QuorumUnavailable(_))));
  }
  assert!(wal.set_online("r1", true));
  reps[2].fail_all.set(false);

  // Make r1 return RpcTransient so discover_quorum falls back to cooled r2 and collects [r0, r2].
  // Even though responses.len() == online.len(), r1 is missing so v1 must not be returned.
  reps[1].fail_all.set(true);
  let before_r2_gets = reps[2].get_cnt.get();
  let res = wal.get(&key).await;
  assert!(matches!(res, Err(ObjErr::UnresolvedPrepare(_))));
  assert!(reps[2].get_cnt.get() > before_r2_gets);

  // Once r1 recovers and its cooldown expires, the committed v2 value is readable.
  reps[1].fail_all.set(false);
  sleep(cooldown + Duration::from_millis(40)).await;
  assert_eq!(wal.get(&key).await?.data, b"v2");
  Ok(())
}
