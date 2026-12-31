//! Regression tests for `PF2_03`: `WalRepStore` superseded repair and cooled-replica fallback.

use core::{
  future::{Future, pending},
  pin::Pin,
};
use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, ReplicaProbe, WalRepStore, probe_replica};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;

type AsyncHook = Rc<RefCell<Option<Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>>>>;

#[derive(Clone, Default)]
struct HookReplica {
  inner: MemObjStore,
  stall_scan: Rc<Cell<bool>>,
  fail_all: Rc<Cell<bool>>,
  fail_put: Rc<Cell<bool>>,
  get_cnt: Rc<Cell<usize>>,
  on_slot_get_key: Rc<RefCell<Option<String>>>,
  on_slot_get: AsyncHook,
}

impl HookReplica {
  fn sharing(inner: MemObjStore) -> Self {
    Self {
      inner,
      ..Self::default()
    }
  }

  fn arm_slot_get<F, Fut>(&self, mkey: &str, hook: F)
  where
    F: FnOnce() -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
  {
    *self.on_slot_get_key.borrow_mut() = Some(mkey.to_owned());
    *self.on_slot_get.borrow_mut() = Some(Box::new(move || Box::pin(hook())));
  }

  async fn maybe_fire_slot_get(&self, key: &ObjKey) {
    let matched = self.on_slot_get_key.borrow().as_deref() == Some(key.as_str());
    if !matched {
      return;
    }
    let hook = self.on_slot_get.borrow_mut().take();
    if let Some(f) = hook {
      *self.on_slot_get_key.borrow_mut() = None;
      f().await;
    }
  }
}

impl ObjStore for HookReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail_all.get() || self.fail_put.get() {
      return Err(ObjErr::RpcTransient("simulated put transient failure"));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.maybe_fire_slot_get(key).await;
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated get transient failure"));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated range transient failure"));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated head transient failure"));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated delete transient failure"));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if matches!(req, ReadPageReq::Scan(_)) && self.stall_scan.get() {
      pending::<()>().await;
    }
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient(
        "simulated read_page transient failure",
      ));
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient(
        "simulated list_page transient failure",
      ));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.fail_all.get() {
      return Err(ObjErr::RpcTransient("simulated fence transient failure"));
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for HookReplica {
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

fn make_pair(
  budget: Duration,
  cooldown: Duration,
) -> ObjResult<(
  WalRepStore<HookReplica>,
  WalRepStore<HookReplica>,
  [HookReplica; 3],
)> {
  let reps = [
    HookReplica::default(),
    HookReplica::default(),
    HookReplica::default(),
  ];
  let wal_nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  let peer_nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), HookReplica::sharing(s.inner.clone())))
    .collect();
  let wal = WalRepStore::with_writer_id(wal_nodes, 1)?
    .with_resolve_budget(budget)
    .with_cooldown(cooldown);
  let peer = WalRepStore::with_writer_id(peer_nodes, 2)?
    .with_resolve_budget(budget)
    .with_cooldown(cooldown);
  Ok((wal, peer, reps))
}

#[hio::test]
async fn live_catalog_scan_succeeds_when_repair_sees_concurrent_overwrite()
-> Result<(), Box<dyn Error>> {
  let (wal, peer, reps) = make_pair(Duration::from_millis(20), Duration::from_secs(5))?;
  let k1 = ObjKey::parse("pf2_03/live/a")?;
  let k2 = ObjKey::parse("pf2_03/live/b")?;

  // Seed both keys on [r0, r2] while r1 is offline so `slot_quorum([r0, r1])` needs repair.
  assert!(wal.set_online("r1", false));
  wal.put(&k1, b"v1-a", PutCond::if_absent()).await?;
  wal.put(&k2, b"v1-b", PutCond::if_absent()).await?;
  assert!(wal.set_online("r1", true));

  // Stall r2 scans so `slot_quorum` collects [r0, r1] with `holder_li = [0]`.
  reps[2].stall_scan.set(true);

  let peer_bg = peer.clone();
  let k1_bg = k1.clone();
  reps[1].arm_slot_get("m/pf2_03/live/a", move || async move {
    let _ = peer_bg
      .put(&k1_bg, b"v2-overwrite", PutCond::overwrite())
      .await;
  });

  let scan = ListPageReq::prefix("pf2_03/live/", 8);
  let page = wal.read_page(ReadPageReq::Scan(&scan)).await?;
  assert_eq!(page.item_li.len(), 2);
  assert_eq!(page.item_li[0].meta.key, k1);
  assert_eq!(page.item_li[0].data, b"v1-a");
  assert_eq!(page.item_li[1].meta.key, k2);
  assert_eq!(page.item_li[1].data, b"v1-b");

  reps[2].stall_scan.set(false);
  assert_eq!(wal.get(&k1).await?.data, b"v2-overwrite");
  Ok(())
}

#[hio::test]
async fn live_catalog_scan_succeeds_when_repair_sees_concurrent_delete_and_paginates()
-> Result<(), Box<dyn Error>> {
  let (wal, peer, reps) = make_pair(Duration::from_millis(20), Duration::from_secs(5))?;
  let k1 = ObjKey::parse("pf2_03/del/a")?;
  let k2 = ObjKey::parse("pf2_03/del/b")?;

  assert!(wal.set_online("r1", false));
  wal.put(&k1, b"v1-del-a", PutCond::if_absent()).await?;
  wal.put(&k2, b"v1-del-b", PutCond::if_absent()).await?;
  assert!(wal.set_online("r1", true));
  reps[2].stall_scan.set(true);

  let peer_bg = peer.clone();
  let k1_bg = k1.clone();
  reps[1].arm_slot_get("m/pf2_03/del/a", move || async move {
    let _ = peer_bg.delete(&k1_bg, DeleteCond::any()).await;
  });

  let p1 = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/del/", 1)))
    .await?;
  assert_eq!(p1.item_li.len(), 1);
  assert_eq!(p1.item_li[0].meta.key, k1);
  assert_eq!(p1.item_li[0].data, b"v1-del-a");
  assert!(p1.next_cursor.is_some());

  let mut scan2 = ListPageReq::prefix("pf2_03/del/", 4);
  scan2.start_after = p1.next_cursor;
  let p2 = wal.read_page(ReadPageReq::Scan(&scan2)).await?;
  assert_eq!(p2.item_li.len(), 1);
  assert_eq!(p2.item_li[0].meta.key, k2);
  assert_eq!(p2.item_li[0].data, b"v1-del-b");
  assert!(p2.next_cursor.is_none());

  reps[2].stall_scan.set(false);
  assert!(matches!(wal.get(&k1).await, Err(ObjErr::NotFound)));
  Ok(())
}

#[hio::test]
async fn tombstone_catalog_scan_handles_concurrent_recreate_and_redelete()
-> Result<(), Box<dyn Error>> {
  // Case A: tombstone superseded by concurrent recreate -> scan returns recreated live object.
  let (wal, peer, reps) = make_pair(Duration::from_millis(20), Duration::from_secs(5))?;
  let k1 = ObjKey::parse("pf2_03/tomb/a")?;
  let k2 = ObjKey::parse("pf2_03/tomb/b")?;
  wal.put(&k1, b"v1", PutCond::if_absent()).await?;
  wal.put(&k2, b"b-ok", PutCond::if_absent()).await?;
  assert!(wal.set_online("r1", false));
  assert!(wal.delete(&k1, DeleteCond::any()).await?);
  assert!(wal.set_online("r1", true));
  reps[2].stall_scan.set(true);

  let peer_bg = peer.clone();
  let k1_bg = k1.clone();
  reps[1].arm_slot_get("m/pf2_03/tomb/a", move || async move {
    let _ = peer_bg
      .put(&k1_bg, b"recreated-v3", PutCond::overwrite())
      .await;
  });

  let page = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/tomb/", 8)))
    .await?;
  assert_eq!(page.item_li.len(), 2);
  assert_eq!(page.item_li[0].meta.key, k1);
  assert_eq!(page.item_li[0].data, b"recreated-v3");
  assert_eq!(page.item_li[1].meta.key, k2);
  assert_eq!(page.item_li[1].data, b"b-ok");

  // Case B: tombstone superseded by recreate + delete -> scan skips k1 and returns k2.
  let (wal2, peer2, reps2) = make_pair(Duration::from_millis(20), Duration::from_secs(5))?;
  let k3 = ObjKey::parse("pf2_03/tomb2/a")?;
  let k4 = ObjKey::parse("pf2_03/tomb2/b")?;
  wal2.put(&k3, b"v1", PutCond::if_absent()).await?;
  wal2.put(&k4, b"b-still-live", PutCond::if_absent()).await?;
  assert!(wal2.set_online("r1", false));
  assert!(wal2.delete(&k3, DeleteCond::any()).await?);
  assert!(wal2.set_online("r1", true));
  reps2[2].stall_scan.set(true);

  let peer2_bg = peer2.clone();
  let k3_bg = k3.clone();
  reps2[1].arm_slot_get("m/pf2_03/tomb2/a", move || async move {
    let _ = peer2_bg
      .put(&k3_bg, b"recreated", PutCond::overwrite())
      .await;
    let _ = peer2_bg.delete(&k3_bg, DeleteCond::any()).await;
  });

  let page2 = wal2
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/tomb2/", 8)))
    .await?;
  assert_eq!(page2.item_li.len(), 1);
  assert_eq!(page2.item_li[0].meta.key, k4);
  assert_eq!(page2.item_li[0].data, b"b-still-live");
  Ok(())
}

#[hio::test]
async fn repair_committed_falls_back_to_cooled_replica_when_non_cooled_target_fails()
-> Result<(), Box<dyn Error>> {
  let (wal, peer, reps) = make_pair(Duration::from_millis(40), Duration::from_secs(5))?;
  let trip_key = ObjKey::parse("pf2_03/cool/trip")?;

  // Trip cooldown on r2 (2 consecutive failures while r1 is offline), then clear r2 fault.
  reps[2].fail_all.set(true);
  assert!(wal.set_online("r1", false));
  for _ in 0..2 {
    let res = wal.get(&trip_key).await;
    assert!(matches!(res, Err(ObjErr::QuorumUnavailable(_))));
  }
  assert!(wal.set_online("r1", true));
  reps[2].fail_all.set(false);

  // Case A: Happy path repairs healthy r1 without waking cooled r2.
  let k_happy = ObjKey::parse("pf2_03/cool/happy")?;
  assert!(peer.set_online("r1", false));
  peer
    .put(&k_happy, b"happy-v1", PutCond::if_absent())
    .await?;
  assert!(peer.set_online("r1", true));
  let before_r2_gets = reps[2].get_cnt.get();
  let happy_page = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/cool/h", 8)))
    .await?;
  assert_eq!(happy_page.item_li.len(), 1);
  assert_eq!(happy_page.item_li[0].data, b"happy-v1");
  assert_eq!(reps[2].get_cnt.get(), before_r2_gets);

  // Case B: When non-cooled target r1 fails put, repair_committed falls back to cooled r2,
  // copies the blob + slot to r2, and succeeds instead of failing with QuorumUnavailable.
  let k_fb = ObjKey::parse("pf2_03/cool/fallback")?;
  assert!(peer.set_online("r2", false));
  peer.put(&k_fb, b"fb-payload", PutCond::if_absent()).await?;
  assert!(peer.set_online("r2", true));
  // Remove k_fb from r1 so only r0 holds it when `slot_quorum([r0, r1])` runs.
  let m_fb = ObjKey::parse("m/pf2_03/cool/fallback")?;
  assert!(reps[1].inner.delete(&m_fb, DeleteCond::any()).await?);
  assert!(matches!(
    probe_replica(&reps[2].inner, &k_fb).await?,
    ReplicaProbe::Empty
  ));

  reps[1].fail_put.set(true);
  let fb_page = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/cool/f", 8)))
    .await?;
  assert_eq!(fb_page.item_li.len(), 1);
  assert_eq!(fb_page.item_li[0].meta.key, k_fb);
  assert_eq!(fb_page.item_li[0].data, b"fb-payload");
  assert!(matches!(
    probe_replica(&reps[2].inner, &k_fb).await?,
    ReplicaProbe::Committed { data, .. } if data == b"fb-payload"
  ));

  // Case C: If both r1 and cooled r2 fail repair, repair_committed still fails with QuorumUnavailable.
  let k_both = ObjKey::parse("pf2_03/cool/both-fail")?;
  // Re-trip r2 cooldown and leave k_both only on r0.
  reps[2].fail_all.set(true);
  assert!(wal.set_online("r1", false));
  for _ in 0..2 {
    let _ = wal.get(&trip_key).await;
  }
  assert!(wal.set_online("r1", true));
  reps[2].fail_all.set(false);

  assert!(peer.set_online("r2", false));
  peer.put(&k_both, b"both-v1", PutCond::if_absent()).await?;
  assert!(peer.set_online("r2", true));
  let m_both = ObjKey::parse("m/pf2_03/cool/both-fail")?;
  assert!(reps[1].inner.delete(&m_both, DeleteCond::any()).await?);

  reps[1].fail_put.set(true);
  reps[2].fail_put.set(true);
  let err = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("pf2_03/cool/b", 8)))
    .await
    .unwrap_err();
  assert!(matches!(err, ObjErr::QuorumUnavailable(_)));
  Ok(())
}
