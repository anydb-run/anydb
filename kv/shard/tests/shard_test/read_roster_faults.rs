//! Coverage roster publish receipt loss, readback fault, and cancellation poisoning tests.

use anydb_kv_shard::ReaderLease;
use anydb_spi_obj::{
  ListPage, ObjData, ObjMeta, ObjResult, ObjStreamStore, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};

use super::{
  read_roster::{member, read_protection_reason, reg_req, report, roster, roster_ver_of},
  *,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RosterFault {
  LostReply,
  ReadbackPayload,
  ReadbackNotFound,
}

#[derive(Clone)]
struct RosterFaultStore {
  inner: FaultObjStore,
  roster_fault: Rc<Cell<Option<RosterFault>>>,
  pending_readback: Rc<Cell<Option<RosterFault>>>,
}

impl RosterFaultStore {
  fn new() -> Self {
    Self {
      inner: FaultObjStore::new(MemObjStore::new()),
      roster_fault: Rc::new(Cell::new(None)),
      pending_readback: Rc::new(Cell::new(None)),
    }
  }

  fn arm_put_hang(&self) {
    self.inner.arm_put_hang();
  }

  fn clear_faults(&self) {
    self.inner.clear_faults();
    self.roster_fault.set(None);
    self.pending_readback.set(None);
  }
}

impl ObjStore for RosterFaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/read.roster") {
      match self.roster_fault.get() {
        Some(RosterFault::LostReply) => {
          self.roster_fault.set(None);
          let _ = self.inner.put(key, data, cond).await?;
          return Err(ObjErr::Backend("lost roster reply".into()));
        }
        Some(RosterFault::ReadbackPayload | RosterFault::ReadbackNotFound) => {
          let fault = self.roster_fault.take();
          let meta = self.inner.put(key, data, cond).await?;
          self.pending_readback.set(fault);
          return Ok(meta);
        }
        None => {}
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let mut raw = self.inner.get(key).await?;
    if key.as_str().ends_with("/read.roster")
      && let Some(fault) = self.pending_readback.take()
    {
      match fault {
        RosterFault::ReadbackPayload => raw.data[20] ^= 1,
        RosterFault::ReadbackNotFound => return Err(ObjErr::NotFound),
        RosterFault::LostReply => {}
      }
    }
    Ok(raw)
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

impl ObjStreamStore for RosterFaultStore {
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

#[hio::test]
async fn ul1_24_roster_lost_receipt_poisons_epoch_and_successor_recovers() {
  let store = RosterFaultStore::new();
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = common::make_mgr(
    "roster-lost",
    NodeId(1),
    1_000,
    store.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2805);
  let roster_key = ObjKey::parse("shard/2805/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  let ver1 = store.inner.get(&roster_key).await.unwrap();
  let lease = mgr
    .register_reader(&reg_req(shard, epoch, 1, m1, 1_001))
    .await
    .unwrap();

  store.roster_fault.set(Some(RosterFault::LostReply));
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(2, &[m1, m2]))
    .await
    .unwrap_err();
  assert!(matches!(err, ShardErr::ReadProtection { .. }), "{err:?}");
  assert_eq!(store.roster_fault.get(), None);
  assert_eq!(mgr.active_coverage(shard, epoch).unwrap(), None);
  let durable = store.inner.get(&roster_key).await.unwrap();
  assert!(durable.meta.version > ver1.meta.version);
  assert_eq!(roster_ver_of(&durable.data), 2);

  let err = mgr
    .register_reader(&reg_req(shard, epoch, 2, m1, 1_002))
    .await
    .unwrap_err();
  let reason = read_protection_reason(err);
  assert!(reason.contains("unconfirmed read roster"), "{reason}");
  assert!(reason.contains("phase=install_roster"), "{reason}");
  assert!(reason.contains("lost roster reply"), "{reason}");
  assert!(reason.contains(&format!("shard={}", shard.0)), "{reason}");
  assert!(reason.contains(&format!("epoch={}", epoch.0)), "{reason}");

  let err = mgr.renew_reader(&lease, 5_000).await.unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "renew must be rejected after roster receipt loss"
  );
  let err = mgr
    .advance_read_floor(
      shard,
      epoch,
      2,
      &[
        report(m1, epoch, 2, 1_200, clock.get()),
        report(m2, epoch, 2, 1_200, clock.get()),
      ],
    )
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "floor advancement must be rejected after roster receipt loss"
  );
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(3, &[m1, m2]))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "same-epoch roster writes must stay rejected"
  );
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1]))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "poisoned roster must be reported before monotonicity checks"
  );
  assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), None);

  // A newly inherited epoch trusts the durable roster and resumes normal use.
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);
  let next = client.acquire(shard).await.unwrap();
  assert!(next.epoch.0 > epoch.0);
  assert_eq!(
    mgr
      .inherited_coverage(shard, next.epoch)
      .unwrap()
      .unwrap()
      .0,
    2
  );
  assert_eq!(
    mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
    2
  );
  let fresh = mgr
    .register_reader(&reg_req(shard, next.epoch, 7, m1, 1_100))
    .await
    .unwrap();
  mgr.renew_reader(&fresh, 5_000).await.unwrap();
  mgr
    .set_coverage_roster(shard, next.epoch, roster(3, &[m1, m2]))
    .await
    .unwrap();
  assert_eq!(
    mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
    3
  );
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_roster_readback_faults_poison_epoch() {
  let store = RosterFaultStore::new();
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = common::make_mgr(
    "roster-readback",
    NodeId(1),
    1_000,
    store.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let m1 = member(1, 0, 1);
  for (idx, fault) in [RosterFault::ReadbackPayload, RosterFault::ReadbackNotFound]
    .into_iter()
    .enumerate()
  {
    let shard = ShardId(2806 + idx as u64);
    let roster_key = ObjKey::parse(&format!("shard/{}/read.roster", shard.0)).unwrap();
    let grant = client.acquire(shard).await.unwrap();
    let epoch = grant.epoch;
    mgr
      .set_coverage_roster(shard, epoch, roster(1, &[m1]))
      .await
      .unwrap();
    store.roster_fault.set(Some(fault));
    let err = mgr
      .set_coverage_roster(shard, epoch, roster(2, &[m1]))
      .await
      .unwrap_err();
    assert!(
      matches!(err, ShardErr::ReadProtection { .. }),
      "{fault:?}: {err:?}"
    );
    assert_eq!(store.roster_fault.get(), None);
    assert_eq!(mgr.active_coverage(shard, epoch).unwrap(), None);

    let err = mgr
      .register_reader(&reg_req(shard, epoch, 5, m1, 1_010))
      .await
      .unwrap_err();
    let reason = read_protection_reason(err);
    assert!(
      reason.contains("unconfirmed read roster"),
      "{fault:?}: {reason}"
    );
    assert!(
      reason.contains("phase=install_roster"),
      "{fault:?}: {reason}"
    );
    if fault == RosterFault::ReadbackPayload {
      assert!(
        reason.contains("differs from committed receipt"),
        "{fault:?}: {reason}"
      );
    }
    let stale_lease = ReaderLease {
      shard,
      epoch,
      coverage_ver: 1,
      reader_id: 9,
      token: 1,
      member: m1,
      read_ts: HlcTs::new(1_010, 0),
      expire_ms: clock.get() + 1_000,
    };
    let err = mgr.renew_reader(&stale_lease, 5_000).await.unwrap_err();
    assert!(
      read_protection_reason(err).contains("unconfirmed read roster"),
      "{fault:?} renew must be rejected after roster readback failure"
    );
    let err = mgr
      .advance_read_floor(shard, epoch, 2, &[report(m1, epoch, 2, 1_200, clock.get())])
      .await
      .unwrap_err();
    assert!(
      read_protection_reason(err).contains("unconfirmed read roster"),
      "{fault:?} floor advancement must be rejected after roster readback failure"
    );
    assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), None);
    let err = mgr
      .set_coverage_roster(shard, epoch, roster(3, &[m1]))
      .await
      .unwrap_err();
    assert!(
      read_protection_reason(err).contains("unconfirmed read roster"),
      "{fault:?} retry must stay rejected"
    );
    assert_eq!(
      roster_ver_of(&store.inner.get(&roster_key).await.unwrap().data),
      2
    );

    client.revoke(grant).await.unwrap();
    clock.set(grant.expire_ms.0 + 100);
    let next = client.acquire(shard).await.unwrap();
    assert!(next.epoch.0 > epoch.0);
    assert_eq!(
      mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
      2
    );
  }
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_roster_cancelled_publish_poisons_epoch() {
  let store = RosterFaultStore::new();
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = common::make_mgr(
    "roster-cancel",
    NodeId(1),
    1_000,
    store.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2808);
  let roster_key = ObjKey::parse("shard/2808/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1]))
    .await
    .unwrap();
  let ver1 = store.inner.get(&roster_key).await.unwrap();
  let lease = mgr
    .register_reader(&reg_req(shard, epoch, 1, m1, 1_001))
    .await
    .unwrap();

  store.arm_put_hang();
  {
    let mut pending = pin!(mgr.set_coverage_roster(shard, epoch, roster(2, &[m1])));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    assert_eq!(mgr.active_coverage(shard, epoch).unwrap(), None);
  }
  store.clear_faults();
  assert_eq!(mgr.active_coverage(shard, epoch).unwrap(), None);
  assert_eq!(store.inner.get(&roster_key).await.unwrap(), ver1);

  let err = mgr
    .register_reader(&reg_req(shard, epoch, 2, m1, 1_002))
    .await
    .unwrap_err();
  let reason = read_protection_reason(err);
  assert!(reason.contains("unconfirmed read roster"), "{reason}");
  assert!(reason.contains("phase=install_roster"), "{reason}");
  assert!(
    reason.contains("cancelled while awaiting read roster receipt"),
    "{reason}"
  );
  let err = mgr.renew_reader(&lease, 5_000).await.unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "renew must be rejected after roster publish cancellation"
  );
  let err = mgr
    .advance_read_floor(shard, epoch, 2, &[report(m1, epoch, 2, 1_200, clock.get())])
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "floor advancement must be rejected after roster publish cancellation"
  );
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(2, &[m1]))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unconfirmed read roster"),
    "same-epoch roster writes must stay rejected after cancellation"
  );
  assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), None);

  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);
  let next = client.acquire(shard).await.unwrap();
  assert!(next.epoch.0 > epoch.0);
  assert_eq!(
    mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
    1
  );
  mgr
    .set_coverage_roster(shard, next.epoch, roster(2, &[m1]))
    .await
    .unwrap();
  assert_eq!(
    mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
    2
  );
  let _ = fs::remove_dir_all(dir);
}
