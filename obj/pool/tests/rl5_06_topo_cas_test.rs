//! RL5_06 regression tests: strict topology validation on pool reopen, CAS monotonic
//! `topo/head` progression, unbounded lag recovery beyond 8 generations, and persisted
//! lifecycle state transitions.

use std::{
  cell::RefCell,
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolState,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::spawn_local;

fn make_pool(pool_id: u32, set_id: u32, prefix: &str, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_cnt = profile.total_cnt();
  let drive_li = (0..drive_cnt)
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(set_id),
      drive_li,
    }],
  )
}

#[derive(Clone)]
struct HeadDelayMeta {
  inner: MemObjStore,
  g5_written: Rc<RefCell<bool>>,
  pause_head_on_get: Rc<RefCell<bool>>,
  paused_tx: Rc<RefCell<Option<Waker>>>,
  gate_open: Rc<RefCell<bool>>,
  resumer: Rc<RefCell<Option<Waker>>>,
}

impl HeadDelayMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      g5_written: Rc::new(RefCell::new(false)),
      pause_head_on_get: Rc::new(RefCell::new(false)),
      paused_tx: Rc::new(RefCell::new(None)),
      gate_open: Rc::new(RefCell::new(false)),
      resumer: Rc::new(RefCell::new(None)),
    }
  }
}

impl ObjStore for HeadDelayMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str() == "sys/pool/topo/g/0000000000000005" {
      *self.g5_written.borrow_mut() = true;
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let out = self.inner.get(key).await;
    if key.as_str() == "sys/pool/topo/head"
      && *self.g5_written.borrow()
      && *self.pause_head_on_get.borrow()
    {
      *self.pause_head_on_get.borrow_mut() = false;
      if let Some(w) = self.paused_tx.borrow_mut().take() {
        w.wake();
      }
      poll_fn(|cx| {
        if *self.gate_open.borrow() {
          Poll::Ready(())
        } else {
          *self.resumer.borrow_mut() = Some(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
    }
    out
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
async fn rl5_06_open_rejects_swapped_endpoints_and_tampered_set_id() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let meta = MemObjStore::new();
  let initial = make_pool(1, 0, "p1", profile);
  let drives = initial.set_li[0].drive_li.clone();

  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![initial])
    .await
    .unwrap();
  let k = ObjKey::parse("rl5_06/obj.bin").unwrap();
  let payload = vec![0xA5_u8; 1024];
  cluster
    .put_ec(&k, &payload, PutCond::if_absent())
    .await
    .unwrap();

  // Swap endpoints 0 and 1 on reopen -> must refuse with explicit error.
  let mut swapped_drives = drives.clone();
  swapped_drives.swap(0, 1);
  let swapped_pool = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: swapped_drives,
    }],
  );
  let err_swap =
    match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![swapped_pool]).await {
      Ok(_) => panic!("swapped drive endpoint order must fail PoolCluster::open"),
      Err(err) => err,
    };
  assert!(
    matches!(err_swap, PoolErr::Obj(ObjErr::InvalidArg(_))),
    "unexpected error for swapped endpoints: {err_swap}"
  );

  // Tamper set_id from 0 to 9 -> must refuse with explicit error.
  let wrong_set_pool = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(9),
      drive_li: drives.clone(),
    }],
  );
  let err_set =
    match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![wrong_set_pool]).await {
      Ok(_) => panic!("tampered set_id must fail PoolCluster::open"),
      Err(err) => err,
    };
  assert!(
    matches!(err_set, PoolErr::Obj(ObjErr::InvalidArg(_))),
    "unexpected error for set_id mismatch: {err_set}"
  );

  // Exact matching topology reopens cleanly and reads the object intact.
  let valid_pool = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: drives,
    }],
  );
  let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![valid_pool])
    .await
    .unwrap();
  assert_eq!(reopened.get_ec(&k).await.unwrap(), payload);
}

#[hio::test]
async fn rl5_06_cas_head_prevents_stale_regression_and_recovers_lag_over_8_gens() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let meta = HeadDelayMeta::new();
  let p1 = make_pool(1, 0, "p1", profile);
  let p1_clone = p1.clone();

  let cluster_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1])
    .await
    .unwrap();
  assert_eq!(cluster_a.generation(), 1);

  for id in 2..=4_u32 {
    let t = cluster_a
      .preflight_expand(make_pool(id, 0, &format!("p{id}"), profile))
      .unwrap();
    assert_eq!(
      cluster_a.commit_expand_persisted(t).await.unwrap(),
      u64::from(id)
    );
  }
  let head_v4 = meta
    .inner
    .get(&ObjKey::parse("sys/pool/topo/head").unwrap())
    .await
    .unwrap();

  // Pause cluster A after reading head for gen=5 CAS update (while g/5 is already committed).
  *meta.pause_head_on_get.borrow_mut() = true;
  let ticket_5 = cluster_a
    .preflight_expand(make_pool(5, 0, "p5", profile))
    .unwrap();
  let task_a = {
    let a = cluster_a.clone();
    spawn_local(async move { a.commit_expand_persisted(ticket_5).await })
  };

  // Wait until task A has observed old head(gen=4) and paused before its head CAS put.
  let entered_pause = Rc::new(RefCell::new(false));
  {
    let meta_c = meta.clone();
    poll_fn(|cx| {
      if !*meta_c.pause_head_on_get.borrow() {
        *entered_pause.borrow_mut() = true;
        Poll::Ready(())
      } else {
        *meta_c.paused_tx.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
  assert!(*entered_pause.borrow());

  // Meanwhile cluster B opens (discovering g/5!), expands to gen=6 and advances head to gen=6.
  let cluster_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1_clone])
    .await
    .unwrap();
  assert_eq!(cluster_b.generation(), 5);
  let ticket_6 = cluster_b
    .preflight_expand(make_pool(6, 0, "p6", profile))
    .unwrap();
  assert_eq!(
    cluster_b.commit_expand_persisted(ticket_6).await.unwrap(),
    6
  );

  // Resume stalled task A (gen=5): CAS must fail version check on old head(v4) and NOT overwrite gen=6!
  *meta.gate_open.borrow_mut() = true;
  if let Some(w) = meta.resumer.borrow_mut().take() {
    w.wake();
  }
  assert_eq!(task_a.await.unwrap().unwrap(), 5);

  // Verify head was NOT regressed to gen=5 (opening cluster C observes gen=6, and head itself is gen=6).
  let reopened_head_gen = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(1, 0, "p1", profile)],
  )
  .await
  .unwrap();
  assert_eq!(reopened_head_gen.generation(), 6);
  // Also simulate head stale back at gen=4 while g/6 exists (no newer key than head? Overwrite head directly with head_v4).
  meta
    .inner
    .put(
      &ObjKey::parse("sys/pool/topo/head").unwrap(),
      &head_v4.data,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  // Advance to gen=15 via cluster_b so g/1..=g/15 exist, then force head back to gen=4 (lag = 11 > 8).
  for id in 7..=15_u32 {
    let t = cluster_b
      .preflight_expand(make_pool(id, 0, &format!("p{id}"), profile))
      .unwrap();
    assert_eq!(
      cluster_b.commit_expand_persisted(t).await.unwrap(),
      u64::from(id)
    );
  }
  meta
    .inner
    .put(
      &ObjKey::parse("sys/pool/topo/head").unwrap(),
      &head_v4.data,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  let cluster_lag = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![make_pool(1, 0, "p1", profile)],
  )
  .await
  .unwrap();
  assert_eq!(cluster_lag.generation(), 15);

  // Stale in-memory node (gen=5) must reject direct mutation with StaleTicket until synced (GV6_02),
  // then sync to persisted gen=15 and commit gen=16 cleanly.
  assert!(matches!(
    cluster_a.drain_pool_persisted(PoolId(1)).await,
    Err(PoolErr::StaleTicket)
  ));
  cluster_a
    .sync_persisted_topo(|desc| {
      let id = desc.pool_id.0;
      async move { Ok(make_pool(id, 0, &format!("p{id}"), profile)) }
    })
    .await
    .unwrap();
  assert_eq!(cluster_a.generation(), 15);
  assert_eq!(cluster_a.drain_pool_persisted(PoolId(1)).await.unwrap(), 16);
  let cluster_drained = PoolCluster::open(
    meta,
    ClusterCfg::default(),
    vec![make_pool(1, 0, "p1", profile)],
  )
  .await
  .unwrap();
  assert_eq!(cluster_drained.generation(), 16);
  assert_eq!(
    cluster_drained.pool_state(PoolId(1)),
    Some(PoolState::Draining)
  );
}

#[hio::test]
async fn reopening_cannot_create_missing_topology_or_attach_an_unknown_pool() {
  let meta = MemObjStore::new();
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let original = make_pool(1, 1, "original", profile);
  let cfg = ClusterCfg::default();
  assert!(matches!(
    PoolCluster::open_existing(meta.clone(), cfg, vec![original.clone()]).await,
    Err(PoolErr::StaleTicket)
  ));
  assert!(
    meta
      .list_page(&ListPageReq::prefix("sys/", 1))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );
  PoolCluster::open(meta.clone(), cfg, vec![original.clone()])
    .await
    .unwrap();
  let other = make_pool(2, 2, "unexpected", profile);
  assert!(matches!(
    PoolCluster::open_existing(meta.clone(), cfg, vec![other]).await,
    Err(PoolErr::UnknownPool(PoolId(2)))
  ));
  PoolCluster::open_existing(meta, cfg, vec![original])
    .await
    .unwrap();
}
