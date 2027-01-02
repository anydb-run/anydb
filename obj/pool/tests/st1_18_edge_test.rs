//! ST1_18 edge regression tests: non-conflict catalog commit failures, reused-slot CAS
//! conflicts with GC enqueue faults, and legacy GC-copy cleanup idempotency.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anyframe::decode_frame;
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local, yield_now};
use icode::{Decode, Encode};
use ihash::hash64;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Encode, Decode)]
enum TestGcOrigin {
  #[default]
  Unpublished,
  Obsolete,
  UnpublishedInflight,
  UnpublishedConfirmed,
}

#[derive(Debug, PartialEq, Eq, Encode, Decode)]
struct TestGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
  next_chunk_idx: u32,
}

#[derive(Clone, Default)]
struct FaultMetaStore {
  inner: MemObjStore,
  reject_gc: Rc<Cell<bool>>,
  gc_put_limit: Rc<Cell<Option<usize>>>,
  gc_put_cnt: Rc<Cell<usize>>,
  fail_obj_put: Rc<RefCell<Option<ObjErr>>>,
  pause_obj_put: Rc<Cell<bool>>,
  put_gate_open: Rc<Cell<bool>>,
  paused_waker: Rc<RefCell<Option<Waker>>>,
  resume_waker: Rc<RefCell<Option<Waker>>>,
}

impl ObjStore for FaultMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if raw.starts_with("sys/pool/gc/") {
      let seen = self.gc_put_cnt.get() + 1;
      self.gc_put_cnt.set(seen);
      let over_limit = self.gc_put_limit.get().is_some_and(|limit| seen > limit);
      if self.reject_gc.get() || over_limit {
        return Err(ObjErr::Backend("injected GC enqueue failure".into()));
      }
    } else if raw.starts_with("sys/pool/obj/") {
      if let Some(err) = self.fail_obj_put.borrow_mut().take() {
        return Err(err);
      }
      if self.pause_obj_put.replace(false) {
        if let Some(w) = self.paused_waker.borrow_mut().take() {
          w.wake();
        }
        poll_fn(|cx| {
          if self.put_gate_open.get() {
            Poll::Ready(())
          } else {
            *self.resume_waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
          }
        })
        .await;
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

fn make_pool<B: ObjStore + Clone>(drive_li: &[B]) -> PoolCfg<B> {
  let spec_li = drive_li
    .iter()
    .enumerate()
    .map(|(idx, drv)| DriveSpec::new(format!("edge-d{idx}"), drv.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: spec_li,
    }],
  )
}

async fn open_cluster(
  meta: &FaultMetaStore,
  drive_li: &[MemObjStore],
  cfg: ClusterCfg,
) -> PoolCluster<MemObjStore, FaultMetaStore> {
  PoolCluster::open(meta.clone(), cfg, vec![make_pool(drive_li)])
    .await
    .unwrap()
}

async fn count_prefix(store: &MemObjStore, prefix: &str) -> usize {
  store
    .list_page(&ListPageReq::prefix(prefix, 256))
    .await
    .unwrap()
    .item_li
    .len()
}

async fn count_drive_shards(drive: &MemObjStore, key_fragment: &str) -> usize {
  let target_hash = hash64(key_fragment.as_bytes());
  drive
    .list_page(&ListPageReq::prefix("", 1024))
    .await
    .unwrap()
    .item_li
    .iter()
    .filter(|m| {
      ExtentKeyCodec::decode_shard_key(m.key.as_str())
        .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
    })
    .count()
}

async fn gc_intents(meta: &MemObjStore) -> Vec<(ObjKey, TestGcIntent)> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 256))
    .await
    .unwrap();
  let mut out = Vec::with_capacity(page.item_li.len());
  for item in page.item_li {
    let obj = meta.get(&item.key).await.unwrap();
    let frame = decode_frame(&obj.data, Some(*b"PGCI"), 0, 64 * 1024).unwrap();
    let intent: TestGcIntent = icode::decode_exact(frame.payload).unwrap();
    out.push((item.key, intent));
  }
  out
}

async fn wait_paused(meta: &FaultMetaStore) {
  poll_fn(|cx| {
    if meta.pause_obj_put.get() {
      *meta.paused_waker.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
}

fn open_gate(meta: &FaultMetaStore) {
  meta.put_gate_open.set(true);
  if let Some(w) = meta.resume_waker.borrow_mut().take() {
    w.wake();
  }
}

async fn wait_shard_cnt(drive_li: &[MemObjStore], fragment: &str, want: usize) {
  let mut reached = false;
  for _ in 0..256 {
    let mut all = true;
    for drv in drive_li {
      if count_drive_shards(drv, fragment).await != want {
        all = false;
        break;
      }
    }
    if all {
      reached = true;
      break;
    }
    yield_now().await;
  }
  assert!(
    reached,
    "drive shard count did not reach {want} for {fragment}"
  );
  for _ in 0..4 {
    yield_now().await;
  }
}

#[test]
fn st1_18_meta_put_stale_epoch_if_absent_sweeps_orphan_intent() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = open_cluster(&meta, &drive_li, ClusterCfg::default()).await;
    let key = ObjKey::parse("st1_18/stale-absent").unwrap();
    let payload = vec![0x11_u8; 20 * 1024];
    *meta.fail_obj_put.borrow_mut() = Some(ObjErr::StaleEpoch {
      expected: Epoch(9),
      actual: Epoch(4),
    });
    let err = cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap_err();
    assert!(matches!(
      err,
      PoolErr::Obj(ObjErr::StaleEpoch { expected, actual })
        if expected == Epoch(9) && actual == Epoch(4)
    ));
    let intents = gc_intents(&meta.inner).await;
    assert_eq!(intents.len(), 1);
    let (gkey, intent) = intents.first().unwrap();
    assert_eq!(intent.origin, TestGcOrigin::Unpublished);
    assert!(gkey.as_str().starts_with("sys/pool/gc/0/"));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    assert!(matches!(
      cluster.head_ec(&key).await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, key.as_str()).await, 0);
    }
  }));
}

#[test]
fn st1_18_meta_put_stale_epoch_overwrite_cleans_old_handoff() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = open_cluster(&meta, &drive_li, ClusterCfg::default()).await;
    let key = ObjKey::parse("st1_18/stale-overwrite").unwrap();
    let v1_data = vec![0x21_u8; 20 * 1024];
    let v2_data = vec![0x22_u8; 20 * 1024];
    let m1 = cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    *meta.fail_obj_put.borrow_mut() = Some(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(2),
    });
    let err = cluster
      .put_ec(
        &key,
        &v2_data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap_err();
    assert!(matches!(err, PoolErr::Obj(ObjErr::StaleEpoch { .. })));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
    assert_eq!(cluster.head_ec(&key).await.unwrap().version, m1.version);
    let intents = gc_intents(&meta.inner).await;
    assert_eq!(intents.len(), 1);
    let (gkey, intent) = intents.first().unwrap();
    assert_eq!(intent.origin, TestGcOrigin::Unpublished);
    assert!(gkey.as_str().starts_with("sys/pool/gc/0/"));
    assert!(intent.version > m1.version);
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, key.as_str()).await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
  }));
}

#[test]
fn st1_18_meta_put_stale_epoch_with_gc_failure_preserves_v1() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = open_cluster(&meta, &drive_li, ClusterCfg::default()).await;
    let key = ObjKey::parse("st1_18/stale-overwrite-gc-fail").unwrap();
    let v1_data = vec![0x31_u8; 20 * 1024];
    let v2_data = vec![0x32_u8; 20 * 1024];
    let m1 = cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    *meta.fail_obj_put.borrow_mut() = Some(ObjErr::StaleEpoch {
      expected: Epoch(6),
      actual: Epoch(3),
    });
    meta.reject_gc.set(true);
    let err = cluster
      .put_ec(
        &key,
        &v2_data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap_err();
    assert!(matches!(
      err,
      PoolErr::Obj(ObjErr::Backend(ref msg))
        if msg.contains("meta put failed") && msg.contains("orphan GC enqueue failed")
    ));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
    meta.reject_gc.set(false);
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);
    let intents = gc_intents(&meta.inner).await;
    assert_eq!(intents.len(), 1);
    let (gkey, intent) = intents.first().unwrap();
    assert_eq!(intent.origin, TestGcOrigin::Unpublished);
    assert!(gkey.as_str().starts_with("sys/pool/gc/0/"));
    assert!(intent.version > m1.version);
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, key.as_str()).await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
  }));
}

#[test]
fn st1_18_reused_if_absent_conflict_is_not_masked_by_gc_failure() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = open_cluster(&meta, &drive_li, ClusterCfg::default()).await;
    let key = ObjKey::parse("st1_18/reused-if-absent").unwrap();
    let win_data = vec![0x41_u8; 20 * 1024];
    let lose_data = vec![0x42_u8; 20 * 1024];
    meta.pause_obj_put.set(true);
    let winner = {
      let c = cluster.clone();
      let k = key.clone();
      let data = win_data.clone();
      spawn_local(async move {
        c.put_ec(&k, &data, PutCond::if_absent().with_codec(CodecKind::Raw))
          .await
      })
    };
    wait_paused(&meta).await;
    let loser = {
      let c = cluster.clone();
      let k = key.clone();
      let data = lose_data.clone();
      spawn_local(async move {
        c.put_ec(&k, &data, PutCond::if_absent().with_codec(CodecKind::Raw))
          .await
      })
    };
    wait_shard_cnt(&drive_li, key.as_str(), 2).await;
    meta.reject_gc.set(true);
    open_gate(&meta);
    assert!(winner.await.unwrap().is_ok());
    let loser_err = loser.await.unwrap().unwrap_err();
    assert!(matches!(loser_err, PoolErr::Obj(ObjErr::AlreadyExists)));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), win_data);
    meta.reject_gc.set(false);
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, key.as_str()).await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), win_data);
  }));
}

#[test]
fn st1_18_reused_if_version_conflict_is_not_masked_by_gc_failure() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = ClusterCfg {
      gc_grace: Duration::ZERO,
      ..ClusterCfg::default()
    };
    let cluster = open_cluster(&meta, &drive_li, cfg).await;
    let key = ObjKey::parse("st1_18/reused-if-version").unwrap();
    let v1_data = vec![0x51_u8; 20 * 1024];
    let win_data = vec![0x52_u8; 20 * 1024];
    let lose_data = vec![0x53_u8; 20 * 1024];
    let m1 = cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    meta.pause_obj_put.set(true);
    let winner = {
      let c = cluster.clone();
      let k = key.clone();
      let data = win_data.clone();
      let cond = PutCond::if_version(m1.version).with_codec(CodecKind::Raw);
      spawn_local(async move { c.put_ec(&k, &data, cond).await })
    };
    wait_paused(&meta).await;
    meta.gc_put_limit.set(Some(1));
    let loser = {
      let c = cluster.clone();
      let k = key.clone();
      let data = lose_data.clone();
      let cond = PutCond::if_version(m1.version).with_codec(CodecKind::Raw);
      spawn_local(async move { c.put_ec(&k, &data, cond).await })
    };
    wait_shard_cnt(&drive_li, key.as_str(), 3).await;
    open_gate(&meta);
    let win_meta = winner.await.unwrap().unwrap();
    assert!(win_meta.version > m1.version);
    let loser_err = loser.await.unwrap().unwrap_err();
    assert!(matches!(
      loser_err,
      PoolErr::VersionConflict { expected, actual }
        if expected == m1.version && actual == win_meta.version
    ));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), win_data);
    meta.gc_put_limit.set(None);
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 2);
    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 2);
    assert_eq!(swept.deleted_shards, 12);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, key.as_str()).await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), win_data);
  }));
}
