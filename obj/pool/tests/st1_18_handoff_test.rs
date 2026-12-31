//! ST1_18 J1 regression tests: replayable persistent old-extent handoff across
//! overwrite, delete, crash/reopen recovery, and aborted shard write cleanup.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local, yield_now};

async fn sweep_after_grace(
  cluster: &PoolCluster<MemObjStore, FaultMetaStore>,
  limit: usize,
) -> anydb_obj_pool::GcPassStats {
  let t0 = Instant::now();
  let _ = cluster.run_gc_pass_at(t0, limit).await.unwrap();
  cluster
    .run_gc_pass_at(t0 + Duration::from_secs(60), limit)
    .await
    .unwrap()
}

#[derive(Clone, Default)]
struct FaultMetaStore {
  inner: MemObjStore,
  reject_gc: Rc<Cell<bool>>,
  reject_handoff_put: Rc<Cell<bool>>,
  pause_obj_put: Rc<Cell<bool>>,
  put_gate_open: Rc<Cell<bool>>,
  paused_waker: Rc<RefCell<Option<Waker>>>,
  resume_waker: Rc<RefCell<Option<Waker>>>,
  gc_put_cnt: Rc<Cell<usize>>,
}

impl ObjStore for FaultMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if raw.starts_with("sys/pool/gc/") {
      self.gc_put_cnt.set(self.gc_put_cnt.get() + 1);
      if self.reject_gc.get() {
        return Err(ObjErr::Backend("injected GC enqueue failure".into()));
      }
    } else if raw.starts_with("sys/pool/handoff/") && self.reject_handoff_put.get() {
      return Err(ObjErr::Backend("injected handoff persist failure".into()));
    } else if raw.starts_with("sys/pool/obj/") && self.pause_obj_put.replace(false) {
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

#[derive(Clone, Default)]
struct FaultDriveStore {
  inner: MemObjStore,
  fail_put: Rc<Cell<bool>>,
}

impl ObjStore for FaultDriveStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail_put.get() {
      return Err(ObjErr::Backend("injected drive write failure".into()));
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
    .map(|(idx, drv)| DriveSpec::new(format!("st1-18-d{idx}"), drv.clone()))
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

async fn count_prefix(store: &MemObjStore, prefix: &str) -> usize {
  store
    .list_page(&ListPageReq::prefix(prefix, 256))
    .await
    .unwrap()
    .item_li
    .len()
}

async fn count_drive_shards(drive: &MemObjStore, key_fragment: &str) -> usize {
  drive
    .list_page(&ListPageReq::prefix("", 1024))
    .await
    .unwrap()
    .item_li
    .iter()
    .filter(|m| m.key.as_str().contains(key_fragment))
    .count()
}

#[test]
fn st1_18_overwrite_gc_failure_keeps_published_data_and_replays_on_retry() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = ClusterCfg {
      gc_grace: Duration::from_millis(20),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_pool(&drive_li)])
      .await
      .unwrap();

    let key = ObjKey::parse("st1_18/overwrite-retry").unwrap();
    let v1_data = vec![0x11_u8; 20 * 1024];
    let v2_data = vec![0x22_u8; 20 * 1024];
    let cond_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
    let cond_over = PutCond::overwrite().with_codec(CodecKind::Raw);

    let m1 = cluster.put_ec(&key, &v1_data, cond_absent).await.unwrap();

    // Inject GC intent enqueue failure on overwrite: error must not be silently dropped,
    // published v2 must stay visible, and v1 extent handoff must persist durably.
    meta.reject_gc.set(true);
    let err = cluster
      .put_ec(&key, &v2_data, cond_over.clone())
      .await
      .unwrap_err();
    assert!(matches!(
      err,
      PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected GC enqueue failure")
    ));
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);
    let published_head = cluster.head_ec(&key).await.unwrap();
    assert!(published_head.version > m1.version);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);

    // Clear GC failure and retry overwrite: replays v1 handoff and enqueues v2.
    meta.reject_gc.set(false);
    let m3 = cluster.put_ec(&key, &v2_data, cond_over).await.unwrap();
    assert!(m3.version > published_head.version);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 2);

    let swept = sweep_after_grace(&cluster, 64).await;
    assert_eq!(swept.reclaimed_intents, 2);
    assert_eq!(swept.deleted_shards, 12);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/overwrite-retry").await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);
  }));
}

#[test]
fn st1_18_overwrite_crash_before_gc_enqueue_replays_after_reopen() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/overwrite-crash").unwrap();
    let v1_data = vec![0x31_u8; 24 * 1024];
    let v2_data = vec![0x42_u8; 24 * 1024];
    cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    meta.reject_gc.set(true);
    assert!(
      cluster
        .put_ec(
          &key,
          &v2_data,
          PutCond::overwrite().with_codec(CodecKind::Raw)
        )
        .await
        .is_err()
    );
    drop(cluster);

    // Reopen with healthy GC store and replay pending handoffs without another write.
    meta.reject_gc.set(false);
    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();
    assert_eq!(reopened.get_ec(&key).await.unwrap(), v2_data);
    assert_eq!(reopened.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = sweep_after_grace(&reopened, 64).await;
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/overwrite-crash").await, 1);
    }
    assert_eq!(reopened.get_ec(&key).await.unwrap(), v2_data);
  }));
}

#[test]
fn st1_18_delete_gc_failure_replays_handoff_before_tombstone_cleanup() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/delete-retry").unwrap();
    let payload = vec![0x55_u8; 24 * 1024];
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Fail GC intent enqueue during delete: tombstone must stay durable and old extent handoff
    // must remain persisted rather than being discarded on tombstone cleanup.
    meta.reject_gc.set(true);
    let err = cluster.delete_ec(&key).await.unwrap_err();
    assert!(matches!(
      err,
      PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected GC enqueue failure")
    ));
    assert!(matches!(
      cluster.head_ec(&key).await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/obj/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);

    // Retry delete after GC recovery: replays old extent handoff before deleting tombstone.
    meta.reject_gc.set(false);
    assert!(!cluster.delete_ec(&key).await.unwrap());
    assert_eq!(count_prefix(&meta.inner, "sys/pool/obj/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = sweep_after_grace(&cluster, 64).await;
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/delete-retry").await, 0);
    }
  }));
}

#[test]
fn st1_18_overwrite_over_interrupted_delete_tombstone_replays_handoff() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/delete-then-put").unwrap();
    let v1_data = vec![0x66_u8; 24 * 1024];
    let v2_data = vec![0x77_u8; 24 * 1024];
    let cond_absent = PutCond::if_absent().with_codec(CodecKind::Raw);
    cluster
      .put_ec(&key, &v1_data, cond_absent.clone())
      .await
      .unwrap();

    meta.reject_gc.set(true);
    assert!(cluster.delete_ec(&key).await.is_err());
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);

    // A fresh IfAbsent put over the tombstone replays the interrupted delete's handoff.
    meta.reject_gc.set(false);
    cluster.put_ec(&key, &v2_data, cond_absent).await.unwrap();
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = sweep_after_grace(&cluster, 64).await;
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/delete-then-put").await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);
  }));
}

#[test]
fn st1_18_write_abort_cleanup_propagates_gc_error_and_persists_handoff() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<FaultDriveStore> = (0..6).map(|_| FaultDriveStore::default()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/write-abort").unwrap();
    let payload = vec![0x88_u8; 24 * 1024];

    // Fail 3 drives so quorum fails after partial shard writes, while GC enqueue also fails.
    for drv in &drive_li[3..] {
      drv.fail_put.set(true);
    }
    meta.reject_gc.set(true);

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
      PoolErr::Obj(ObjErr::Backend(ref msg))
        if msg.contains("write failed") && msg.contains("orphan GC enqueue failed")
    ));
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    for drv in &drive_li[..3] {
      assert_eq!(
        count_drive_shards(&drv.inner, "st1_18/write-abort").await,
        1
      );
    }

    // Recover GC and drive faults, replay handoff, and sweep partial shards immediately.
    meta.reject_gc.set(false);
    for drv in &drive_li[3..] {
      drv.fail_put.set(false);
    }
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 3);
    for drv in &drive_li {
      assert_eq!(
        count_drive_shards(&drv.inner, "st1_18/write-abort").await,
        0
      );
    }
  }));
}

#[test]
fn st1_18_concurrent_replay_waits_for_inflight_overwrite_and_preserves_handoff() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = ClusterCfg {
      gc_grace: Duration::from_millis(20),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_pool(&drive_li)])
      .await
      .unwrap();

    let key = ObjKey::parse("st1_18/inflight-replay").unwrap();
    let v1_data = vec![0x91_u8; 20 * 1024];
    let v2_data = vec![0x92_u8; 20 * 1024];
    cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Pause overwrite right at catalog `meta.put` after persisting v1's GC handoff.
    meta.pause_obj_put.set(true);
    let put_task = {
      let c = cluster.clone();
      let k = key.clone();
      let data = v2_data.clone();
      spawn_local(async move {
        c.put_ec(&k, &data, PutCond::overwrite().with_codec(CodecKind::Raw))
          .await
      })
    };

    {
      let m = meta.clone();
      poll_fn(|cx| {
        if !m.pause_obj_put.get() {
          Poll::Ready(())
        } else {
          *m.paused_waker.borrow_mut() = Some(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
    }
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);

    // Concurrent replay_pending_gc must block on the per-key lock and not drop the handoff.
    let replay_done = Rc::new(Cell::new(false));
    let replay_task = {
      let c = cluster.clone();
      let done = Rc::clone(&replay_done);
      spawn_local(async move {
        let res = c.replay_pending_gc(64).await;
        done.set(true);
        res
      })
    };
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(!replay_done.get());
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);

    // Fail post-put GC enqueue while completing `meta.put`: handoff must remain durable.
    meta.reject_gc.set(true);
    meta.put_gate_open.set(true);
    if let Some(w) = meta.resume_waker.borrow_mut().take() {
      w.wake();
    }

    let put_err = put_task.await.unwrap().unwrap_err();
    assert!(matches!(
      put_err,
      PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected GC enqueue failure")
    ));
    let replay_err = replay_task.await.unwrap().unwrap_err();
    assert!(matches!(
      replay_err,
      PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected GC enqueue failure")
    ));
    assert!(replay_done.get());
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 0);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);

    // Recover GC store and verify v1's old extents are still replayed and reclaimed.
    meta.reject_gc.set(false);
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = sweep_after_grace(&cluster, 64).await;
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/inflight-replay").await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);
  }));
}

#[test]
fn st1_18_concurrent_replay_dedups_when_inflight_overwrite_completes() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = ClusterCfg {
      gc_grace: Duration::from_millis(20),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_pool(&drive_li)])
      .await
      .unwrap();

    let key = ObjKey::parse("st1_18/inflight-clean").unwrap();
    let v1_data = vec![0xa1_u8; 20 * 1024];
    let v2_data = vec![0xa2_u8; 20 * 1024];
    cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    meta.pause_obj_put.set(true);
    let put_task = {
      let c = cluster.clone();
      let k = key.clone();
      let data = v2_data.clone();
      spawn_local(async move {
        c.put_ec(&k, &data, PutCond::overwrite().with_codec(CodecKind::Raw))
          .await
      })
    };

    {
      let m = meta.clone();
      poll_fn(|cx| {
        if !m.pause_obj_put.get() {
          Poll::Ready(())
        } else {
          *m.paused_waker.borrow_mut() = Some(cx.waker().clone());
          Poll::Pending
        }
      })
      .await;
    }

    let replay_task = {
      let c = cluster.clone();
      spawn_local(async move { c.replay_pending_gc(64).await })
    };
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);

    meta.put_gate_open.set(true);
    if let Some(w) = meta.resume_waker.borrow_mut().take() {
      w.wake();
    }

    assert!(put_task.await.unwrap().is_ok());
    assert_eq!(replay_task.await.unwrap().unwrap(), 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = sweep_after_grace(&cluster, 64).await;
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 6);
    for drv in &drive_li {
      assert_eq!(count_drive_shards(drv, "st1_18/inflight-clean").await, 1);
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2_data);
  }));
}

#[test]
fn st1_18_persist_handoff_and_orphan_gc_failure_combines_errors() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/handoff-and-gc-fail").unwrap();
    let v1_data = vec![0xb1_u8; 20 * 1024];
    let v2_data = vec![0xb2_u8; 20 * 1024];
    cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    meta.reject_handoff_put.set(true);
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
        if msg.contains("handoff persist failed")
          && msg.contains("injected handoff persist failure")
          && msg.contains("orphan GC enqueue failed")
          && msg.contains("injected GC enqueue failure")
    ));
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
  }));
}

#[test]
fn st1_18_unpublished_abort_handoff_replays_when_prior_version_is_live() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let meta = FaultMetaStore::default();
    let drive_li: Vec<FaultDriveStore> = (0..6).map(|_| FaultDriveStore::default()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drive_li)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("st1_18/abort-over-live").unwrap();
    let v1_data = vec![0xc1_u8; 20 * 1024];
    let v2_data = vec![0xc2_u8; 20 * 1024];
    cluster
      .put_ec(
        &key,
        &v1_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    for drv in &drive_li[3..] {
      drv.fail_put.set(true);
    }
    meta.reject_gc.set(true);
    assert!(
      cluster
        .put_ec(
          &key,
          &v2_data,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await
        .is_err()
    );
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 1);

    meta.reject_gc.set(false);
    for drv in &drive_li[3..] {
      drv.fail_put.set(false);
    }
    assert_eq!(cluster.replay_pending_gc(64).await.unwrap(), 1);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/handoff/").await, 0);
    assert_eq!(count_prefix(&meta.inner, "sys/pool/gc/").await, 1);

    let swept = cluster.run_gc_pass(64).await.unwrap();
    assert_eq!(swept.reclaimed_intents, 1);
    assert_eq!(swept.deleted_shards, 3);
    for drv in &drive_li {
      assert_eq!(
        count_drive_shards(&drv.inner, "st1_18/abort-over-live").await,
        1
      );
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v1_data);
  }));
}
