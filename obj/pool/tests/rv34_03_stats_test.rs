//! Regression tests for RV34_03: pack compaction accounting, concurrent delete/overwrite stats,
//! pack vs ordinary object isolation, and PoolCluster::open storage stats recovery.

use core::{
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, spawn_local, time::sleep, yield_now};

fn make_pool<B: ObjStore + Clone>(drives: &[B]) -> PoolCfg<B> {
  let specs = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://rv34-d{idx}").into_boxed_str(),
      online: true,
      store: d.clone(),
    })
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: specs,
    }],
  )
}

#[derive(Clone)]
struct HookMetaStore {
  inner: MemObjStore,
  yield_on_obj_get: Rc<Cell<bool>>,
  yield_on_obj_delete: Rc<Cell<bool>>,
  hold_obj_put: Rc<Cell<bool>>,
  pause_put: Rc<Cell<Option<&'static str>>>,
  aux_put_cnt: Rc<Cell<usize>>,
}

impl HookMetaStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      yield_on_obj_get: Rc::new(Cell::new(false)),
      yield_on_obj_delete: Rc::new(Cell::new(false)),
      hold_obj_put: Rc::new(Cell::new(false)),
      pause_put: Rc::new(Cell::new(None)),
      aux_put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

#[path = "support/pack_stream.rs"]
mod pack_stream;
pack_stream::impl_pack_stream!(HookMetaStore);

impl ObjStore for HookMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self
      .pause_put
      .get()
      .is_some_and(|needle| key.as_str().contains(needle))
    {
      self.pause_put.set(None);
      yield_now().await;
    }
    if key.as_str() == "sys/pool/stats/aux" {
      self.aux_put_cnt.set(self.aux_put_cnt.get() + 1);
    }
    if key.as_str().starts_with("sys/pool/obj/") && self.hold_obj_put.get() {
      let hold = Rc::clone(&self.hold_obj_put);
      poll_fn(|_| {
        if hold.get() {
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let res = self.inner.get(key).await;
    if key.as_str().starts_with("sys/pool/obj/") && self.yield_on_obj_get.get() {
      sleep(Duration::from_millis(5)).await;
    }
    res
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if key.as_str().starts_with("sys/pool/obj/") && self.yield_on_obj_delete.get() {
      sleep(Duration::from_millis(5)).await;
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn rv34_03_pack_compaction_clears_dead_needles_and_isolates_ordinary_stats() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      MemObjStore::new(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let old_pack = ObjKey::parse("rv34/pack-old").unwrap();
    let new_pack = ObjKey::parse("rv34/pack-new").unwrap();
    let empty_pack = ObjKey::parse("rv34/pack-empty").unwrap();

    let n1 = vec![0xA1_u8; 1000];
    let n2 = vec![0xB2_u8; 1000];
    let m_old = cluster
      .put_ec_packed_batch(&old_pack, 1, &[(1, &n1), (2, &n2)], PutCond::if_absent())
      .await
      .unwrap();

    let st1 = cluster.storage_stats();
    assert_eq!(st1.pack_total_bytes, m_old.size_byte);
    assert_eq!(st1.pack_live_bytes, 2000);
    assert_eq!(st1.live_obj_cnt, 0);
    assert_eq!(st1.logical_bytes, 0);
    assert_eq!(st1.stored_bytes, 0);
    assert_eq!(st1.physical_shard_bytes, 0);

    let m_new = cluster
      .compact_packed_volume(&old_pack, &new_pack, 2, &[1], PutCond::if_absent())
      .await
      .unwrap()
      .unwrap();
    let st2 = cluster.storage_stats();
    assert_eq!(st2.pack_total_bytes, m_new.size_byte);
    assert_eq!(st2.pack_live_bytes, 1000);
    assert_eq!(st2.live_obj_cnt, 0);
    assert_eq!(st2.logical_bytes, 0);

    let empty_out = cluster
      .compact_packed_volume(&new_pack, &empty_pack, 3, &[], PutCond::if_absent())
      .await
      .unwrap();
    assert!(empty_out.is_none());
    let st3 = cluster.storage_stats();
    assert_eq!(st3.pack_total_bytes, 0);
    assert_eq!(st3.pack_live_bytes, 0);
    assert_eq!(st3.live_obj_cnt, 0);
    assert_eq!(st3.logical_bytes, 0);
    assert_eq!(st3.stored_bytes, 0);
    assert_eq!(st3.physical_shard_bytes, 0);
  }));
}

#[test]
fn rv34_03_concurrent_delete_and_overwrite_stay_exact() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = HookMetaStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("rv34/race-obj").unwrap();
    cluster
      .put_ec(
        &key,
        &vec![0x11_u8; 256],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Yield after delete_ec reads v1 (256B), allowing concurrent overwrite with 4096B to commit first.
    meta.yield_on_obj_get.set(true);
    let c_del = cluster.clone();
    let k_del = key.clone();
    let del_task = spawn_local(async move { c_del.delete_ec(&k_del).await.unwrap() });

    let c_put = cluster.clone();
    let k_put = key.clone();
    let put_task = spawn_local(async move {
      c_put
        .put_ec(
          &k_put,
          &vec![0x22_u8; 4096],
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap()
    });

    let _deleted = del_task.await;
    let _put_meta = put_task.await;
    meta.yield_on_obj_get.set(false);

    // Reconcile stats against authoritative catalog state of `key`.
    let stats = cluster.storage_stats();
    match cluster.head_ec(&key).await {
      Ok(head) => {
        assert_eq!(stats.live_obj_cnt, 1);
        assert_eq!(stats.logical_bytes, head.size_byte);
        assert_eq!(stats.stored_bytes, head.size_byte);
        assert_eq!(stats.physical_shard_bytes, 6144);
      }
      Err(_) => {
        assert_eq!(stats.live_obj_cnt, 0);
        assert_eq!(stats.logical_bytes, 0);
        assert_eq!(stats.stored_bytes, 0);
        assert_eq!(stats.physical_shard_bytes, 0);
      }
    }

    // Second scenario: two concurrent overwrites of different sizes (512B vs 8192B).
    cluster
      .put_ec(
        &key,
        &vec![0x33_u8; 512],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    meta.yield_on_obj_get.set(true);
    let c1 = cluster.clone();
    let k1 = key.clone();
    let t1 = spawn_local(async move {
      c1.put_ec(
        &k1,
        &vec![0x44_u8; 4096],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap()
    });
    let c2 = cluster.clone();
    let k2 = key.clone();
    let t2 = spawn_local(async move {
      c2.put_ec(
        &k2,
        &vec![0x55_u8; 8192],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap()
    });
    let _ = (t1.await, t2.await);
    meta.yield_on_obj_get.set(false);

    // Third scenario: version-guarded delete_ec_if_version racing with overwrite must return
    // VersionConflict without deleting the new version or corrupting stats; also yield on delete.
    let m_cur = cluster
      .put_ec(
        &key,
        &vec![0x66_u8; 1024],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    meta.yield_on_obj_get.set(true);
    meta.yield_on_obj_delete.set(true);
    let c_cas = cluster.clone();
    let k_cas = key.clone();
    let cas_del_task = spawn_local(async move {
      c_cas
        .delete_ec_if_version(&k_cas, Some(m_cur.version))
        .await
    });
    let c_ov = cluster.clone();
    let k_ov = key.clone();
    let ov_task = spawn_local(async move {
      c_ov
        .put_ec(
          &k_ov,
          &vec![0x77_u8; 2048],
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap()
    });
    let cas_del_res = cas_del_task.await.unwrap();
    let _ov_meta = ov_task.await;
    meta.yield_on_obj_get.set(false);
    meta.yield_on_obj_delete.set(false);

    let st_cas = cluster.storage_stats();
    match cas_del_res {
      Ok(true) => {
        // If cas_del deleted m_cur before ov_task, ov_task wrote 2048B afterwards.
        let head = cluster.head_ec(&key).await.unwrap();
        assert_eq!(head.size_byte, 2048);
        assert_eq!(st_cas.live_obj_cnt, 1);
        assert_eq!(st_cas.logical_bytes, 2048);
        assert!(cluster.delete_ec(&key).await.unwrap());
      }
      Err(PoolErr::VersionConflict { .. }) => {
        let head = cluster.head_ec(&key).await.unwrap();
        assert_eq!(head.size_byte, 2048);
        assert_eq!(st_cas.live_obj_cnt, 1);
        assert_eq!(st_cas.logical_bytes, 2048);
        assert!(cluster.delete_ec(&key).await.unwrap());
      }
      other => panic!("unexpected delete_ec_if_version outcome: {other:?}"),
    }

    let st_final = cluster.storage_stats();
    assert_eq!(st_final.live_obj_cnt, 0);
    assert_eq!(st_final.logical_bytes, 0);
    assert_eq!(st_final.stored_bytes, 0);
    assert_eq!(st_final.physical_shard_bytes, 0);
  }));
}

#[test]
fn rv34_03_restart_reopen_recovers_ordinary_and_pack_stats() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let k1 = ObjKey::parse("rv34/restart-1").unwrap();
    let k2 = ObjKey::parse("rv34/restart-2").unwrap();
    let p1 = ObjKey::parse("rv34/restart-pack-1").unwrap();
    let p2 = ObjKey::parse("rv34/restart-pack-2").unwrap();

    cluster
      .put_ec(
        &k1,
        &vec![0xAA_u8; 4096],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    cluster
      .put_ec(
        &k2,
        &vec![0xBB_u8; 8192],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    let m_pack = cluster
      .put_ec_packed_batch(
        &p1,
        10,
        &[(1, &vec![0x11_u8; 1500]), (2, &vec![0x22_u8; 1500])],
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    cluster.record_pack_stat_delta(0, -1500);
    cluster.record_blob_ref_delta(6000, 2000);
    cluster.flush_storage_stats().await.unwrap();
    let before = cluster.storage_stats();
    assert_eq!(before.live_obj_cnt, 2);
    assert_eq!(before.logical_bytes, 4096 + 8192);
    assert_eq!(before.stored_bytes, 4096 + 8192);
    assert_eq!(before.physical_shard_bytes, 6144 + 12288);
    assert_eq!(before.pack_total_bytes, m_pack.size_byte);
    assert_eq!(before.pack_live_bytes, 1500);
    assert_eq!(before.dedup_logical_bytes, 6000);
    assert_eq!(before.dedup_unique_bytes, 2000);
    drop(cluster);

    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![make_pool(&drives)])
      .await
      .unwrap();
    assert_eq!(reopened.storage_stats(), before);

    // Delete k1 after restart: k2 remains accurately accounted (never clamped to 0).
    assert!(reopened.delete_ec(&k1).await.unwrap());
    let after_del = reopened.storage_stats();
    assert_eq!(after_del.live_obj_cnt, 1);
    assert_eq!(after_del.logical_bytes, 8192);
    assert_eq!(after_del.stored_bytes, 8192);
    assert_eq!(after_del.physical_shard_bytes, 12288);

    // Compact pack after restart keeping only needle 1 -> reported dead bytes are absorbed cleanly.
    let m_p2 = reopened
      .compact_packed_volume(&p1, &p2, 11, &[1], PutCond::if_absent())
      .await
      .unwrap()
      .unwrap();
    let after_compact = reopened.storage_stats();
    assert_eq!(after_compact.pack_total_bytes, m_p2.size_byte);
    assert_eq!(after_compact.pack_live_bytes, 1500);
    assert_eq!(after_compact.dedup_logical_bytes, 6000);
    assert_eq!(after_compact.dedup_unique_bytes, 2000);

    // Delete remaining objects -> all stats return cleanly to 0.
    assert!(reopened.delete_ec(&k2).await.unwrap());
    assert!(reopened.delete_ec(&p2).await.unwrap());
    let zeroed = reopened.storage_stats();
    assert_eq!(zeroed.live_obj_cnt, 0);
    assert_eq!(zeroed.logical_bytes, 0);
    assert_eq!(zeroed.stored_bytes, 0);
    assert_eq!(zeroed.physical_shard_bytes, 0);
    assert_eq!(zeroed.pack_total_bytes, 0);
    assert_eq!(zeroed.pack_live_bytes, 0);
  }));
}

#[derive(Clone)]
struct GateDrive {
  inner: MemObjStore,
  pause_v1: Rc<Cell<bool>>,
}

impl GateDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      pause_v1: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for GateDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.pause_v1.get() && key.as_str().starts_with("p000o/") {
      while self.pause_v1.get() {
        sleep(Duration::from_millis(2)).await;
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

#[test]
fn rv54_04_cas_overwrite_retry_never_regresses_version_or_collides_shards() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let drives: Vec<GateDrive> = (0..6).map(|_| GateDrive::new()).collect();
    drives[0].pause_v1.set(true);
    let specs = drives
      .iter()
      .enumerate()
      .map(|(idx, d)| DriveSpec {
        endpoint: format!("mem://rv54-d{idx}").into_boxed_str(),
        online: true,
        store: d.clone(),
      })
      .collect();
    let pool_cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(4, 2, 4096).unwrap(),
      10,
      vec![ErasureSetCfg {
        set_id: SetId(1),
        drive_li: specs,
      }],
    );

    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool_cfg.clone()])
      .await
      .unwrap();
    let key = ObjKey::parse("rv54/cas-race").unwrap();
    let v1 = vec![0x11_u8; 4096];
    let v2 = vec![0x22_u8; 4096];

    // Start T1 (allocates version 1) and pause it during shard write before commit_cas_entry.
    let c1 = cluster.clone();
    let k1 = key.clone();
    let b1 = v1.clone();
    let t1 = spawn_local(async move { c1.put_ec(&k1, &b1, PutCond::overwrite()).await });
    sleep(Duration::from_millis(4)).await;

    // T2 runs while T1 is paused: allocates version 2 and commits version 2.
    let m2 = cluster
      .put_ec(&key, &v2, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(m2.version, 2);

    // Release T1 so its stale version 1 enters commit_cas_entry Overwrite retry.
    drives[0].pause_v1.set(false);
    let r1 = t1.await.unwrap();
    assert!(
      matches!(r1, Err(PoolErr::VersionConflict { .. })),
      "stale overwrite must reject version regression, got {r1:?}"
    );
    let head_after = cluster.head_ec(&key).await.unwrap();
    assert!(
      head_after.version >= 2,
      "committed version regressed from 2 to {}",
      head_after.version
    );
    assert_eq!(cluster.get_ec(&key).await.unwrap(), v2);
    drop(cluster);

    // Reopen and overwrite again: next version must be > all prior shard versions with 0 collision.
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![pool_cfg])
      .await
      .unwrap();
    let v3 = vec![0x33_u8; 4096];
    let m3 = reopened
      .put_ec(&key, &v3, PutCond::overwrite())
      .await
      .unwrap();
    assert!(m3.version > m2.version);
    assert_eq!(reopened.get_ec(&key).await.unwrap(), v3);
  }));
}

#[test]
fn rv54_05_delete_pack_clamping_dead_bytes_persists_aux_across_reopen() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = HookMetaStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let p1 = ObjKey::parse("rv54/pack-1").unwrap();
    let p2 = ObjKey::parse("rv54/pack-2").unwrap();
    let p1_needle = vec![0x41_u8; 500];
    let p2_needle = vec![0x42_u8; 500];

    cluster
      .put_ec_packed_batch(&p1, 1, &[(1, &p1_needle)], PutCond::if_absent())
      .await
      .unwrap();
    cluster.record_pack_stat_delta(0, -500);
    cluster.flush_storage_stats().await.unwrap();
    assert_eq!(cluster.storage_stats().pack_live_bytes, 0);

    // Direct delete_ec(P1) clamps pack_dead_reported_bytes 500 -> 0 and must mark aux_dirty = true.
    assert!(cluster.delete_ec(&p1).await.unwrap());
    cluster
      .put_ec_packed_batch(&p2, 2, &[(2, &p2_needle)], PutCond::if_absent())
      .await
      .unwrap();
    cluster.flush_storage_stats().await.unwrap();
    assert_eq!(cluster.storage_stats().pack_live_bytes, 500);

    // Deleting a healthy pack with pack_dead_reported_bytes == 0 must not spuriously rewrite aux.
    let aux_writes_before_healthy_del = meta.aux_put_cnt.get();
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(
      reopened.storage_stats().pack_live_bytes,
      500,
      "pack_live_bytes drifted to 0 after reopening post-delete clamped pack"
    );

    assert!(reopened.delete_ec(&p2).await.unwrap());
    assert_eq!(
      meta.aux_put_cnt.get(),
      aux_writes_before_healthy_del,
      "deleting pack without dead-byte clamping must not emit spurious aux writes"
    );
    let reconciled = reopened
      .reconcile_storage_stats_paged(64, Duration::ZERO)
      .await
      .unwrap();
    assert_eq!(reconciled.pack_live_bytes, 0);
  }));
}

#[test]
fn os1_05_key_lock_fifo_prevents_barging_and_cleans_cancelled_waiters() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = HookMetaStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let key = ObjKey::parse("os1_05/fifo-key").unwrap();
    meta.hold_obj_put.set(true);
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    // T1 acquires KeyLock and pauses inside meta.put while holding the lock.
    let mut t1 = pin!(cluster.put_ec(&key, b"t1-data", PutCond::overwrite()));
    assert!(t1.as_mut().poll(&mut cx).is_pending());

    // T2 and T3 queue behind T1 on the same key.
    let mut t2 = Some(Box::pin(cluster.put_ec(
      &key,
      b"t2-data",
      PutCond::overwrite(),
    )));
    assert!(t2.as_mut().unwrap().as_mut().poll(&mut cx).is_pending());

    let mut t3 = pin!(cluster.put_ec(&key, b"t3-data", PutCond::overwrite()));
    assert!(t3.as_mut().poll(&mut cx).is_pending());

    // Release T1 and cancel T2 before polling T3; T4 trying to barge MUST stay Pending behind T3.
    meta.hold_obj_put.set(false);
    assert!(matches!(t1.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    drop(t2.take());

    let mut t4 = pin!(cluster.put_ec(&key, b"t4-data", PutCond::overwrite()));
    assert!(
      t4.as_mut().poll(&mut cx).is_pending(),
      "T4 must not barge ahead of queued waiter T3 after T2 cancellation"
    );

    assert!(matches!(t3.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    assert!(matches!(t4.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(cluster.get_ec(&key).await.unwrap(), b"t4-data");
    assert_eq!(
      cluster.key_lock_table_len(),
      0,
      "idle key lock table must be empty after all waiters finish"
    );
  }));
}

#[test]
fn os1_05_key_lock_repeated_barging_during_hold_and_zero_residue() -> Result<(), Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let meta = HookMetaStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await?;
    assert_eq!(cluster.key_lock_table_len(), 0);

    let key = ObjKey::parse("os1_05/repeated-barge")?;
    meta.hold_obj_put.set(true);
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    // T1 acquires lock and stalls inside meta.put.
    let mut t1 = pin!(cluster.put_ec(&key, b"t1-seq", PutCond::overwrite()));
    assert!(t1.as_mut().poll(&mut cx).is_pending());
    assert_eq!(cluster.key_lock_table_len(), 1);

    // T2 and T3 queue in strict FIFO order behind T1.
    let mut t2 = Some(Box::pin(cluster.put_ec(
      &key,
      b"t2-seq",
      PutCond::overwrite(),
    )));
    assert!(
      t2.as_mut()
        .is_some_and(|fut| fut.as_mut().poll(&mut cx).is_pending())
    );
    let mut t3 = pin!(cluster.put_ec(&key, b"t3-seq", PutCond::overwrite()));
    assert!(t3.as_mut().poll(&mut cx).is_pending());

    // While T1 holds the lock, T4 repeatedly attempts to barge and is dropped before release.
    for _ in 0..5 {
      let mut t4_probe = pin!(cluster.put_ec(&key, b"t4-barge", PutCond::overwrite()));
      assert!(t4_probe.as_mut().poll(&mut cx).is_pending());
    }

    // Cancel T2 while T1 still holds the lock, then release T1.
    drop(t2.take());
    meta.hold_obj_put.set(false);
    assert!(matches!(t1.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));

    // Fresh T4 attempting to barge after T1 releases must still queue behind T3.
    let mut t4 = pin!(cluster.put_ec(&key, b"t4-seq", PutCond::overwrite()));
    assert!(
      t4.as_mut().poll(&mut cx).is_pending(),
      "T4 must wait behind T3 rather than barging into the released slot"
    );

    // T3 runs strictly before T4.
    assert!(matches!(t3.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(cluster.get_ec(&key).await?, b"t3-seq");

    assert!(matches!(t4.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    assert_eq!(cluster.get_ec(&key).await?, b"t4-seq");
    assert_eq!(
      cluster.key_lock_table_len(),
      0,
      "key lock table must reclaim idle entries down to zero"
    );
    Ok(())
  }))
}

#[path = "rv34_03_stats_test/pack_conflict.rs"]
mod pack_conflict;
