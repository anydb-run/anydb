//! Regression tests for `R2L5_03`: `O(1)` `PoolCluster::open` stats checkpoint recovery,
//! monotonic post-restart version allocation, and offline `reconcile_storage_stats_paged`.

use std::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use hio::Runtime;

#[derive(Clone, Default)]
struct CountingMetaStore {
  inner: MemObjStore,
  obj_list_cnt: Rc<Cell<usize>>,
  obj_get_cnt: Rc<Cell<usize>>,
  aux_get_cnt: Rc<Cell<usize>>,
  aux_put_cnt: Rc<Cell<usize>>,
  hold_obj_put: Rc<Cell<bool>>,
}

impl CountingMetaStore {
  fn reset_counts(&self) {
    self.obj_list_cnt.set(0);
    self.obj_get_cnt.set(0);
    self.aux_get_cnt.set(0);
    self.aux_put_cnt.set(0);
  }
}

impl ObjStore for CountingMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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
    if key.as_str().starts_with("sys/pool/obj/") {
      self.obj_get_cnt.set(self.obj_get_cnt.get() + 1);
    } else if key.as_str() == "sys/pool/stats/aux" {
      self.aux_get_cnt.set(self.aux_get_cnt.get() + 1);
    }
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
    if req.prefix.as_ref().starts_with("sys/pool/obj/") {
      self.obj_list_cnt.set(self.obj_list_cnt.get() + 1);
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let specs = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec {
      endpoint: format!("mem://r2l5-03-d{idx}").into_boxed_str(),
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

#[test]
fn r2l5_03_open_restores_1000_obj_checkpoint_in_o1_without_obj_scan() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    let mut target_prev_meta = None;
    let target_key = ObjKey::parse("r2l5_03/obj-0500").unwrap();
    let inline_payload = vec![0x3C_u8; 512];
    for idx in 0..1_000_usize {
      let key = ObjKey::parse(&format!("r2l5_03/obj-{idx:04}")).unwrap();
      let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
      let wrote = if idx % 10 == 0 {
        cluster.put_ec(&key, &[0x5A_u8; 4096], cond).await.unwrap()
      } else {
        cluster
          .put_inline(&key, &inline_payload, cond)
          .await
          .unwrap()
      };
      if idx == 500 {
        target_prev_meta = Some(wrote);
      }
    }

    let pack_key = ObjKey::parse("r2l5_03/pack-0").unwrap();
    let n1 = vec![0x77_u8; 1024];
    let n2 = vec![0x88_u8; 1024];
    cluster
      .put_ec_packed_batch(&pack_key, 1, &[(1, &n1), (2, &n2)], PutCond::if_absent())
      .await
      .unwrap();
    cluster.record_pack_stat_delta(0, -1024);
    cluster.record_blob_ref_delta(8192, 4096);
    cluster.flush_storage_stats().await.unwrap();

    let expected_stats = cluster.storage_stats();
    assert_eq!(expected_stats.live_obj_cnt, 1_000);
    drop(cluster);

    meta.reset_counts();
    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    assert_eq!(
      meta.obj_list_cnt.get(),
      0,
      "PoolCluster::open must not list sys/pool/obj/"
    );
    assert_eq!(
      meta.obj_get_cnt.get(),
      0,
      "PoolCluster::open must not issue per-object meta.get"
    );
    assert_eq!(
      meta.aux_get_cnt.get(),
      1,
      "PoolCluster::open must recover stats with one O(1) read of stats_aux_key"
    );
    assert_eq!(reopened.storage_stats(), expected_stats);

    // Immediate overwrite after restart must allocate a strictly larger version without collision.
    let prev = target_prev_meta.unwrap();
    let new_payload = b"overwritten-after-restart-payload".to_vec();
    let overwritten = reopened
      .put_ec(
        &target_key,
        &new_payload,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(
      overwritten.version > prev.version,
      "post-restart version {} must be strictly > pre-restart version {}",
      overwritten.version,
      prev.version
    );
    assert_eq!(reopened.get_ec(&target_key).await.unwrap(), new_payload);
  }));
}

#[test]
fn r2l5_03_paged_offline_reconcile_repairs_unflushed_stats() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    for idx in 0..5_usize {
      let key = ObjKey::parse(&format!("r2l5_03/reconcile-{idx}")).unwrap();
      cluster
        .put_ec(
          &key,
          &vec![0x11_u8; 4096],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
    }
    cluster.flush_storage_stats().await.unwrap();

    // Write 3 more objects without flushing so checkpoint lags behind catalog.
    for idx in 5..8_usize {
      let key = ObjKey::parse(&format!("r2l5_03/reconcile-{idx}")).unwrap();
      cluster
        .put_ec(
          &key,
          &vec![0x22_u8; 4096],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
    }
    let true_stats = cluster.storage_stats();
    assert_eq!(true_stats.live_obj_cnt, 8);
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(reopened.storage_stats().live_obj_cnt, 5);

    // Offline paginated reconciliation scans sys/pool/obj/ in bounded pages and repairs checkpoint.
    meta.reset_counts();
    let reconciled = reopened
      .reconcile_storage_stats_paged(3, Duration::from_millis(1))
      .await
      .unwrap();
    assert_eq!(reconciled, true_stats);
    assert_eq!(reopened.storage_stats(), true_stats);
    assert!(meta.obj_list_cnt.get() >= 3);
    drop(reopened);

    // Subsequent O(1) open sees the repaired checkpoint with zero obj scans.
    meta.reset_counts();
    let reopened2 = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(meta.obj_list_cnt.get(), 0);
    assert_eq!(meta.obj_get_cnt.get(), 0);
    assert_eq!(reopened2.storage_stats(), true_stats);
  }));
}

#[test]
fn r2l5_03_rejects_legacy_v1_aux_stats_without_fallback() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let aux_key = ObjKey::parse("sys/pool/stats/aux").unwrap();

    // Synthesize a valid-CRC legacy v1 PSTA frame (3 * u64 = 24 zero payload bytes).
    let mut legacy_v1 = Vec::with_capacity(34);
    legacy_v1.extend_from_slice(b"PSTA");
    legacy_v1.extend_from_slice(&1_u16.to_le_bytes());
    legacy_v1.extend_from_slice(&[0_u8; 24]);
    let crc = crc32c(&legacy_v1);
    legacy_v1.extend_from_slice(&crc.to_le_bytes());
    meta
      .put(
        &aux_key,
        &legacy_v1,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    let err = match PoolCluster::open(meta, ClusterCfg::default(), vec![make_pool(&drives)]).await {
      Ok(_) => panic!("legacy v1 stats frame must fail cleanly"),
      Err(err) => err,
    };
    assert!(
      matches!(
        err,
        PoolErr::Obj(ObjErr::Corrupt {
          expected: 2,
          actual: 1
        })
      ),
      "expected Corrupt {{ expected: 2, actual: 1 }}, got {err:?}"
    );
  }));
}

#[test]
fn r2l5_03_key_lock_t1_t2_t3_t4_fifo_cancel_reopen_consistency() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(cluster.key_lock_table_len(), 0);

    let key = ObjKey::parse("r2l5_03/key-lock-fifo").unwrap();
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);

    {
      meta.hold_obj_put.set(true);
      let mut t1 = pin!(cluster.put_ec(
        &key,
        b"t1-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(t1.as_mut().poll(&mut cx).is_pending());
      assert_eq!(cluster.key_lock_table_len(), 1);

      let mut t2 = Some(Box::pin(cluster.put_ec(
        &key,
        b"t2-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )));
      assert!(t2.as_mut().unwrap().as_mut().poll(&mut cx).is_pending());

      let mut t3 = pin!(cluster.put_ec(
        &key,
        b"t3-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(t3.as_mut().poll(&mut cx).is_pending());

      // Repeated T4 probes while T1 holds the lock must stay queued and clean up on drop.
      for _ in 0..4 {
        let mut t4_probe = pin!(cluster.put_ec(
          &key,
          b"t4-barge",
          PutCond::overwrite().with_codec(CodecKind::Raw),
        ));
        assert!(t4_probe.as_mut().poll(&mut cx).is_pending());
      }

      // Cancel queued T2 before T1 releases; T3 must inherit the lock without T4 barging.
      drop(t2.take());
      meta.hold_obj_put.set(false);
      assert!(matches!(t1.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));

      let mut t4 = pin!(cluster.put_ec(
        &key,
        b"t4-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(
        t4.as_mut().poll(&mut cx).is_pending(),
        "T4 must not barge ahead of queued waiter T3"
      );

      assert!(matches!(t3.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
      assert_eq!(cluster.get_ec(&key).await.unwrap(), b"t3-payload");
      assert_eq!(cluster.key_lock_table_len(), 1);

      assert!(matches!(t4.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
      assert_eq!(cluster.get_ec(&key).await.unwrap(), b"t4-payload");
    }

    assert_eq!(cluster.key_lock_table_len(), 0);
    let hot_stats = cluster.storage_stats();
    assert_eq!(hot_stats.live_obj_cnt, 1);
    assert_eq!(hot_stats.logical_bytes, b"t4-payload".len() as u64);
    cluster.flush_storage_stats().await.unwrap();
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(reopened.storage_stats(), hot_stats);
    assert_eq!(reopened.get_ec(&key).await.unwrap(), b"t4-payload");
    assert_eq!(reopened.key_lock_table_len(), 0);

    // Also verify granted-waiter cancellation: T1 hands baton to T2, T2 drops before poll,
    // and T3 still precedes T4 with zero lock-table residue.
    {
      meta.hold_obj_put.set(true);
      let mut g1 = pin!(reopened.put_ec(
        &key,
        b"g1-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(g1.as_mut().poll(&mut cx).is_pending());
      assert_eq!(reopened.key_lock_table_len(), 1);

      let mut g2 = Some(Box::pin(reopened.put_ec(
        &key,
        b"g2-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )));
      assert!(g2.as_mut().unwrap().as_mut().poll(&mut cx).is_pending());

      let mut g3 = pin!(reopened.put_ec(
        &key,
        b"g3-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(g3.as_mut().poll(&mut cx).is_pending());

      meta.hold_obj_put.set(false);
      assert!(matches!(g1.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
      drop(g2.take());

      let mut g4 = pin!(reopened.put_ec(
        &key,
        b"g4-payload",
        PutCond::overwrite().with_codec(CodecKind::Raw),
      ));
      assert!(
        g4.as_mut().poll(&mut cx).is_pending(),
        "T4 must not barge after granted waiter T2 is cancelled"
      );

      assert!(matches!(g3.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
      assert_eq!(reopened.get_ec(&key).await.unwrap(), b"g3-payload");
      assert!(matches!(g4.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
      assert_eq!(reopened.get_ec(&key).await.unwrap(), b"g4-payload");
    }

    assert_eq!(reopened.key_lock_table_len(), 0);
    assert_eq!(reopened.storage_stats().live_obj_cnt, 1);
    assert_eq!(
      reopened.storage_stats().logical_bytes,
      b"g4-payload".len() as u64
    );
  }));
}

#[test]
fn in8_foreground_writes_and_deletes_do_not_flush_stats_aux() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    meta.reset_counts();
    cluster.record_pack_stat_delta(512, 256);
    cluster.record_blob_ref_delta(2048, 1024);

    let inline_payload = vec![0x2A_u8; 256];
    for idx in 0..70_usize {
      let key = ObjKey::parse(&format!("in8/inline-{idx:03}")).unwrap();
      cluster
        .put_inline(
          &key,
          &inline_payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
    }

    let ec_key = ObjKey::parse("in8/ec-obj").unwrap();
    cluster
      .put_ec(
        &ec_key,
        &vec![0x5C_u8; 4096],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
    assert!(cluster.delete_ec(&ec_key).await.unwrap());
    assert!(
      !cluster
        .delete_ec(&ObjKey::parse("in8/missing").unwrap())
        .await
        .unwrap()
    );

    assert_eq!(
      meta.aux_get_cnt.get(),
      0,
      "foreground put_inline/put_ec/delete_ec must not read stats/aux"
    );
    assert_eq!(
      meta.aux_put_cnt.get(),
      0,
      "foreground put_inline/put_ec/delete_ec must not flush stats/aux"
    );

    let expected_stats = cluster.storage_stats();
    ObjStore::flush_stat_deltas(&cluster).await;
    assert_eq!(meta.aux_put_cnt.get(), 1);
    ObjStore::flush_stat_deltas(&cluster).await;
    assert_eq!(
      meta.aux_put_cnt.get(),
      1,
      "clean flush_stat_deltas must be a no-op"
    );
    drop(cluster);

    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();
    assert_eq!(reopened.storage_stats(), expected_stats);
  }));
}
