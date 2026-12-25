//! Regression tests for `R2L5_03`: `O(1)` `PoolCluster::open` stats checkpoint recovery,
//! monotonic post-restart version allocation, and offline `reconcile_storage_stats_paged`.

use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use hio::Runtime;

#[derive(Clone, Default)]
struct CountingMetaStore {
  inner: MemObjStore,
  obj_list_cnt: Rc<Cell<usize>>,
  obj_get_cnt: Rc<Cell<usize>>,
  aux_get_cnt: Rc<Cell<usize>>,
}

impl CountingMetaStore {
  fn reset_counts(&self) {
    self.obj_list_cnt.set(0);
    self.obj_get_cnt.set(0);
    self.aux_get_cnt.set(0);
  }
}

impl ObjStore for CountingMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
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
  rt.block_on(async {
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
  });
}

#[test]
fn r2l5_03_paged_offline_reconcile_repairs_unflushed_stats() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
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
  });
}

#[test]
fn r2l5_03_rejects_legacy_v1_aux_stats_without_fallback() {
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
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
  });
}
