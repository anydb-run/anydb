//! Regression tests for `GV2_13`: foreground pool ops keep zero `sys/pool/stats/aux`
//! writes and `ObjStore::flush_stat_deltas` surfaces persistence failures instead of silently
//! swallowing them.

use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

#[derive(Clone, Default)]
struct FaultyAuxMetaStore {
  inner: MemObjStore,
  aux_get_cnt: Rc<Cell<usize>>,
  aux_put_cnt: Rc<Cell<usize>>,
  fail_aux_put: Rc<Cell<bool>>,
}

impl FaultyAuxMetaStore {
  fn reset_counts(&self) {
    self.aux_get_cnt.set(0);
    self.aux_put_cnt.set(0);
  }
}

impl ObjStore for FaultyAuxMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == "sys/pool/stats/aux" {
      if self.fail_aux_put.get() {
        return Err(ObjErr::Backend("injected stats aux put failure".into()));
      }
      self
        .aux_put_cnt
        .set(self.aux_put_cnt.get().saturating_add(1));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str() == "sys/pool/stats/aux" {
      self
        .aux_get_cnt
        .set(self.aux_get_cnt.get().saturating_add(1));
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
      endpoint: format!("mem://gv2-13-d{idx}").into_boxed_str(),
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
fn pool_flush_stat_deltas_reports_errors_and_retries_without_fg_aux_writes() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let meta = FaultyAuxMetaStore::default();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(&drives)],
    )
    .await
    .unwrap();

    meta.reset_counts();
    let payload = vec![0x7B_u8; 256];
    for idx in 0..100_usize {
      let key = ObjKey::parse(&format!("gv2_13/obj-{idx:03}")).unwrap();
      cluster
        .put_inline(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
        .unwrap();
      cluster.record_pack_stat_delta(512, 512);
      cluster.record_blob_ref_delta(256, 256);
    }
    for idx in 0..50_usize {
      let key = ObjKey::parse(&format!("gv2_13/obj-{idx:03}")).unwrap();
      assert!(cluster.delete_ec(&key).await.unwrap());
      cluster.record_pack_stat_delta(0, -512);
      cluster.record_blob_ref_delta(-256, -256);
    }

    assert_eq!(
      meta.aux_get_cnt.get(),
      0,
      "foreground must not read stats/aux"
    );
    assert_eq!(
      meta.aux_put_cnt.get(),
      0,
      "foreground must not write stats/aux"
    );

    // Failed flush_stat_deltas must record the error instead of silently dropping dirty deltas.
    meta.fail_aux_put.set(true);
    ObjStore::flush_stat_deltas(&cluster).await;
    assert_eq!(cluster.stats_flush_err_cnt(), 1);
    let err_msg = cluster
      .last_stats_flush_err()
      .expect("flush failure reason must be recorded");
    assert!(
      err_msg.contains("injected stats aux put failure"),
      "unexpected flush error message: {err_msg}"
    );

    // Once storage recovers, dirty flag preservation ensures the retry persists every delta.
    meta.fail_aux_put.set(false);
    ObjStore::flush_stat_deltas(&cluster).await;
    assert_eq!(meta.aux_put_cnt.get(), 1);
    assert_eq!(cluster.stats_flush_err_cnt(), 1);
    assert!(cluster.last_stats_flush_err().is_none());

    let expected_stats = cluster.storage_stats();
    assert_eq!(expected_stats.live_obj_cnt, 50);
    assert_eq!(expected_stats.pack_total_bytes, 50 * 1024);
    assert_eq!(expected_stats.pack_live_bytes, 25 * 1024);
    assert_eq!(expected_stats.dedup_logical_bytes, 50 * 256);
    assert_eq!(expected_stats.dedup_unique_bytes, 50 * 256);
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
