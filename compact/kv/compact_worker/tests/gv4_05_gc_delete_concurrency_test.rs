//! GV4_05 regression: SST delete phases use bounded concurrency like Manifest edit deletes.

#[path = "support/gc_manifest.rs"]
mod gc_manifest;

use core::time::Duration;
use std::time::Instant;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{SafeGc, ScopeGcTracker, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::SstId;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use gc_manifest::put_gc_manifest;
use hio::{Runtime, time::sleep};

#[derive(Clone, Default)]
struct DelayedDeleteObj {
  inner: MemObjStore,
  delete_delay_ms: u64,
}

impl ObjStore for DelayedDeleteObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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
    if self.delete_delay_ms > 0 {
      sleep(Duration::from_millis(self.delete_delay_ms)).await;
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
fn gv4_05_parallel_sst_delete_round_stays_under_one_second() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let scope = "950";
    let obj = DelayedDeleteObj {
      inner: MemObjStore::new(),
      delete_delay_ms: 5,
    };
    put_gc_manifest(&obj, 950, 1, 2_000, &[]).await;
    for id in 1..=1_000_u64 {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          b"orphan",
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }
    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope));
    let mut tracker = ScopeGcTracker::default();
    let first = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(first.deleted_sst_li.is_empty());
    assert_eq!(first.kept_cnt, 1_000);

    let started = Instant::now();
    let report = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(report.deleted_sst_li.len(), 1_000);
    assert!(
      elapsed < Duration::from_secs(1),
      "parallel SST delete round took {elapsed:?}"
    );
    assert!(matches!(
      obj.head(&sst_obj_key(scope, SstId(1)).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
  }));
}
