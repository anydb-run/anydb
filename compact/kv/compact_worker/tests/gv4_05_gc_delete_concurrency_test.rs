//! GV4_05 regression: SST delete phases use bounded concurrency like Manifest edit deletes.

#[path = "support/gc_manifest.rs"]
mod gc_manifest;

use core::time::Duration;
use std::{cell::Cell, rc::Rc, time::Instant};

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

const SST_COUNT: u64 = 1_000;
const DELETE_DELAY_MS: u64 = 5;
const EXPECTED_DELETE_CONCURRENCY: usize = 16;

// Windows default 64Hz IOCP timer tick (15.625ms) clamps each 5ms sleep to ~15.625ms,
// so ceil(1000 / 16) = 63 batches take ~984ms+ even at full concurrency.
// Allow 3s on Windows while keeping 1s elsewhere; both remain well below serial (5s-15.6s).
const MAX_ROUND_DURATION: Duration = if cfg!(windows) {
  Duration::from_secs(3)
} else {
  Duration::from_secs(1)
};

struct InFlightGuard {
  in_flight: Rc<Cell<usize>>,
}

impl Drop for InFlightGuard {
  fn drop(&mut self) {
    self.in_flight.set(self.in_flight.get().saturating_sub(1));
  }
}

#[derive(Clone, Default)]
struct DelayedDeleteObj {
  inner: MemObjStore,
  delete_delay_ms: u64,
  in_flight: Rc<Cell<usize>>,
  peak_in_flight: Rc<Cell<usize>>,
  delete_calls: Rc<Cell<usize>>,
}

impl DelayedDeleteObj {
  fn new(delete_delay_ms: u64) -> Self {
    Self {
      inner: MemObjStore::new(),
      delete_delay_ms,
      ..Self::default()
    }
  }

  fn in_flight(&self) -> usize {
    self.in_flight.get()
  }

  fn peak_in_flight(&self) -> usize {
    self.peak_in_flight.get()
  }

  fn delete_calls(&self) -> usize {
    self.delete_calls.get()
  }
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
    if !key.as_str().contains("/sst/") {
      return self.inner.delete(key, cond).await;
    }
    let active = self.in_flight.get().saturating_add(1);
    self.in_flight.set(active);
    if active > self.peak_in_flight.get() {
      self.peak_in_flight.set(active);
    }
    self
      .delete_calls
      .set(self.delete_calls.get().saturating_add(1));
    let _guard = InFlightGuard {
      in_flight: Rc::clone(&self.in_flight),
    };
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
    let obj = DelayedDeleteObj::new(DELETE_DELAY_MS);
    put_gc_manifest(&obj, 950, 1, 2_000, &[]).await;
    for id in 1..=SST_COUNT {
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
    assert_eq!(first.kept_cnt, SST_COUNT as usize);
    assert_eq!(obj.delete_calls(), 0);
    assert_eq!(obj.peak_in_flight(), 0);

    let started = Instant::now();
    let report = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(report.deleted_sst_li.len(), SST_COUNT as usize);
    assert_eq!(obj.delete_calls(), SST_COUNT as usize);
    assert_eq!(obj.in_flight(), 0);
    assert_eq!(
      obj.peak_in_flight(),
      EXPECTED_DELETE_CONCURRENCY,
      "SST delete concurrency should reach and remain bounded at {EXPECTED_DELETE_CONCURRENCY}"
    );
    assert!(
      elapsed < MAX_ROUND_DURATION,
      "parallel SST delete round took {elapsed:?} (limit {MAX_ROUND_DURATION:?})"
    );
    assert!(matches!(
      obj.head(&sst_obj_key(scope, SstId(1)).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
  }));
}
