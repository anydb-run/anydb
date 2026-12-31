//! Regression tests for GV1_28 floor CAS backoff recovery and zero-clone MVCC checkpoint cap checks.

use core::{cell::Cell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_format::{DEFAULT_MAX_MANIFEST_CHECKPOINTS, FormatErr};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, Runtime};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct FloorConflictObj {
  inner: MemObjStore,
  fail_floor_puts: Rc<Cell<usize>>,
}

impl ObjStreamStore for FloorConflictObj {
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

impl ObjStore for FloorConflictObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/next_sst_id") {
      let rem = self.fail_floor_puts.get();
      if rem > 0 {
        self.fail_floor_puts.set(rem - 1);
        return Err(ObjErr::VersionConflict {
          expected: 99,
          actual: 1,
        });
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
fn gv1_28_floor_cas_retries_with_backoff_and_mvcc_checkpoint_cap() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async move {
    let mem = MemObjStore::new();
    let floor_key = ObjKey::parse("compactions/88/next_sst_id")?;
    let _ = mem
      .put(
        &floor_key,
        &500_u64.to_be_bytes(),
        PutCond::default().with_codec(CodecKind::Raw),
      )
      .await?;

    let obj = FloorConflictObj {
      inner: mem.clone(),
      fail_floor_puts: Rc::new(Cell::new(3)),
    };
    let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
      LsmCfg::mvcc(88, Epoch(1)),
      obj.clone(),
      MockHybridCache::new(MockCacheCfg::default()),
    )
    .await?;
    assert_eq!(obj.fail_floor_puts.get(), 0);

    // Exhaust the open-time pre-reserved SST ID batch so the next flush reserves via floor CAS.
    let pre_reserved = eng.manifest_snapshot().next_sst_id.saturating_sub(500);
    assert!(pre_reserved > 0);
    for idx in 0..pre_reserved {
      let mut key = format!("seed-{idx:02}").into_bytes();
      key.extend_from_slice(&[0_u8; 13]);
      let _ = eng.put(key, b"seed".to_vec()).await?;
      let meta = eng.flush().await?.ok_or("expected pre-reserved SST")?;
      assert_eq!(meta.sst_id, 500 + idx);
    }

    // Exhausting all 32 CAS attempts during flush reservation must surface ManifestConflict.
    obj.fail_floor_puts.set(40);
    let _ = eng
      .put(
        b"k1\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00".to_vec(),
        b"v1".to_vec(),
      )
      .await?;
    let exhaust_err = eng
      .flush()
      .await
      .expect_err("persistent floor CAS conflict must return ManifestConflict");
    assert!(matches!(exhaust_err, LsmErr::ManifestConflict { .. }));

    // Clearing remaining faults allows flush reservation to advance past the 500 floor.
    obj.fail_floor_puts.set(1);
    let flushed = eng.flush().await?.ok_or("expected flushed SST")?;
    assert!(flushed.sst_id >= 500);
    assert_eq!(obj.fail_floor_puts.get(), 0);

    // Register checkpoints up to DEFAULT_MAX_MANIFEST_CHECKPOINTS and verify zero-clone cap enforcement.
    let mut first_id = 0_u64;
    for idx in 0..DEFAULT_MAX_MANIFEST_CHECKPOINTS {
      let cp = eng.register_checkpoint(60_000, 1_000).await?;
      if idx == 0 {
        first_id = cp.id;
      }
    }
    let overflow = eng
      .register_checkpoint(60_000, 1_000)
      .await
      .expect_err("65th active checkpoint must be rejected");
    assert!(matches!(
      overflow,
      LsmErr::Format(FormatErr::PayloadTooLarge {
        len: 65,
        limit: DEFAULT_MAX_MANIFEST_CHECKPOINTS,
      })
    ));

    eng.release_checkpoint(first_id).await?;
    let replacement = eng.register_checkpoint(60_000, 1_000).await?;
    assert!(replacement.id > first_id);
    Ok(())
  }))
}
