//! PF2_13 regression tests: pre-shard epoch fence precheck rejects stale writers
//! before writing EC data shards, leaving zero orphan shard writes on drives.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::{Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
  PutEcOpts,
};
use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PackWriteItem, PutCond, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

#[derive(Clone, Default)]
struct SpyDrive {
  inner: MemObjStore,
  put_cnt: Rc<Cell<usize>>,
  put_stream_cnt: Rc<Cell<usize>>,
}

impl SpyDrive {
  fn reset_counts(&self) {
    self.put_cnt.set(0);
    self.put_stream_cnt.set(0);
  }

  fn write_cnt(&self) -> usize {
    self.put_cnt.get() + self.put_stream_cnt.get()
  }

  async fn shard_cnt(&self) -> usize {
    self
      .inner
      .list_page(&ListPageReq::prefix("", 1024))
      .await
      .unwrap()
      .item_li
      .len()
  }
}

impl ObjStore for SpyDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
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

impl ObjStreamStore for SpyDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.put_stream_cnt.set(self.put_stream_cnt.get() + 1);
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

type FenceHook = Rc<RefCell<Option<(String, Epoch)>>>;

#[derive(Clone, Default)]
struct SpyMeta {
  inner: MemObjStore,
  fence_before_head_obj: FenceHook,
  fail_next_delete: Rc<Cell<bool>>,
  delete_cnt: Rc<Cell<usize>>,
  pause_next_obj_put: Rc<Cell<bool>>,
  obj_put_released: Rc<Cell<bool>>,
  obj_put_waker: Rc<RefCell<Option<Waker>>>,
}

impl SpyMeta {
  fn reset_delete_cnt(&self) {
    self.delete_cnt.set(0);
  }

  fn release_obj_put(&self) {
    self.obj_put_released.set(true);
    if let Some(w) = self.obj_put_waker.borrow_mut().take() {
      w.wake();
    }
  }

  async fn count_prefix(&self, prefix: &str) -> usize {
    self
      .inner
      .list_page(&ListPageReq::prefix(prefix, 1024))
      .await
      .unwrap()
      .item_li
      .len()
  }
}

impl ObjStore for SpyMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let taken = if key.as_str().starts_with("sys/pool/obj/") {
      self.fence_before_head_obj.borrow_mut().take()
    } else {
      None
    };
    if let Some((scope, next_ep)) = taken {
      let _ = self.inner.fence_epoch(&scope, next_ep).await;
    }
    if key.as_str().starts_with("sys/pool/obj/") && self.pause_next_obj_put.replace(false) {
      poll_fn(|cx| {
        if self.obj_put_released.get() {
          Poll::Ready(())
        } else {
          *self.obj_put_waker.borrow_mut() = Some(cx.waker().clone());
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
    self.delete_cnt.set(self.delete_cnt.get() + 1);
    if self.fail_next_delete.replace(false) {
      return Err(ObjErr::Backend("injected meta delete error".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn make_cluster() -> (PoolCluster<SpyDrive, SpyMeta>, Vec<SpyDrive>, SpyMeta) {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drives: Vec<SpyDrive> = (0..6).map(|_| SpyDrive::default()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, drive)| DriveSpec::new(format!("pf2-13-d{idx}"), drive.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let meta = SpyMeta::default();
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
    .await
    .unwrap();
  (cluster, drives, meta)
}

async fn total_drive_shards(drives: &[SpyDrive]) -> usize {
  let mut total = 0_usize;
  for d in drives {
    total += d.shard_cnt().await;
  }
  total
}

fn total_drive_writes(drives: &[SpyDrive]) -> usize {
  drives.iter().map(SpyDrive::write_cnt).sum()
}

fn reset_drive_writes(drives: &[SpyDrive]) {
  for d in drives {
    d.reset_counts();
  }
}

#[hio::test]
async fn pf2_13_stale_epoch_rejects_large_ec_put_with_zero_drive_writes() {
  let (cluster, drives, meta) = make_cluster().await;
  let existing_key = ObjKey::parse("pf2_13/live-large.bin").unwrap();
  let new_key = ObjKey::parse("pf2_13/stale-new-large.bin").unwrap();

  // Multi-chunk large object (> 3 * DEFAULT_HOT_CHUNK_BYTE = 1.5 MiB).
  let live_payload = vec![0x3A_u8; DEFAULT_HOT_CHUNK_BYTE * 2 + 4096];
  let stale_payload = vec![0x7C_u8; DEFAULT_HOT_CHUNK_BYTE * 2 + 8192];

  cluster
    .fence_epoch_async("scope-ec", Epoch(2))
    .await
    .unwrap();
  let live_meta = cluster
    .put_ec(
      &existing_key,
      &live_payload,
      PutCond::if_absent()
        .with_codec(CodecKind::Raw)
        .with_fence("scope-ec", Epoch(2)),
    )
    .await
    .unwrap();

  // Advance fence epoch from 2 -> 5.
  assert_eq!(
    cluster
      .fence_epoch_async("scope-ec", Epoch(5))
      .await
      .unwrap(),
    Epoch(5)
  );

  let shards_before = total_drive_shards(&drives).await;
  assert_eq!(shards_before, 3 * 6);
  reset_drive_writes(&drives);

  // Stale epoch on a brand-new large object must fail precheck with zero drive writes.
  let err_new = cluster
    .put_ec(
      &new_key,
      &stale_payload,
      PutCond::fence("scope-ec", Epoch(4)).with_codec(CodecKind::Raw),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_new,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(4),
    })
  ));

  // Stale epoch overwriting an existing live large object must also fail with zero drive writes.
  let err_overwrite = cluster
    .put_ec_cas(
      &existing_key,
      &stale_payload,
      PutEcOpts {
        cond: PutCond::fence("scope-ec", Epoch(4)).with_codec(CodecKind::Raw),
        checksum: Checksum::crc32c(&stale_payload),
        tier: None,
      },
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_overwrite,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(4),
    })
  ));

  // Stale epoch with IfAbsent on an existing key must report StaleEpoch first, with zero drive writes.
  let err_if_absent = cluster
    .put_ec(
      &existing_key,
      &stale_payload,
      PutCond::if_absent()
        .with_fence("scope-ec", Epoch(3))
        .with_codec(CodecKind::Raw),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_if_absent,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(3),
    })
  ));

  assert_eq!(total_drive_writes(&drives), 0);
  assert_eq!(total_drive_shards(&drives).await, shards_before);
  assert_eq!(meta.count_prefix("sys/pool/gc/").await, 0);
  assert_eq!(meta.count_prefix("sys/pool/handoff/").await, 0);

  // Live object remains intact and new_key was never published.
  assert!(matches!(
    cluster.head_ec(&new_key).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
  assert_eq!(
    cluster.head_ec(&existing_key).await.unwrap().version,
    live_meta.version
  );
  assert_eq!(cluster.get_ec(&existing_key).await.unwrap(), live_payload);

  // Current epoch (Epoch(5)) succeeds and does not bump the stored fence epoch (Epoch(6) still advances).
  cluster
    .put_ec(
      &new_key,
      &stale_payload,
      PutCond::fence("scope-ec", Epoch(5)).with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  assert_eq!(cluster.get_ec(&new_key).await.unwrap(), stale_payload);
  assert_eq!(
    cluster
      .fence_epoch_async("scope-ec", Epoch(6))
      .await
      .unwrap(),
    Epoch(6)
  );
}

#[hio::test]
async fn pf2_13_stale_epoch_rejects_put_stream_and_packed_batch_with_zero_drive_writes() {
  let (cluster, drives, meta) = make_cluster().await;
  cluster
    .fence_epoch_async("scope-stream", Epoch(7))
    .await
    .unwrap();
  reset_drive_writes(&drives);

  let stream_key = ObjKey::parse("pf2_13/stale-stream.bin").unwrap();
  let pulled_chunks = Rc::new(Cell::new(0_usize));
  let pulled_ref = Rc::clone(&pulled_chunks);
  let stream_err = ObjStreamStore::put_stream(
    &cluster,
    StreamPutInit::new(stream_key.clone(), PutCond::fence("scope-stream", Epoch(6))),
    move || {
      let pulled = Rc::clone(&pulled_ref);
      async move {
        pulled.set(pulled.get() + 1);
        Ok(Some(vec![0x55_u8; 256 * 1024]))
      }
    },
  )
  .await
  .unwrap_err();
  assert!(matches!(
    stream_err,
    ObjErr::StaleEpoch {
      expected: Epoch(7),
      actual: Epoch(6),
    }
  ));
  assert_eq!(pulled_chunks.get(), 0);
  assert_eq!(total_drive_writes(&drives), 0);
  assert_eq!(total_drive_shards(&drives).await, 0);

  let pack_key = ObjKey::parse("pf2_13/stale-pack.bin").unwrap();
  let needle_a = vec![0xA1_u8; 32 * 1024];
  let needle_b = vec![0xB2_u8; 32 * 1024];
  let pack_err = ObjStore::put_packed_batch(
    &cluster,
    &pack_key,
    1,
    &[
      PackWriteItem {
        blob_id: 1,
        data: &needle_a,
      },
      PackWriteItem {
        blob_id: 2,
        data: &needle_b,
      },
    ],
    PutCond::if_absent().with_fence("scope-stream", Epoch(6)),
  )
  .await
  .unwrap_err();
  assert!(matches!(
    pack_err,
    ObjErr::StaleEpoch {
      expected: Epoch(7),
      actual: Epoch(6),
    }
  ));
  assert_eq!(total_drive_writes(&drives), 0);
  assert_eq!(total_drive_shards(&drives).await, 0);
  assert_eq!(meta.count_prefix("sys/pool/gc/").await, 0);
  assert_eq!(meta.count_prefix("sys/pool/handoff/").await, 0);
}

#[hio::test]
async fn pf2_13_concurrent_fence_advance_and_precheck_error_propagation() {
  let (cluster, drives, meta) = make_cluster().await;
  let key = ObjKey::parse("pf2_13/race-large.bin").unwrap();
  let payload = vec![0x9E_u8; DEFAULT_HOT_CHUNK_BYTE + 4096];

  cluster
    .fence_epoch_async("scope-race", Epoch(5))
    .await
    .unwrap();

  // 1. Precheck failure (e.g., meta backend error) must propagate instead of being ignored.
  meta.fail_next_delete.set(true);
  reset_drive_writes(&drives);
  let backend_err = cluster
    .put_ec(
      &key,
      &payload,
      PutCond::fence("scope-race", Epoch(5)).with_codec(CodecKind::Raw),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    backend_err,
    PoolErr::Obj(ObjErr::Backend(ref msg)) if msg.contains("injected meta delete error")
  ));
  assert_eq!(total_drive_writes(&drives), 0);
  assert_eq!(total_drive_shards(&drives).await, 0);

  // 2. Concurrent epoch advance between precheck and meta.put is still rejected by commit_cas_entry,
  // and its unpublished orphan shards are queued and reclaimed by GC.
  *meta.fence_before_head_obj.borrow_mut() = Some(("scope-race".to_owned(), Epoch(6)));
  let race_err = cluster
    .put_ec(
      &key,
      &payload,
      PutCond::fence("scope-race", Epoch(5)).with_codec(CodecKind::Raw),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    race_err,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(6),
      actual: Epoch(5),
    })
  ));
  assert!(total_drive_shards(&drives).await > 0);
  cluster.run_gc_pass(64).await.unwrap();
  assert_eq!(total_drive_shards(&drives).await, 0);
}

#[hio::test]
async fn pf2_13_put_inline_fence_priority_and_zero_precheck() {
  let (cluster, drives, meta) = make_cluster().await;
  let live_key = ObjKey::parse("pf2_13/inline-live.bin").unwrap();
  let new_key = ObjKey::parse("pf2_13/inline-new.bin").unwrap();
  let race_key = ObjKey::parse("pf2_13/inline-race.bin").unwrap();

  cluster
    .fence_epoch_async("scope-inline", Epoch(2))
    .await
    .unwrap();
  meta.reset_delete_cnt();
  reset_drive_writes(&drives);

  // Normal non-conflicting put_inline succeeds with zero precheck deletes and zero drive writes.
  let m1 = cluster
    .put_inline(
      &live_key,
      b"v1",
      PutCond::if_absent().with_fence("scope-inline", Epoch(2)),
    )
    .await
    .unwrap();
  let m2 = cluster
    .put_inline(
      &live_key,
      b"v2",
      PutCond::if_version(m1.version).with_fence("scope-inline", Epoch(2)),
    )
    .await
    .unwrap();
  assert_eq!(meta.delete_cnt.get(), 0);
  assert_eq!(total_drive_writes(&drives), 0);

  // Advance fence epoch from 2 -> 5.
  cluster
    .fence_epoch_async("scope-inline", Epoch(5))
    .await
    .unwrap();

  // Brand-new key with stale fence fails via meta.put directly (zero precheck deletes).
  let err_new = cluster
    .put_inline(
      &new_key,
      b"stale",
      PutCond::if_absent().with_fence("scope-inline", Epoch(4)),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_new,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(4),
    })
  ));
  assert_eq!(meta.delete_cnt.get(), 0);

  // Stale fence + IfAbsent conflict on existing key must prioritize StaleEpoch over AlreadyExists.
  let err_if_absent = cluster
    .put_inline(
      &live_key,
      b"stale-absent",
      PutCond::if_absent().with_fence("scope-inline", Epoch(4)),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_if_absent,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(4),
    })
  ));
  assert_eq!(meta.delete_cnt.get(), 1);

  // Stale fence + IfVersion conflict on existing key must prioritize StaleEpoch over VersionConflict.
  let err_if_ver = cluster
    .put_inline(
      &live_key,
      b"stale-ver",
      PutCond::if_version(999).with_fence("scope-inline", Epoch(4)),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_if_ver,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(4),
    })
  ));
  assert_eq!(meta.delete_cnt.get(), 2);

  // Current fence + match conflicts still surface AlreadyExists and VersionConflict.
  let err_exists = cluster
    .put_inline(
      &live_key,
      b"curr-absent",
      PutCond::if_absent().with_fence("scope-inline", Epoch(5)),
    )
    .await
    .unwrap_err();
  assert!(matches!(err_exists, PoolErr::Obj(ObjErr::AlreadyExists)));
  let err_conflict = cluster
    .put_inline(
      &live_key,
      b"curr-ver",
      PutCond::if_version(999).with_fence("scope-inline", Epoch(5)),
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_conflict,
    PoolErr::VersionConflict {
      expected: 999,
      actual,
    } if actual == m2.version
  ));
  assert_eq!(cluster.get_ec(&live_key).await.unwrap(), b"v2");

  // Concurrent put_inline hitting commit_cas_entry reused=true conflict also prioritizes StaleEpoch.
  cluster
    .fence_epoch_async("scope-inline-race", Epoch(2))
    .await
    .unwrap();
  meta.pause_next_obj_put.set(true);
  let mut fut1 = pin!(cluster.put_inline(
    &race_key,
    b"first",
    PutCond::if_absent().with_fence("scope-inline-race", Epoch(2)),
  ));
  poll_fn(|cx| {
    assert!(fut1.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;

  let mut fut2 = pin!(cluster.put_inline(
    &race_key,
    b"second",
    PutCond::if_absent().with_fence("scope-inline-race", Epoch(2)),
  ));
  poll_fn(|cx| {
    assert!(fut2.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;

  meta.release_obj_put();
  fut1.await.unwrap();
  cluster
    .fence_epoch_async("scope-inline-race", Epoch(5))
    .await
    .unwrap();
  let race_err = fut2.await.unwrap_err();
  assert!(matches!(
    race_err,
    PoolErr::Obj(ObjErr::StaleEpoch {
      expected: Epoch(5),
      actual: Epoch(2),
    })
  ));
  assert_eq!(cluster.get_ec(&race_key).await.unwrap(), b"first");
  assert_eq!(total_drive_writes(&drives), 0);
  assert_eq!(meta.count_prefix("sys/pool/gc/").await, 0);
  assert_eq!(meta.count_prefix("sys/pool/handoff/").await, 0);
}
