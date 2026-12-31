//! Bounded-buffer streaming pack compaction regression tests for GV1_18.

use std::{cell::Cell, future::Future, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PackWriteItem, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

#[derive(Clone)]
struct StreamTrackDrive {
  inner: MemObjStore,
  range_cnt: Rc<Cell<usize>>,
  puts: Rc<Cell<usize>>,
  max_put_bytes: Rc<Cell<usize>>,
  uploads: Rc<Cell<usize>>,
  chunk_cnt: Rc<Cell<usize>>,
  chunk_max: Rc<Cell<usize>>,
  first_upload_ranges: Rc<Cell<Option<usize>>>,
}

impl StreamTrackDrive {
  fn new(shared_ranges: Rc<Cell<usize>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      range_cnt: shared_ranges,
      puts: Rc::new(Cell::new(0)),
      max_put_bytes: Rc::new(Cell::new(0)),
      uploads: Rc::new(Cell::new(0)),
      chunk_cnt: Rc::new(Cell::new(0)),
      chunk_max: Rc::new(Cell::new(0)),
      first_upload_ranges: Rc::new(Cell::new(None)),
    }
  }

  fn reset_counters(&self) {
    self.range_cnt.set(0);
    self.puts.set(0);
    self.max_put_bytes.set(0);
    self.uploads.set(0);
    self.chunk_cnt.set(0);
    self.chunk_max.set(0);
    self.first_upload_ranges.set(None);
  }
}

impl ObjStore for StreamTrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
    self
      .max_put_bytes
      .set(self.max_put_bytes.get().max(data.len()));
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_cnt.set(self.range_cnt.get() + 1);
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

impl ObjStreamStore for StreamTrackDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.uploads.set(self.uploads.get() + 1);
    let range_cnt = Rc::clone(&self.range_cnt);
    let chunk_cnt = Rc::clone(&self.chunk_cnt);
    let chunk_max = Rc::clone(&self.chunk_max);
    let first_upload_ranges = Rc::clone(&self.first_upload_ranges);
    self
      .inner
      .put_stream(init, || {
        let fut = next_chunk();
        let range_cnt = Rc::clone(&range_cnt);
        let chunk_cnt = Rc::clone(&chunk_cnt);
        let chunk_max = Rc::clone(&chunk_max);
        let first_upload_ranges = Rc::clone(&first_upload_ranges);
        async move {
          let piece = fut.await?;
          if let Some(bytes) = piece.as_ref() {
            if first_upload_ranges.get().is_none() {
              first_upload_ranges.set(Some(range_cnt.get()));
            }
            chunk_cnt.set(chunk_cnt.get() + 1);
            chunk_max.set(chunk_max.get().max(bytes.len()));
          }
          Ok(piece)
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[hio::test]
async fn gv1_18_compact_packed_volume_streams_bounded_chunks_without_buffering_whole_volume() {
  let profile = EcProfile::new(4, 2, 4096).unwrap();
  let shared_ranges = Rc::new(Cell::new(0_usize));
  let drives: Vec<StreamTrackDrive> = (0..profile.total_cnt())
    .map(|_| StreamTrackDrive::new(Rc::clone(&shared_ranges)))
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drive)| DriveSpec::new(format!("gv-stream-d{i}"), drive.clone()))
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
  let cluster = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), vec![cfg])
    .await
    .unwrap();

  let needle_len = 256 * 1024;
  let total_needles = 24_u64;
  let items_owned: Vec<(u64, Vec<u8>)> = (1..=total_needles)
    .map(|id| (id, vec![(id as u8).wrapping_mul(19); needle_len]))
    .collect();
  let batch: Vec<(u64, &[u8])> = items_owned
    .iter()
    .map(|(id, buf)| (*id, buf.as_slice()))
    .collect();
  let old_key = ObjKey::parse("pack/gv1_18_stream_old").unwrap();
  cluster
    .put_ec_packed_batch(&old_key, 1001, &batch, PutCond::if_absent())
    .await
    .unwrap();

  for drive in &drives {
    drive.reset_counters();
  }
  let live_ids: Vec<u64> = (1..=20_u64).collect();
  let new_key = ObjKey::parse("pack/gv1_18_stream_new").unwrap();
  let sealed = cluster
    .compact_packed_volume_with_refs(&old_key, &new_key, 1002, &live_ids, PutCond::if_absent())
    .await
    .unwrap()
    .expect("live needles must emit new pack");

  let total_ranges = shared_ranges.get();
  let expected_shard_len = profile.shard_len(sealed.meta.size_byte);
  let expected_chunks = expected_shard_len.div_ceil(DEFAULT_CHUNK_BYTE as u64) as usize;
  assert!(
    expected_chunks > 1,
    "expected multi-chunk streaming output, got {expected_chunks}"
  );
  for drive in &drives {
    assert_eq!(
      drive.puts.get(),
      0,
      "compaction above inline cap must not use unary put"
    );
    assert_eq!(
      drive.uploads.get(),
      1,
      "compaction must stream once per shard"
    );
    assert_eq!(drive.chunk_cnt.get(), expected_chunks);
    assert!(
      drive.chunk_max.get() <= DEFAULT_CHUNK_BYTE,
      "chunk size {} exceeded DEFAULT_CHUNK_BYTE {}",
      drive.chunk_max.get(),
      DEFAULT_CHUNK_BYTE
    );
    let first_ranges = drive
      .first_upload_ranges
      .get()
      .expect("put_stream must receive at least one chunk");
    assert!(
      first_ranges < total_ranges,
      "first streamed chunk must be emitted before reading all needles ({first_ranges} vs {total_ranges})"
    );
  }

  let spans = cluster.verify_packed_volume(&new_key).await.unwrap();
  assert_eq!(spans.len(), live_ids.len());
  for &id in &live_ids {
    assert_eq!(
      cluster.get_ec_packed_needle(&new_key, id).await.unwrap(),
      items_owned[(id - 1) as usize].1
    );
  }
  assert!(matches!(
    cluster.get_ec_packed_needle(&new_key, 24).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}

#[derive(Clone)]
struct UnaryOnlyTrackDrive {
  inner: MemObjStore,
  puts: Rc<Cell<usize>>,
  max_put_bytes: Rc<Cell<usize>>,
}

impl UnaryOnlyTrackDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      puts: Rc::new(Cell::new(0)),
      max_put_bytes: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for UnaryOnlyTrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
    self
      .max_put_bytes
      .set(self.max_put_bytes.get().max(data.len()));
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

async fn exercise_unary_store_compact<S: ObjStore>(store: &S, drives: &[UnaryOnlyTrackDrive]) {
  let needle_len = 256 * 1024;
  let items_owned: Vec<(u64, Vec<u8>)> = (1..=12_u64)
    .map(|id| (id, vec![(id as u8).wrapping_mul(29); needle_len]))
    .collect();
  let batch: Vec<PackWriteItem<'_>> = items_owned
    .iter()
    .map(|(id, buf)| PackWriteItem {
      blob_id: *id,
      data: buf.as_slice(),
    })
    .collect();
  let old_key = ObjKey::parse("pack/gv1_18_unary_old").unwrap();
  store
    .put_packed_batch(&old_key, 2001, &batch, PutCond::if_absent())
    .await
    .unwrap();

  for drive in drives {
    drive.puts.set(0);
    drive.max_put_bytes.set(0);
  }
  let live_ids: Vec<u64> = (1..=10_u64).collect();
  let new_key = ObjKey::parse("pack/gv1_18_unary_new").unwrap();
  let sealed = store
    .compact_packed_volume(&old_key, &new_key, 2002, &live_ids, PutCond::if_absent())
    .await
    .unwrap()
    .expect("live needles must emit new pack");

  for drive in drives {
    assert!(
      drive.puts.get() > 1,
      "unary-only compaction must flush bounded chunks instead of one whole-volume put"
    );
    assert!(
      drive.max_put_bytes.get() <= DEFAULT_HOT_CHUNK_BYTE,
      "unary chunk size {} exceeded DEFAULT_HOT_CHUNK_BYTE {}",
      drive.max_put_bytes.get(),
      DEFAULT_HOT_CHUNK_BYTE
    );
  }
  for (nref, (_, expected)) in sealed.needles.iter().zip(&items_owned[..10]) {
    assert_eq!(
      store.get_packed_needle_at(&new_key, *nref).await.unwrap(),
      *expected
    );
  }
}

#[hio::test]
async fn gv1_18_obj_store_compact_packed_volume_bounds_unary_chunk_size() {
  let profile = EcProfile::new(1, 2, 4096).unwrap();
  let drives: Vec<UnaryOnlyTrackDrive> = (0..profile.total_cnt())
    .map(|_| UnaryOnlyTrackDrive::new())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drive)| DriveSpec::new(format!("gv-unary-d{i}"), drive.clone()))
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
  let cluster = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), vec![cfg])
    .await
    .unwrap();
  exercise_unary_store_compact(&cluster, &drives).await;
}
