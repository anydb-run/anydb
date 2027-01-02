//! SF04 pack streaming threshold regression: packed shards at or below the unary
//! 4 MiB ceiling keep the plain `put` path, while shards above it stream in bounded
//! windows and never issue one oversized unary request.

use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use ihash::hash64;

#[derive(Clone, Default)]
struct ThresholdDrive {
  inner: MemObjStore,
  puts: Rc<Cell<usize>>,
  uploads: Rc<Cell<usize>>,
  chunk_cnt: Rc<Cell<usize>>,
  chunk_max: Rc<Cell<usize>>,
}

impl ThresholdDrive {
  fn reset_write(&self) {
    self.puts.set(0);
    self.uploads.set(0);
    self.chunk_cnt.set(0);
    self.chunk_max.set(0);
  }
}

impl ObjStore for ThresholdDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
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

impl ObjStreamStore for ThresholdDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.uploads.set(self.uploads.get() + 1);
    self
      .inner
      .put_stream(init, || {
        let chunk = next_chunk();
        let chunk_cnt = Rc::clone(&self.chunk_cnt);
        let chunk_max = Rc::clone(&self.chunk_max);
        async move {
          let piece = chunk.await?;
          if let Some(bytes) = piece.as_ref() {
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

async fn make_cluster(
  stripe: u32,
) -> (
  PoolCluster<ThresholdDrive, MemObjStore>,
  Vec<ThresholdDrive>,
) {
  let profile = EcProfile::new(4, 2, stripe).unwrap();
  let drives: Vec<ThresholdDrive> = (0..6).map(|_| ThresholdDrive::default()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, drive)| DriveSpec::new(format!("sf04b-d{idx}"), drive.clone()))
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
  (cluster, drives)
}

async fn shard_meta(drive: &ThresholdDrive, pack_key: &ObjKey) -> ObjMeta {
  let target_hash = hash64(pack_key.as_str().as_bytes());
  let page = drive.list_page(&ListPageReq::prefix("", 8)).await.unwrap();
  let item = page
    .item_li
    .iter()
    .find(|item| {
      ExtentKeyCodec::decode_shard_key(item.key.as_str())
        .is_some_and(|(ext, chunk_idx, _)| ext.obj_hash == target_hash && chunk_idx == 0)
    })
    .expect("packed shard object must exist");
  drive.head(&item.key).await.unwrap()
}

#[hio::test]
async fn sf04_pack_shard_upload_switches_to_stream_above_unary_limit() {
  const STRIPE: u32 = 4096;
  const ITEM: usize = 1024 * 1024;
  let (cluster, drives) = make_cluster(STRIPE).await;
  let profile = EcProfile::new(4, 2, STRIPE).unwrap();
  let payload = vec![0x6b_u8; ITEM];

  // Fifteen packed megabytes stay below the 4 MiB unary shard ceiling.
  let below_key = ObjKey::parse("sf04b/pack-below").unwrap();
  let below_item_li: Vec<(u64, &[u8])> = (1_u64..=15).map(|id| (id, payload.as_slice())).collect();
  let below = cluster
    .put_ec_packed_batch(&below_key, 7, &below_item_li, PutCond::if_absent())
    .await
    .unwrap();
  let below_shard = profile.shard_len(below.size_byte);
  assert!(
    below_shard <= MAX_SMALL_OBJ_BYTE as u64,
    "below shard {below_shard} must stay at the unary ceiling"
  );
  for drive in &drives {
    assert_eq!(shard_meta(drive, &below_key).await.size_byte, below_shard);
    assert_eq!(drive.puts.get(), 1, "sub-limit shard must use unary put");
    assert_eq!(drive.uploads.get(), 0, "sub-limit shard must not stream");
    assert_eq!(drive.chunk_cnt.get(), 0);
    assert_eq!(drive.chunk_max.get(), 0);
    drive.reset_write();
  }

  // Sixteen packed megabytes cross the ceiling only by the index/tail bytes.
  let above_key = ObjKey::parse("sf04b/pack-above").unwrap();
  let above_item_li: Vec<(u64, &[u8])> = (1_u64..=16).map(|id| (id, payload.as_slice())).collect();
  let above = cluster
    .put_ec_packed_batch(&above_key, 8, &above_item_li, PutCond::if_absent())
    .await
    .unwrap();
  let above_shard = profile.shard_len(above.size_byte);
  assert!(
    above_shard > MAX_SMALL_OBJ_BYTE as u64,
    "above shard {above_shard} must cross the unary ceiling"
  );
  let chunk_byte = DEFAULT_CHUNK_BYTE as u64;
  for drive in &drives {
    assert_eq!(shard_meta(drive, &above_key).await.size_byte, above_shard);
    assert_eq!(
      drive.puts.get(),
      0,
      "over-limit shard must not call unary put"
    );
    assert_eq!(drive.uploads.get(), 1, "over-limit shard must stream once");
    assert_eq!(
      drive.chunk_max.get(),
      DEFAULT_CHUNK_BYTE,
      "stream window must stay at the default chunk size"
    );
    assert_eq!(
      drive.chunk_cnt.get(),
      above_shard.div_ceil(chunk_byte) as usize
    );
  }
}
