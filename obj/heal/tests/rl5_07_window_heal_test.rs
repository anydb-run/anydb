//! RL5_07 regression tests: dynamic mid-rebuild corruption tracking (preventing `dedup`
//! poisoning) and multi-pass healing of oversized objects exceeding `max_byte_per_pass`.

mod common;

use core::future::Future;
use std::{cell::Cell, rc::Rc};

use anydb_obj_heal::{BitrotHealer, HealCfg, HealDeduplicator, WindowHealCfg, WindowHealReq};
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use common::SpyMemStore;
use ec_stripe::{EcCodec, EcProfile};

#[derive(Clone)]
struct DynamicCorruptDrive {
  inner: SpyMemStore,
  corrupt_after_reads: Rc<Cell<usize>>,
  read_cnt: Rc<Cell<usize>>,
  put_bytes: Rc<Cell<u64>>,
}

impl DynamicCorruptDrive {
  fn new(corrupt_after_reads: usize) -> Self {
    Self {
      inner: SpyMemStore::new(),
      corrupt_after_reads: Rc::new(Cell::new(corrupt_after_reads)),
      read_cnt: Rc::new(Cell::new(0)),
      put_bytes: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for DynamicCorruptDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_bytes.set(self.put_bytes.get() + data.len() as u64);
    let meta = self.inner.put(key, data, cond).await?;
    if !key.as_str().starts_with("sys/heal/stage/") {
      self.corrupt_after_reads.set(usize::MAX);
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.read_cnt.get() >= self.corrupt_after_reads.get() {
      return Err(ObjErr::Corrupt {
        expected: 0xDEAD_BEEF,
        actual: 0xBAD0_C0DE,
      });
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let n = self.read_cnt.get() + 1;
    self.read_cnt.set(n);
    if n > self.corrupt_after_reads.get() && !key.as_str().starts_with("sys/heal/stage/") {
      return Err(ObjErr::Corrupt {
        expected: 0xDEAD_BEEF,
        actual: 0xBAD0_C0DE,
      });
    }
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

impl ObjStreamStore for DynamicCorruptDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.corrupt_after_reads.set(usize::MAX);
    Ok(meta)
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
async fn rl5_07_dynamic_mid_rebuild_corruption_never_marks_dedup_and_recovers() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..8192)
    .map(|i| ((i * 19 + 3) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();

  // Shard 0 deleted; shard 1 healthy during initial head + 4-window verify scan (4 reads),
  // then turns corrupt on its 5th range_read inside stream_rebuild_shard(0).
  let drives: Vec<DynamicCorruptDrive> = (0..6)
    .map(|i| DynamicCorruptDrive::new(if i == 1 { 4 } else { usize::MAX }))
    .collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("rl5_07/dyn/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .inner
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  // Exact 1-shard pass budget (2048 B): Pass 1 fixes shard 0, must NOT mark dedup because shard 1 failed mid-rebuild.
  let wcfg_one = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 2048,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 42,
    resume_shard_off: 0,
  };

  let p1 = healer
    .heal_object_windowed(&mut req, wcfg_one, &mut dedup)
    .await
    .unwrap();
  assert_eq!(p1.rebuilt_shard, 1);
  assert!(
    p1.paused_for_budget,
    "newly discovered bad shard 1 must pause healing rather than completing"
  );
  assert!(
    !dedup.contains(keys[0].as_str(), 42),
    "dedup must stay false when shard 1 turned corrupt mid-rebuild"
  );
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);

  // Pass 2 must NOT be skipped by dedup and must repair shard 1 completely.
  let p2 = healer
    .heal_object_windowed(&mut req, wcfg_one, &mut dedup)
    .await
    .unwrap();
  assert!(!p2.deduplicated);
  assert!(!p2.paused_for_budget);
  assert_eq!(p2.rebuilt_shard, 1);
  assert!(dedup.contains(keys[0].as_str(), 42));
  assert_eq!(drives[1].get(&keys[1]).await.unwrap().data, shards[1]);

  // With ample budget, a single heal_object_windowed pass fixes both shard 0 and newly failing shard 1.
  let drives_full: Vec<DynamicCorruptDrive> = (0..6)
    .map(|i| DynamicCorruptDrive::new(if i == 1 { 4 } else { usize::MAX }))
    .collect();
  for i in 0..6 {
    drives_full[i]
      .inner
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives_full[0]
    .delete(&keys[0], DeleteCond::any())
    .await
    .unwrap();
  let wcfg_ample = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req_full = WindowHealReq {
    drive_li: &drives_full,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 43,
    resume_shard_off: 0,
  };
  let pf = healer
    .heal_object_windowed(&mut req_full, wcfg_ample, &mut dedup)
    .await
    .unwrap();
  assert_eq!(pf.rebuilt_shard, 2);
  assert!(!pf.paused_for_budget);
  assert!(dedup.contains(keys[0].as_str(), 43));
  assert_eq!(drives_full[0].get(&keys[0]).await.unwrap().data, shards[0]);
  assert_eq!(drives_full[1].get(&keys[1]).await.unwrap().data, shards[1]);
}

#[hio::test]
async fn rl5_07_oversized_object_twice_budget_heals_across_bounded_passes() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..16384)
    .map(|i| ((i * 29 + 11) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();
  let total_shard_len = profile.shard_len(payload.len() as u64);
  assert_eq!(total_shard_len, 4096);

  let drives: Vec<DynamicCorruptDrive> = (0..6)
    .map(|_| DynamicCorruptDrive::new(usize::MAX))
    .collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("rl5_07/big/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .inner
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();
  drives[2].put_bytes.set(0);

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  // total_shard_len = 4096 = 2 * max_byte_per_pass (2048).
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 2048,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 77,
    resume_shard_off: 0,
  };

  let s1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(s1.paused_for_budget);
  assert!(!s1.deduplicated);
  assert_eq!(s1.bytes_rebuilt, 2048);
  assert!(drives[2].put_bytes.get() <= 2048);
  assert!(!dedup.contains(keys[0].as_str(), 77));

  let s2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!s2.paused_for_budget);
  assert!(!s2.deduplicated);
  assert_eq!(s2.rebuilt_shard, 1);
  assert_eq!(s2.bytes_rebuilt, 2048);
  assert_eq!(req.resume_shard_off, total_shard_len);
  assert!(dedup.contains(keys[0].as_str(), 77));

  let got = drives[2].get(&keys[2]).await.unwrap();
  assert_eq!(got.data, shards[2]);
  assert_eq!(got.meta.checksum, Checksum::crc32c(&shards[2]));

  let leftover = drives[2]
    .list_page(&ListPageReq::prefix("sys/heal/stage/", 64))
    .await
    .unwrap();
  assert!(leftover.item_li.is_empty());
}
