//! Regression tests for `OS5_06`: object-scoped staging prefixes prevent O(N^2) cross-object
//! enumeration across a shared heal generation.

mod common;

use core::{error::Error, future::Future};
use std::{cell::Cell, rc::Rc};

use anydb_obj_common::ExtentKeyCodec;
use anydb_obj_heal::{BitrotHealer, HealCfg, HealDeduplicator, WindowHealCfg, WindowHealReq};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use common::SpyMemStore;
use ec_stripe::{EcCodec, EcProfile};

type TestResult<T> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct CountingStageDrive {
  inner: SpyMemStore,
  stage_list_calls: Rc<Cell<usize>>,
  stage_list_returned: Rc<Cell<usize>>,
  unrelated_seen: Rc<Cell<usize>>,
  target_prefix_tag: Rc<str>,
}

impl CountingStageDrive {
  fn new(target_prefix_tag: &str) -> Self {
    Self {
      inner: SpyMemStore::new(),
      stage_list_calls: Rc::new(Cell::new(0)),
      stage_list_returned: Rc::new(Cell::new(0)),
      unrelated_seen: Rc::new(Cell::new(0)),
      target_prefix_tag: Rc::from(target_prefix_tag),
    }
  }
}

impl ObjStore for CountingStageDrive {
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
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let page = self.inner.list_page(req).await?;
    if req.prefix.starts_with("sys/heal/stage/") {
      self.stage_list_calls.set(self.stage_list_calls.get() + 1);
      self
        .stage_list_returned
        .set(self.stage_list_returned.get() + page.item_li.len());
      for item in &page.item_li {
        if !item.key.as_str().contains(self.target_prefix_tag.as_ref()) {
          self.unrelated_seen.set(self.unrelated_seen.get() + 1);
        }
      }
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CountingStageDrive {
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

struct Os506Summary {
  passes: usize,
  total_returned: usize,
  unrelated_seen: usize,
  repaired_shard0: Vec<u8>,
  repaired_shard1: Vec<u8>,
  expected_shard0: Vec<u8>,
  expected_shard1: Vec<u8>,
}

async fn run_os5_06_prefix_isolation() -> TestResult<Os506Summary> {
  let profile = EcProfile::new(4, 2, 1024)?;
  let codec = EcCodec::new(profile)?;
  let orig_len = 16 * 1024;
  let payload: Vec<u8> = (0..orig_len)
    .map(|idx| u8::try_from((idx * 19 + 7) & 0xff).unwrap_or_default())
    .collect();
  let shards = codec.encode(&payload)?;

  let generation = 0x506_u64;
  let target_k0 = ObjKey::parse("os5_06/target_51/s0")?;
  let target_tag = format!("{:032x}", ExtentKeyCodec::stage_owner_digest(&target_k0));
  let drives: Vec<CountingStageDrive> = (0..6)
    .map(|_| CountingStageDrive::new(&target_tag))
    .collect();

  // Pre-seed staging and state entries for 50 unrelated objects in the same generation.
  for obj_idx in 0..50_usize {
    let other_k0 = ObjKey::parse(&format!("os5_06/other_{obj_idx:02}/s0"))?;
    let unrelated_stage = ExtentKeyCodec::encode_stage_part_key(generation, &other_k0, 0, 0)?;
    let unrelated_state = ExtentKeyCodec::encode_stage_state_key(generation, &other_k0)?;
    for drive in &drives {
      drive
        .inner
        .put(&unrelated_stage, b"other-part", PutCond::overwrite())
        .await?;
      drive
        .inner
        .put(&unrelated_state, b"other-state", PutCond::overwrite())
        .await?;
    }
  }

  let keys: Vec<ObjKey> = (0..6)
    .map(|idx| ObjKey::parse(&format!("os5_06/target_51/s{idx}")))
    .collect::<Result<Vec<_>, _>>()?;
  for idx in 0..6 {
    drives[idx]
      .put(&keys[idx], &shards[idx], PutCond::if_absent())
      .await?;
  }

  // Damage shard 0 and shard 1, then run a partial budget pass followed by resume.
  drives[0].delete(&keys[0], DeleteCond::any()).await?;
  drives[1].delete(&keys[1], DeleteCond::any()).await?;

  let total_shard_len = profile.shard_len(orig_len as u64);
  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: total_shard_len / 2,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation,
    resume_shard_off: 0,
  };

  let pass1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await?;
  assert!(pass1.paused_for_budget);

  // On pass 1, none of the 50 unrelated objects in the same generation may be returned by list_page.
  for drive in &drives {
    assert_eq!(drive.stage_list_calls.get(), 1);
    assert_eq!(drive.stage_list_returned.get(), 0);
    assert_eq!(drive.unrelated_seen.get(), 0);
  }

  // Resume until healed and confirm only target_51's own staged parts/state are enumerated.
  let mut passes = 1_usize;
  loop {
    let st = healer
      .heal_object_windowed(&mut req, wcfg, &mut dedup)
      .await?;
    passes += 1;
    if !st.paused_for_budget {
      break;
    }
    assert!(passes <= 6, "windowed heal exceeded expected pass bound");
  }

  let total_returned: usize = drives.iter().map(|d| d.stage_list_returned.get()).sum();
  let unrelated_seen: usize = drives.iter().map(|d| d.unrelated_seen.get()).sum();
  assert!(
    total_returned > 0,
    "resume pass must enumerate target_51's own staged/state items"
  );
  for drive in &drives {
    assert_eq!(
      drive.unrelated_seen.get(),
      0,
      "stage list_page must never enumerate unrelated objects in the same generation"
    );
  }
  let repaired_shard0 = drives[0].get(&keys[0]).await?.data;
  let repaired_shard1 = drives[1].get(&keys[1]).await?.data;
  assert_eq!(repaired_shard0, shards[0]);
  assert_eq!(repaired_shard1, shards[1]);
  Ok(Os506Summary {
    passes,
    total_returned,
    unrelated_seen,
    repaired_shard0,
    repaired_shard1,
    expected_shard0: shards[0].clone(),
    expected_shard1: shards[1].clone(),
  })
}

#[hio::test]
async fn os5_06_windowed_heal_stage_probe_never_scans_unrelated_objects_in_same_generation() {
  let summary = match run_os5_06_prefix_isolation().await {
    Ok(summary) => summary,
    Err(err) => panic!("unexpected error: {err}"),
  };
  assert!(summary.passes >= 2 && summary.passes <= 6);
  assert!(summary.total_returned > 0);
  assert_eq!(summary.unrelated_seen, 0);
  assert!(!summary.repaired_shard0.is_empty());
  assert_eq!(summary.repaired_shard0, summary.expected_shard0);
  assert_eq!(summary.repaired_shard1, summary.expected_shard1);
}
