//! SY1_43 tests: shared cross-object/cross-chunk byte budget, adaptive rate pacing,
//! exact checkpoint pause/resume without duplicate work, and foreground pressure throttling.

mod common;

use core::{cell::Cell, future::Future, time::Duration};
use std::rc::Rc;

use anydb_obj_heal::{
  BitrotHealer, BudgetClock, BudgetExhausted, ChunkHealSpec, HealBudget, HealBudgetCfg, HealCfg,
  HealDeduplicator, IoPressureHook, ObjHealCursor, ObjHealReq, SharedIoBudget, WindowHealCfg,
  WindowHealReq,
};
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use common::SpyMemStore;
use ec_stripe::{EcCodec, EcProfile};
use hio_trait::{Clock, MockClock};

#[derive(Clone, Default)]
struct VirtualClock {
  now: Rc<MockClock>,
}

impl VirtualClock {
  fn new() -> Self {
    Self {
      now: Rc::new(MockClock::new(0)),
    }
  }
}

impl Clock for VirtualClock {
  fn now_ns(&self) -> u64 {
    self.now.now_ns()
  }
}

impl BudgetClock for VirtualClock {
  async fn sleep(&self, dur: Duration) {
    self.now.advance(dur);
    hio::yield_now().await;
  }
}

#[derive(Clone)]
struct CountingDrive {
  inner: SpyMemStore,
  shard_put_cnt: Rc<Cell<usize>>,
  shard_put_byte: Rc<Cell<u64>>,
  corrupt_from_off: Rc<Cell<Option<u64>>>,
}

impl CountingDrive {
  fn new() -> Self {
    Self {
      inner: SpyMemStore::new(),
      shard_put_cnt: Rc::new(Cell::new(0)),
      shard_put_byte: Rc::new(Cell::new(0)),
      corrupt_from_off: Rc::new(Cell::new(None)),
    }
  }

  fn reset_counters(&self) {
    self.shard_put_cnt.set(0);
    self.shard_put_byte.set(0);
    self.inner.hooks.range_read_cnt.set(0);
  }
}

impl ObjStore for CountingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if !key.as_str().starts_with("sys/heal/stage/") {
      self.shard_put_cnt.set(self.shard_put_cnt.get() + 1);
      self
        .shard_put_byte
        .set(self.shard_put_byte.get() + data.len() as u64);
      self.corrupt_from_off.set(None);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if !key.as_str().starts_with("sys/heal/stage/") && self.corrupt_from_off.get().is_some() {
      return Err(ObjErr::Corrupt {
        expected: 0xDEAD_BEEF,
        actual: 0xBAD0_C0DE,
      });
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if !key.as_str().starts_with("sys/heal/stage/")
      && self
        .corrupt_from_off
        .get()
        .is_some_and(|off| range.off >= off)
    {
      self
        .inner
        .hooks
        .range_read_cnt
        .set(self.inner.hooks.range_read_cnt.get() + 1);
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

impl ObjStreamStore for CountingDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.shard_put_cnt.set(self.shard_put_cnt.get() + 1);
    self
      .shard_put_byte
      .set(self.shard_put_byte.get() + meta.size_byte);
    self.corrupt_from_off.set(None);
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

async fn setup_encoded(
  codec: &EcCodec,
  drives: &[CountingDrive],
  prefix: &str,
  orig_len: usize,
  seed: usize,
) -> (Vec<Vec<u8>>, Vec<ObjKey>) {
  let payload: Vec<u8> = (0_usize..orig_len)
    .map(|i| ((i * seed + 7) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();
  let keys: Vec<ObjKey> = (0..shards.len())
    .map(|i| ObjKey::parse(&format!("{prefix}/s{i}")).unwrap())
    .collect();
  for i in 0..shards.len() {
    drives[i]
      .inner
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  (shards, keys)
}

#[hio::test]
async fn sy1_43_shared_budget_accumulates_across_chunks_and_objects() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let drives: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();

  // Object 1 has 3 chunks of 8192 B (2048 B/shard each); Object 2 has 1 chunk of 8192 B.
  let (c0_shards, c0_keys) = setup_encoded(&codec, &drives, "sy1_43/obj1/c0", 8192, 11).await;
  let (c1_shards, c1_keys) = setup_encoded(&codec, &drives, "sy1_43/obj1/c1", 8192, 17).await;
  let (c2_shards, c2_keys) = setup_encoded(&codec, &drives, "sy1_43/obj1/c2", 8192, 23).await;
  let (obj2_shards, obj2_keys) = setup_encoded(&codec, &drives, "sy1_43/obj2/c0", 8192, 29).await;

  drives[0]
    .delete(&c0_keys[0], DeleteCond::any())
    .await
    .unwrap();
  drives[1]
    .delete(&c1_keys[1], DeleteCond::any())
    .await
    .unwrap();
  drives[2]
    .delete(&c2_keys[2], DeleteCond::any())
    .await
    .unwrap();
  drives[4]
    .delete(&obj2_keys[4], DeleteCond::any())
    .await
    .unwrap();
  for d in &drives {
    d.reset_counters();
  }

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 4096,
  };
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 4096,
    ..HealBudgetCfg::default()
  });

  let obj1_chunks = [
    ChunkHealSpec {
      drive_li: &drives,
      shard_key_li: &c0_keys,
      orig_len: 8192,
      stored_crc32c: None,
    },
    ChunkHealSpec {
      drive_li: &drives,
      shard_key_li: &c1_keys,
      orig_len: 8192,
      stored_crc32c: None,
    },
    ChunkHealSpec {
      drive_li: &drives,
      shard_key_li: &c2_keys,
      orig_len: 8192,
      stored_crc32c: None,
    },
  ];
  let mut obj1_req = ObjHealReq {
    chunk_li: &obj1_chunks,
    generation: 1,
    cursor: ObjHealCursor::default(),
  };

  // Pass 1: repairs c0 (2048 B) + c1 (2048 B) = 4096 B, halts before c2.
  let r1 = healer
    .heal_chunks_windowed_with_budget(&mut obj1_req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(r1.stats.paused_for_budget);
  assert_eq!(r1.stats.rebuilt_shard, 2);
  assert_eq!(r1.stats.bytes_rebuilt, 4096);
  assert!(!r1.checkpoint.completed);
  assert!(r1.budget_exhausted);
  assert_eq!(r1.budget_remaining_byte, 0);
  assert_eq!(r1.exhausted_reason, Some(BudgetExhausted::ByteLimit));
  assert_eq!(obj1_req.cursor.chunk_idx, 2);
  assert_eq!(obj1_req.cursor.resume_shard_off, 0);
  assert_eq!(budget.rebuilt_byte(), 4096);
  assert_eq!(budget.obj_cnt(), 0);

  // Calling Object 2 with the same exhausted pass budget performs zero drive work.
  let mut obj2_req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &obj2_keys,
    orig_len: 8192,
    stored_crc32c: None,
    generation: 2,
    resume_shard_off: 0,
  };
  let r_obj2_skipped = healer
    .heal_object_windowed_with_budget(&mut obj2_req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(r_obj2_skipped.stats.paused_for_budget);
  assert_eq!(r_obj2_skipped.stats.scanned, 0);
  assert_eq!(r_obj2_skipped.stats.rebuilt_shard, 0);
  assert!(r_obj2_skipped.budget_exhausted);

  // Pass 2: reset pass budget to 4096 B, finish obj1 c2 (2048 B) then heal obj2 (2048 B).
  budget.reset_pass();
  let r2 = healer
    .heal_chunks_windowed_with_budget(&mut obj1_req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(!r2.stats.paused_for_budget);
  assert!(r2.checkpoint.completed);
  assert_eq!(r2.stats.rebuilt_shard, 1);
  assert_eq!(r2.stats.bytes_rebuilt, 2048);
  assert_eq!(obj1_req.cursor.chunk_idx, 3);
  assert_eq!(budget.remaining_rebuild_byte(), 2048);
  assert_eq!(budget.obj_cnt(), 1);
  assert!(!budget.is_exhausted());

  let r_obj2 = healer
    .heal_object_windowed_with_budget(&mut obj2_req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(!r_obj2.stats.paused_for_budget);
  assert!(r_obj2.checkpoint.completed);
  assert_eq!(r_obj2.stats.rebuilt_shard, 1);
  assert_eq!(r_obj2.stats.bytes_rebuilt, 2048);
  assert_eq!(budget.rebuilt_byte(), 4096);
  assert_eq!(budget.remaining_rebuild_byte(), 0);
  assert!(budget.is_exhausted());
  assert_eq!(budget.obj_cnt(), 2);

  // Completed drives were written only once (no duplicate chunk/shard rebuild).
  assert_eq!(drives[0].shard_put_cnt.get(), 1);
  assert_eq!(drives[1].shard_put_cnt.get(), 1);
  assert_eq!(drives[2].shard_put_cnt.get(), 1);
  assert_eq!(drives[4].shard_put_cnt.get(), 1);
  assert_eq!(drives[0].get(&c0_keys[0]).await.unwrap().data, c0_shards[0]);
  assert_eq!(drives[1].get(&c1_keys[1]).await.unwrap().data, c1_shards[1]);
  assert_eq!(drives[2].get(&c2_keys[2]).await.unwrap().data, c2_shards[2]);
  assert_eq!(
    drives[4].get(&obj2_keys[4]).await.unwrap().data,
    obj2_shards[4]
  );
}

#[hio::test]
async fn sy1_43_mid_object_byte_budget_resumes_without_duplicating_completed_shards() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 32 * 1024;
  let total_shard_len = profile.shard_len(orig_len as u64);
  assert_eq!(total_shard_len, 8192);

  let drives: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let (shards, keys) = setup_encoded(&codec, &drives, "sy1_43/mid", orig_len, 31).await;
  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[2].inner.hooks.corrupt_bitrot.set(true);
  for d in &drives {
    d.reset_counters();
  }

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 4096,
  };
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 4096,
    ..HealBudgetCfg::default()
  });
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 43,
    resume_shard_off: 0,
  };

  // Pass 1: stages first half [0..4096) of shard 0.
  let p1 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(p1.stats.paused_for_budget);
  assert_eq!(p1.stats.bytes_rebuilt, 4096);
  assert_eq!(p1.checkpoint.scan_shard_off, total_shard_len);
  assert_eq!(p1.checkpoint.next_target_idx, 0);
  assert_eq!(p1.checkpoint.rebuild_shard_off, 4096);
  assert_eq!(p1.checkpoint.remaining_bad_shard, 2);
  assert!(p1.checkpoint.scan_completed);
  assert!(!p1.checkpoint.completed);
  assert_eq!(p1.budget_remaining_byte, 0);

  // Pass 2: finishes shard 0 [4096..8192) and pauses before shard 2.
  budget.reset_pass();
  let p2 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(p2.stats.paused_for_budget);
  assert_eq!(p2.stats.rebuilt_shard, 1);
  assert_eq!(p2.stats.bytes_rebuilt, 4096);
  assert_eq!(p2.checkpoint.next_target_idx, 2);
  assert_eq!(p2.checkpoint.rebuild_shard_off, 0);
  assert_eq!(p2.checkpoint.remaining_bad_shard, 1);
  assert_eq!(drives[0].shard_put_cnt.get(), 1);
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);

  // Pass 3: stages first half [0..4096) of shard 2; shard 0 must not be touched again.
  budget.reset_pass();
  let p3 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(p3.stats.paused_for_budget);
  assert_eq!(p3.stats.bytes_rebuilt, 4096);
  assert_eq!(p3.checkpoint.next_target_idx, 2);
  assert_eq!(p3.checkpoint.rebuild_shard_off, 4096);
  assert_eq!(drives[0].shard_put_cnt.get(), 1);

  // Pass 4: completes shard 2 [4096..8192) and clears resume state.
  budget.reset_pass();
  let p4 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(!p4.stats.paused_for_budget);
  assert!(p4.checkpoint.completed);
  assert_eq!(p4.stats.rebuilt_shard, 1);
  assert_eq!(p4.stats.bytes_rebuilt, 4096);
  assert_eq!(p4.checkpoint.remaining_bad_shard, 0);
  assert_eq!(drives[0].shard_put_cnt.get(), 1);
  assert_eq!(drives[2].shard_put_cnt.get(), 1);

  let got2 = drives[2].get(&keys[2]).await.unwrap();
  assert_eq!(got2.data, shards[2]);
  assert_eq!(got2.meta.checksum, Checksum::crc32c(&shards[2]));
  for d in &drives {
    let leftover = d
      .list_page(&ListPageReq::prefix("sys/heal/stage/", 64))
      .await
      .unwrap();
    assert!(leftover.item_li.is_empty());
  }
}

#[hio::test]
async fn sy1_43_mid_scan_budget_exhaustion_resumes_at_exact_shard_offset() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 32 * 1024;
  let total_shard_len = profile.shard_len(orig_len as u64);
  assert_eq!(total_shard_len, 8192);

  let drives: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let (shards, keys) = setup_encoded(&codec, &drives, "sy1_43/scan_ckpt", orig_len, 41).await;
  // Corrupt only the final window of shard 3 so head passes and tail scan detects it.
  drives[3].corrupt_from_off.set(Some(6144));
  for d in &drives {
    d.reset_counters();
  }

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  // window_shard_step = 2048 (8192 B logical -> 2048 B/shard); 6 drives * 2048 B = 12288 B/window.
  let wcfg = WindowHealCfg {
    stripe_window_byte: 8192,
    max_inflight: 4,
    max_byte_per_pass: 64 * 1024,
  };
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 64 * 1024,
    max_scan_byte_per_pass: Some(2 * 6 * 2048),
    ..HealBudgetCfg::default()
  });
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 44,
    resume_shard_off: 0,
  };

  // Pass 1: scans windows [0..2048) and [2048..4096), pauses mid-scan at 4096.
  let p1 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(p1.stats.paused_for_budget);
  assert_eq!(p1.stats.windows_processed, 2);
  assert_eq!(req.resume_shard_off, 4096);
  assert_eq!(p1.checkpoint.scan_shard_off, 4096);
  assert!(!p1.checkpoint.scan_completed);
  assert!(!p1.checkpoint.completed);
  assert_eq!(
    p1.checkpoint.paused_reason,
    Some(BudgetExhausted::ScanByteLimit)
  );
  assert_eq!(drives[0].inner.hooks.range_read_cnt.get(), 2);

  // Pass 2: resets budget and resumes from offset 4096 without re-scanning [0..4096).
  budget.reset_pass();
  let reads_before_p2 = drives[0].inner.hooks.range_read_cnt.get();
  let p2 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(!p2.stats.paused_for_budget);
  assert!(p2.checkpoint.scan_completed);
  assert!(p2.checkpoint.completed);
  assert_eq!(p2.stats.windows_processed, 2);
  assert_eq!(p2.stats.rebuilt_shard, 1);
  assert_eq!(req.resume_shard_off, total_shard_len);

  // Pass 2 should read 2 scan windows + 4 reconstruct windows on healthy drive 0 (6 total, never 8).
  let p2_reads = drives[0].inner.hooks.range_read_cnt.get() - reads_before_p2;
  assert_eq!(p2_reads, 6);
  assert_eq!(drives[3].get(&keys[3]).await.unwrap().data, shards[3]);
}

#[hio::test]
async fn sy1_43_time_budget_halts_mid_shard_and_resumes_cleanly() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16 * 1024;
  let total_shard_len = profile.shard_len(orig_len as u64);
  assert_eq!(total_shard_len, 4096);

  let drives: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let (shards, keys) = setup_encoded(&codec, &drives, "sy1_43/time", orig_len, 53).await;
  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();

  let clock = VirtualClock::new();
  let pressure = SharedIoBudget::new(1000);
  let mut budget = HealBudget::with_pressure_and_clock(
    HealBudgetCfg {
      max_byte_per_pass: 64 * 1024,
      max_dur_per_pass: Some(Duration::from_millis(500)),
      rate_byte_per_sec: Some(4096),
      burst_byte: Some(0),
      max_pace_wait: Duration::from_secs(2),
      ..HealBudgetCfg::default()
    },
    pressure,
    clock,
  );

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 4096,
    max_inflight: 2,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 45,
    resume_shard_off: 0,
  };

  let mut passes = 0_usize;
  let mut saw_mid_scan_pause = false;
  let mut saw_mid_rebuild_pause = false;
  let mut last_report = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  while !last_report.checkpoint.completed {
    passes += 1;
    assert!(passes < 32, "too many time-sliced passes");
    assert_eq!(
      last_report.checkpoint.paused_reason,
      Some(BudgetExhausted::TimeLimit)
    );
    if !last_report.checkpoint.scan_completed {
      saw_mid_scan_pause = true;
    } else if last_report.checkpoint.rebuild_shard_off > 0
      && last_report.checkpoint.rebuild_shard_off < total_shard_len
    {
      saw_mid_rebuild_pause = true;
    }
    assert!(budget.elapsed() <= Duration::from_millis(500));
    budget.reset_pass();
    last_report = healer
      .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
      .await
      .unwrap();
  }
  assert!(saw_mid_scan_pause);
  assert!(saw_mid_rebuild_pause);
  assert_eq!(drives[1].get(&keys[1]).await.unwrap().data, shards[1]);
}

#[hio::test]
async fn sy1_43_foreground_pressure_throttles_background_pace_accurately() {
  let clock = VirtualClock::new();
  let shared = SharedIoBudget::new(1000);
  let mut budget = HealBudget::with_pressure_and_clock(
    HealBudgetCfg {
      max_byte_per_pass: 1024 * 1024,
      rate_byte_per_sec: Some(10_000),
      burst_byte: Some(0),
      max_pace_wait: Duration::from_secs(10),
      min_throttle_scale_bps: 1_000,
      ..HealBudgetCfg::default()
    },
    shared.clone(),
    clock,
  );

  // 0% foreground pressure => full 10_000 B/s => 5_000 B waits 500 ms.
  assert_eq!(shared.pressure_bps(), 0);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(10_000));
  let w0 = budget.pace_io(5_000).await;
  assert_eq!(w0, Duration::from_millis(500));

  // 50% foreground pressure => 5_000 B/s => 5_000 B waits 1_000 ms (2x slower).
  let guard_half = shared.enter_foreground(500);
  assert_eq!(shared.pressure_bps(), 5_000);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(5_000));
  let w50 = budget.pace_io(5_000).await;
  assert_eq!(w50, Duration::from_millis(1_000));

  // 80% foreground pressure => 2_000 B/s => 2_000 B waits 1_000 ms (5x slower).
  let guard_more = shared.enter_foreground(300);
  assert_eq!(shared.pressure_bps(), 8_000);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(2_000));
  let w80 = budget.pace_io(2_000).await;
  assert_eq!(w80, Duration::from_millis(1_000));

  // 100% foreground pressure => clamped to 10% floor (1_000 B/s) => 1_000 B waits 1_000 ms.
  let guard_full = shared.enter_foreground(200);
  assert_eq!(shared.pressure_bps(), 10_000);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(1_000));
  let w100 = budget.pace_io(1_000).await;
  assert_eq!(w100, Duration::from_millis(1_000));

  // Releasing guards restores background rate proportionally.
  drop(guard_full);
  drop(guard_more);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(5_000));
  drop(guard_half);
  assert_eq!(budget.effective_rate_byte_per_sec(), Some(10_000));

  let snap = budget.snapshot();
  assert_eq!(snap.pace_wait_cnt, 4);
  assert_eq!(snap.pace_wait_total, Duration::from_millis(3_500));

  // Verify end-to-end healing slows pace by 2x when foreground holds 50% pressure.
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 4096,
    max_inflight: 2,
    max_byte_per_pass: 64 * 1024,
  };

  let drives_idle: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let (_, keys_idle) = setup_encoded(&codec, &drives_idle, "sy1_43/pace/idle", 8192, 61).await;
  drives_idle[0]
    .delete(&keys_idle[0], DeleteCond::any())
    .await
    .unwrap();
  let mut idle_budget = HealBudget::with_pressure_and_clock(
    HealBudgetCfg {
      max_byte_per_pass: 64 * 1024,
      rate_byte_per_sec: Some(8192),
      burst_byte: Some(0),
      max_pace_wait: Duration::from_secs(10),
      ..HealBudgetCfg::default()
    },
    shared.clone(),
    VirtualClock::new(),
  );
  let mut req_idle = WindowHealReq {
    drive_li: &drives_idle,
    shard_key_li: &keys_idle,
    orig_len: 8192,
    stored_crc32c: None,
    generation: 71,
    resume_shard_off: 0,
  };
  healer
    .heal_object_windowed_with_budget(&mut req_idle, wcfg, &mut dedup, &mut idle_budget)
    .await
    .unwrap();
  let idle_snap = idle_budget.snapshot();

  let drives_busy: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let (_, keys_busy) = setup_encoded(&codec, &drives_busy, "sy1_43/pace/busy", 8192, 61).await;
  drives_busy[0]
    .delete(&keys_busy[0], DeleteCond::any())
    .await
    .unwrap();
  let _fg = shared.enter_foreground(500);
  let mut busy_budget = HealBudget::with_pressure_and_clock(
    HealBudgetCfg {
      max_byte_per_pass: 64 * 1024,
      rate_byte_per_sec: Some(8192),
      burst_byte: Some(0),
      max_pace_wait: Duration::from_secs(10),
      ..HealBudgetCfg::default()
    },
    shared.clone(),
    VirtualClock::new(),
  );
  let mut req_busy = WindowHealReq {
    drive_li: &drives_busy,
    shard_key_li: &keys_busy,
    orig_len: 8192,
    stored_crc32c: None,
    generation: 72,
    resume_shard_off: 0,
  };
  healer
    .heal_object_windowed_with_budget(&mut req_busy, wcfg, &mut dedup, &mut busy_budget)
    .await
    .unwrap();
  let busy_snap = busy_budget.snapshot();

  assert_eq!(busy_snap.pace_wait_total, idle_snap.pace_wait_total * 2);
  assert_eq!(busy_snap.last_pressure_bps, 5_000);
}
