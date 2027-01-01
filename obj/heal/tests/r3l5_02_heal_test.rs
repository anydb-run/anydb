//! Regression tests for `R3L5_02`: staging isolation onto healthy spare drives, `dedup` capacity
//! pressure resumption without `O(K^2)` rescan, immediate mixed-drive orphan cleanup, strict
//! staged `range_read` error propagation, and progress preservation across stage cleanup errors.

mod common;

use core::future::Future;
use std::{cell::Cell, rc::Rc};

use anydb_obj_heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealErr, WindowHealCfg, WindowHealReq,
};
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use common::SpyMemStore;
use ec_stripe::{EcCodec, EcProfile};

#[derive(Clone)]
struct FaultStageDrive {
  inner: SpyMemStore,
  reject_stage_put: Rc<Cell<bool>>,
  reject_state_put: Rc<Cell<bool>>,
  stage_put_attempts: Rc<Cell<usize>>,
  stage_read_err: Rc<Cell<u8>>,
  stage_delete_err: Rc<Cell<bool>>,
  data_range_reads: Rc<Cell<usize>>,
  corrupt_data_after_reads: Rc<Cell<Option<usize>>>,
}

impl FaultStageDrive {
  fn new() -> Self {
    Self {
      inner: SpyMemStore::new(),
      reject_stage_put: Rc::new(Cell::new(false)),
      reject_state_put: Rc::new(Cell::new(false)),
      stage_put_attempts: Rc::new(Cell::new(0)),
      stage_read_err: Rc::new(Cell::new(0)),
      stage_delete_err: Rc::new(Cell::new(false)),
      data_range_reads: Rc::new(Cell::new(0)),
      corrupt_data_after_reads: Rc::new(Cell::new(None)),
    }
  }
}

impl ObjStore for FaultStageDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("sys/heal/stage/") {
      if key.as_str().ends_with("/state") {
        if self.reject_state_put.get() {
          return Err(ObjErr::Backend("StatePersistErr".into()));
        }
      } else {
        self
          .stage_put_attempts
          .set(self.stage_put_attempts.get() + 1);
        if self.reject_stage_put.get() {
          return Err(ObjErr::Backend("OutOfSpace".into()));
        }
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().starts_with("sys/heal/stage/") {
      match self.stage_read_err.get() {
        1 => {
          return Err(ObjErr::StaleEpoch {
            expected: Epoch(9),
            actual: Epoch(1),
          });
        }
        2 => {
          return Err(ObjErr::Corrupt {
            expected: 0xAABB_CCDD,
            actual: 0x1122_3344,
          });
        }
        _ => {}
      }
    } else {
      let n = self.data_range_reads.get() + 1;
      self.data_range_reads.set(n);
      if self
        .corrupt_data_after_reads
        .get()
        .is_some_and(|limit| n > limit)
      {
        return Err(ObjErr::Corrupt {
          expected: 0xDEAD_BEEF,
          actual: 0xBAD0_C0DE,
        });
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if key.as_str().starts_with("sys/heal/stage/") && self.stage_delete_err.get() {
      return Err(ObjErr::Backend("injected stage delete error".into()));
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

impl ObjStreamStore for FaultStageDrive {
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

async fn setup_fault_drives(
  codec: &EcCodec,
  prefix: &str,
  orig_len: usize,
) -> (Vec<Vec<u8>>, Vec<FaultStageDrive>, Vec<ObjKey>) {
  let payload: Vec<u8> = (0_usize..orig_len)
    .map(|i| ((i * 37 + 11) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();
  let drives: Vec<FaultStageDrive> = (0..shards.len()).map(|_| FaultStageDrive::new()).collect();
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
  (shards, drives, keys)
}

#[hio::test]
async fn r3l5_02_staging_isolated_away_from_faulty_target_drive() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16384;
  let total_shard_len = profile.shard_len(orig_len as u64);
  let (shards, drives, keys) = setup_fault_drives(&codec, "r3l5_02/iso", orig_len).await;

  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[0].reject_stage_put.set(true);

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(8);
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
    generation: 101,
    resume_shard_off: 0,
  };

  let p1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(p1.paused_for_budget);
  assert_eq!(drives[0].stage_put_attempts.get(), 0);

  let p2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!p2.paused_for_budget);
  assert_eq!(p2.rebuilt_shard, 1);
  assert_eq!(drives[0].stage_put_attempts.get(), 0);

  let got = drives[0].get(&keys[0]).await.unwrap();
  assert_eq!(got.data, shards[0]);
  assert_eq!(got.meta.checksum, Checksum::crc32c(&shards[0]));
  for d in &drives {
    let leftover = d
      .list_page(&ListPageReq::prefix("sys/heal/stage/", 64))
      .await
      .unwrap();
    assert!(leftover.item_li.is_empty());
  }
}

#[hio::test]
async fn r3l5_02_dedup_capacity_pressure_resumes_without_rescan() {
  let profile = EcProfile::new(4, 2, 64 * 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let orig_len = 256 * 1024;
  let total_shard_len = profile.shard_len(orig_len as u64);
  assert_eq!(total_shard_len, 4 * unit);

  let (shards_a, drives_a, keys_a) = setup_fault_drives(&codec, "r3l5_02/obj_a", orig_len).await;
  let (shards_b, drives_b, keys_b) = setup_fault_drives(&codec, "r3l5_02/obj_b", 8192).await;
  drives_a[0]
    .delete(&keys_a[0], DeleteCond::any())
    .await
    .unwrap();
  drives_b[0]
    .delete(&keys_b[0], DeleteCond::any())
    .await
    .unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(1);
  let wcfg_a = WindowHealCfg {
    stripe_window_byte: 64 * 1024,
    max_inflight: 4,
    max_byte_per_pass: unit,
  };
  let mut req_a = WindowHealReq {
    drive_li: &drives_a,
    shard_key_li: &keys_a,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 201,
    resume_shard_off: 0,
  };

  let p1 = healer
    .heal_object_windowed(&mut req_a, wcfg_a, &mut dedup)
    .await
    .unwrap();
  assert!(p1.paused_for_budget);
  assert_eq!(req_a.resume_shard_off, total_shard_len);

  // Heal object B between passes of object A under dedup capacity 1.
  let mut req_b = WindowHealReq {
    drive_li: &drives_b,
    shard_key_li: &keys_b,
    orig_len: 8192,
    stored_crc32c: None,
    generation: 202,
    resume_shard_off: 0,
  };
  let pb = healer
    .heal_object_windowed(
      &mut req_b,
      WindowHealCfg {
        stripe_window_byte: 64 * 1024,
        max_inflight: 4,
        max_byte_per_pass: 1024 * 1024,
      },
      &mut dedup,
    )
    .await
    .unwrap();
  assert_eq!(pb.rebuilt_shard, 1);
  assert_eq!(drives_b[0].get(&keys_b[0]).await.unwrap().data, shards_b[0]);

  // Resume object A even with a freshly built request carrying `resume_shard_off: 0`.
  for pass in 1..4 {
    let mut fresh_req_a = WindowHealReq {
      drive_li: &drives_a,
      shard_key_li: &keys_a,
      orig_len: orig_len as u64,
      stored_crc32c: None,
      generation: 201,
      resume_shard_off: 0,
    };
    let st = healer
      .heal_object_windowed(&mut fresh_req_a, wcfg_a, &mut dedup)
      .await
      .unwrap();
    assert_eq!(fresh_req_a.resume_shard_off, total_shard_len);
    if pass < 3 {
      assert!(st.paused_for_budget);
      assert_eq!(st.rebuilt_shard, 0);
    } else {
      assert!(!st.paused_for_budget);
      assert_eq!(st.rebuilt_shard, 1);
    }
  }

  for (idx, d) in drives_a.iter().enumerate().skip(1) {
    let reads = d.data_range_reads.get() as u64;
    assert!(
      reads <= 8,
      "drive {idx} re-scanned completed windows under dedup(1): reads={reads}"
    );
  }
  assert_eq!(drives_a[0].get(&keys_a[0]).await.unwrap().data, shards_a[0]);
}

#[hio::test]
async fn r3l5_02_mixed_healthy_and_bad_drives_cleans_healthy_orphans_immediately() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16384;
  let total_shard_len = profile.shard_len(orig_len as u64);
  let (shards, drives, keys) = setup_fault_drives(&codec, "r3l5_02/mixed", orig_len).await;

  let orphan_key =
    ObjKey::parse("sys/heal/stage/000000000000012f/obj/r3l5_02/mixed/s0/0/0000000000000000")
      .unwrap();
  drives[0]
    .inner
    .put(&orphan_key, &shards[0][..512], PutCond::overwrite())
    .await
    .unwrap();
  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(8);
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
    generation: 0x12f,
    resume_shard_off: 0,
  };

  let p1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(p1.paused_for_budget);
  assert!(
    matches!(drives[0].head(&orphan_key).await, Err(ObjErr::NotFound)),
    "healthy drive[0] orphan must be removed immediately while drive[1] is still bad"
  );

  let p2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!p2.paused_for_budget);
  assert_eq!(p2.rebuilt_shard, 1);
  assert_eq!(drives[1].get(&keys[1]).await.unwrap().data, shards[1]);
}

#[hio::test]
async fn r3l5_02_stage_range_read_propagates_non_corrupt_errors_and_recovers_corrupt() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16384;
  let total_shard_len = profile.shard_len(orig_len as u64);
  let (shards, drives, keys) = setup_fault_drives(&codec, "r3l5_02/stage_err", orig_len).await;

  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  let staged_key =
    ObjKey::parse("sys/heal/stage/0000000000000195/obj/r3l5_02/stage_err/s0/0/0000000000000000")
      .unwrap();
  drives[2]
    .inner
    .put(&staged_key, &shards[0][..2048], PutCond::overwrite())
    .await
    .unwrap();
  drives[2].stage_read_err.set(1);

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(8);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: total_shard_len,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 0x195,
    resume_shard_off: 0,
  };

  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(
    matches!(err, HealErr::Obj(ref msg) if msg.contains("stale epoch")),
    "StaleEpoch on staged range_read must propagate instead of falling back: {err:?}"
  );

  // Corrupt staged part falls back to EC reconstruction and repairs cleanly.
  drives[2].stage_read_err.set(2);
  let ok = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(ok.rebuilt_shard, 1);
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);
}

#[hio::test]
async fn r3l5_02_stage_cleanup_error_preserves_remaining_bad_drive_progress() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16384;
  let total_shard_len = profile.shard_len(orig_len as u64);
  let (shards, drives, keys) = setup_fault_drives(&codec, "r3l5_02/cleanup_err", orig_len).await;

  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();
  let staged_0 =
    ObjKey::parse("sys/heal/stage/00000000000001f4/obj/r3l5_02/cleanup_err/s0/0/0000000000000000")
      .unwrap();
  drives[2]
    .inner
    .put(
      &staged_0,
      &shards[0][..total_shard_len as usize / 2],
      PutCond::overwrite(),
    )
    .await
    .unwrap();
  drives[2].stage_delete_err.set(true);

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(8);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: total_shard_len,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 500,
    resume_shard_off: 0,
  };

  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::Obj(ref msg) if msg.contains("stage cleanup failed")));
  assert_eq!(req.resume_shard_off, total_shard_len);
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);

  drives[2].stage_delete_err.set(false);
  let baseline_reads = drives[3].data_range_reads.get();
  let p2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!p2.paused_for_budget);
  assert_eq!(p2.rebuilt_shard, 1);
  assert_eq!(drives[1].get(&keys[1]).await.unwrap().data, shards[1]);
  // Verify pass 2 skipped the 8-window verify scan and only read the 4 windows in 2048..4096.
  let pass2_reads = drives[3].data_range_reads.get() - baseline_reads;
  assert_eq!(
    pass2_reads, 4,
    "pass 2 must not rescan after cleanup error: pass2_reads={pass2_reads}"
  );
}

#[hio::test]
async fn r3l5_02_save_resume_failure_preserves_cursor_and_surfaces_error() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig_len = 16384;
  let total_shard_len = profile.shard_len(orig_len as u64);

  // Case 1: budget-pause checkpoint persistence fails -> cursor remains 0 and error surfaces.
  let (_, drives_pause, keys_pause) =
    setup_fault_drives(&codec, "r3l5_02/save_pause_err", orig_len).await;
  drives_pause[0]
    .delete(&keys_pause[0], DeleteCond::any())
    .await
    .unwrap();
  drives_pause[1]
    .delete(&keys_pause[1], DeleteCond::any())
    .await
    .unwrap();
  for d in &drives_pause {
    d.reject_state_put.set(true);
  }
  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(8);
  let mut req_pause = WindowHealReq {
    drive_li: &drives_pause,
    shard_key_li: &keys_pause,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 601,
    resume_shard_off: 0,
  };
  let err_pause = healer
    .heal_object_windowed(
      &mut req_pause,
      WindowHealCfg {
        stripe_window_byte: 2048,
        max_inflight: 2,
        max_byte_per_pass: total_shard_len,
      },
      &mut dedup,
    )
    .await
    .unwrap_err();
  assert!(
    matches!(err_pause, HealErr::Obj(ref msg) if msg.contains("StatePersistErr")),
    "expected StatePersistErr, got {err_pause:?}"
  );
  assert_eq!(req_pause.resume_shard_off, 0);

  // Case 2: stage put fails -> abort_or_save_stage surfaces save_resume_on_pause failure too.
  let (_, drives_abort, keys_abort) =
    setup_fault_drives(&codec, "r3l5_02/abort_save_err", orig_len).await;
  drives_abort[0]
    .delete(&keys_abort[0], DeleteCond::any())
    .await
    .unwrap();
  for d in &drives_abort {
    d.reject_stage_put.set(true);
    d.reject_state_put.set(true);
  }
  let mut req_abort = WindowHealReq {
    drive_li: &drives_abort,
    shard_key_li: &keys_abort,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 602,
    resume_shard_off: 0,
  };
  let err_abort = healer
    .heal_object_windowed(
      &mut req_abort,
      WindowHealCfg {
        stripe_window_byte: 2048,
        max_inflight: 2,
        max_byte_per_pass: total_shard_len / 2,
      },
      &mut dedup,
    )
    .await
    .unwrap_err();
  assert!(
    matches!(
      err_abort,
      HealErr::Obj(ref msg)
        if msg.contains("OutOfSpace") && msg.contains("resume checkpoint save failed")
    ),
    "expected combined OutOfSpace + resume checkpoint save error, got {err_abort:?}"
  );
  assert_eq!(req_abort.resume_shard_off, 0);

  // Case 3: Unrecoverable during partial rebuild keeps HealErr::Unrecoverable priority even if purge fails.
  let (shards_unrec, drives_unrec, keys_unrec) =
    setup_fault_drives(&codec, "r3l5_02/unrec_prio", orig_len).await;
  drives_unrec[0]
    .delete(&keys_unrec[0], DeleteCond::any())
    .await
    .unwrap();
  let staged_key =
    ObjKey::parse("sys/heal/stage/000000000000025b/obj/r3l5_02/unrec_prio/s0/0/0000000000000000")
      .unwrap();
  drives_unrec[1]
    .inner
    .put(&staged_key, &shards_unrec[0][..512], PutCond::overwrite())
    .await
    .unwrap();
  drives_unrec[1].stage_delete_err.set(true);
  // Scan reads 8 windows (stripe_window_byte=2048 => 512B/shard); corrupt 2 more shards on rebuild.
  drives_unrec[2].corrupt_data_after_reads.set(Some(8));
  drives_unrec[3].corrupt_data_after_reads.set(Some(8));
  let mut req_unrec = WindowHealReq {
    drive_li: &drives_unrec,
    shard_key_li: &keys_unrec,
    orig_len: orig_len as u64,
    stored_crc32c: None,
    generation: 0x25b,
    resume_shard_off: 0,
  };
  let err_unrec = healer
    .heal_object_windowed(
      &mut req_unrec,
      WindowHealCfg {
        stripe_window_byte: 2048,
        max_inflight: 2,
        max_byte_per_pass: total_shard_len / 2,
      },
      &mut dedup,
    )
    .await
    .unwrap_err();
  assert_eq!(err_unrec, HealErr::Unrecoverable);
  assert_eq!(req_unrec.resume_shard_off, 0);
}
