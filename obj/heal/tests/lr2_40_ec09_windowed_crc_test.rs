//! Regression tests for `LR2_40` EC-09: multi-window scan persists and restores incremental
//! CRC32C state across budget pauses, rejects corrupt or short `HLP1` frames, and skips
//! `HealDeduplicator` insertion whenever CRC coverage is incomplete.

mod common;

use anydb_obj_common::ExtentKeyCodec;
use anydb_obj_heal::{
  BitrotHealer, HealBudget, HealBudgetCfg, HealCfg, HealDeduplicator, HealErr, WindowHealCfg,
  WindowHealReq,
};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;
use crc32c_simd::crc32c;
use ec_stripe::{EcCodec, EcProfile};

fn sample_payload(len: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * 37 + 13) % 251) as u8).collect()
}

async fn setup_shards(
  profile: EcProfile,
  payload: &[u8],
  prefix: &str,
) -> (EcCodec, Vec<Vec<u8>>, Vec<SpyMemStore>, Vec<ObjKey>) {
  let codec = EcCodec::new(profile).unwrap();
  let shards = codec.encode(payload).unwrap();
  let total = profile.total_cnt();
  let drives: Vec<SpyMemStore> = (0..total).map(|_| SpyMemStore::new()).collect();
  let keys: Vec<ObjKey> = (0..total)
    .map(|i| ObjKey::parse(&format!("{prefix}/s{i}")).unwrap())
    .collect();
  for i in 0..total {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  (codec, shards, drives, keys)
}

async fn flip_byte_silently(drive: &SpyMemStore, key: &ObjKey, shard: &[u8], off: usize) {
  let mut dirty = shard.to_vec();
  dirty[off] ^= 0x01;
  drive.put(key, &dirty, PutCond::overwrite()).await.unwrap();
}

#[hio::test]
async fn lr2_40_ec09_multi_window_resumed_crc_detects_flip_with_k_online() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let payload = sample_payload(4 * profile.stripe_byte as usize);
  let stored_crc = crc32c(&payload);
  let (codec, shards, drives, keys) =
    setup_shards(profile, &payload, "lr2_40_ec09/k_online_flip").await;

  // Flip window 0 on drive 0 and delete drive 2 so only K=2 drives remain readable.
  flip_byte_silently(&drives[0], &keys[0], &shards[0], 17).await;
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: profile.stripe_byte as usize,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 101,
    resume_shard_off: 0,
  };

  // Round 1 scans window 0 (2 drives * unit bytes), then pauses and persists scan_crc_state.
  let mut b1 = HealBudget::new(HealBudgetCfg {
    max_scan_byte_per_pass: Some(2 * unit),
    ..HealBudgetCfg::default()
  });
  let r1 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b1)
    .await
    .unwrap();
  assert!(r1.stats.paused_for_budget);
  assert!(!r1.checkpoint.scan_completed);
  assert_eq!(r1.checkpoint.scan_shard_off, unit);
  assert!(!dedup.contains(keys[0].as_str(), req.generation));

  // Round 2 reloads persisted state with resume_shard_off reset to 0, restores CRC32C, and
  // catches the silent window-0 flip once all windows finish scanning.
  req.resume_shard_off = 0;
  let mut b2 = HealBudget::new(HealBudgetCfg::default());
  let err = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b2)
    .await
    .unwrap_err();
  assert_eq!(err, HealErr::Unrecoverable);
  assert!(!dedup.contains(keys[0].as_str(), req.generation));
}

#[hio::test]
async fn lr2_40_ec09_multi_window_crc_mismatch_repairs_when_parity_available() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let payload = sample_payload(4 * profile.stripe_byte as usize);
  let stored_crc = crc32c(&payload);
  let (codec, shards, drives, keys) =
    setup_shards(profile, &payload, "lr2_40_ec09/parity_repair").await;

  flip_byte_silently(&drives[0], &keys[0], &shards[0], 17).await;

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: profile.stripe_byte as usize,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 102,
    resume_shard_off: 0,
  };

  let mut b1 = HealBudget::new(HealBudgetCfg {
    max_scan_byte_per_pass: Some(3 * unit),
    ..HealBudgetCfg::default()
  });
  let r1 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b1)
    .await
    .unwrap();
  assert!(r1.stats.paused_for_budget);
  assert_eq!(r1.checkpoint.scan_shard_off, 0);

  let mut b2 = HealBudget::new(HealBudgetCfg::default());
  let r2 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b2)
    .await
    .unwrap();
  assert!(r2.checkpoint.completed);
  assert_eq!(r2.stats.rebuilt_shard, 1);
  assert!(dedup.contains(keys[0].as_str(), req.generation));
  for idx in 0..3 {
    assert_eq!(drives[idx].get(&keys[idx]).await.unwrap().data, shards[idx]);
  }
}

#[hio::test]
async fn lr2_40_ec09_clean_resumed_scan_and_rebuild_pause_keep_dedup() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let payload = sample_payload(4 * profile.stripe_byte as usize);
  let stored_crc = crc32c(&payload);
  let (codec, shards, drives, keys) =
    setup_shards(profile, &payload, "lr2_40_ec09/clean_resume").await;
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: profile.stripe_byte as usize,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 103,
    resume_shard_off: 0,
  };

  let mut b1 = HealBudget::new(HealBudgetCfg {
    max_scan_byte_per_pass: Some(2 * unit),
    ..HealBudgetCfg::default()
  });
  let r1 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b1)
    .await
    .unwrap();
  assert!(r1.stats.paused_for_budget);
  assert_eq!(r1.checkpoint.scan_shard_off, unit);

  req.resume_shard_off = 0;
  let mut b2 = HealBudget::new(HealBudgetCfg::default());
  let r2 = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut b2)
    .await
    .unwrap();
  assert!(r2.checkpoint.completed);
  assert_eq!(r2.stats.rebuilt_shard, 1);
  assert!(dedup.contains(keys[0].as_str(), req.generation));
  assert_eq!(drives[2].get(&keys[2]).await.unwrap().data, shards[2]);

  // Also verify pausing during rebuild preserves the completed scan CRC state.
  let (_, shards2, drives2, keys2) =
    setup_shards(profile, &payload, "lr2_40_ec09/rebuild_pause").await;
  drives2[2]
    .delete(&keys2[2], DeleteCond::any())
    .await
    .unwrap();
  let mut req2 = WindowHealReq {
    drive_li: &drives2,
    shard_key_li: &keys2,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 104,
    resume_shard_off: 0,
  };
  let mut br1 = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: unit,
    ..HealBudgetCfg::default()
  });
  let rr1 = healer
    .heal_object_windowed_with_budget(&mut req2, wcfg, &mut dedup, &mut br1)
    .await
    .unwrap();
  assert!(rr1.stats.paused_for_budget);
  assert!(rr1.checkpoint.scan_completed);

  req2.resume_shard_off = 0;
  let mut br2 = HealBudget::new(HealBudgetCfg::default());
  let rr2 = healer
    .heal_object_windowed_with_budget(&mut req2, wcfg, &mut dedup, &mut br2)
    .await
    .unwrap();
  assert!(rr2.checkpoint.completed);
  assert!(dedup.contains(keys2[0].as_str(), req2.generation));
  assert_eq!(drives2[2].get(&keys2[2]).await.unwrap().data, shards2[2]);
}

#[hio::test]
async fn lr2_40_ec09_incomplete_crc_skips_dedup_and_rejects_corrupt_hlp1() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let payload = sample_payload(4 * profile.stripe_byte as usize);
  let stored_crc = crc32c(&payload);
  let wcfg = WindowHealCfg {
    stripe_window_byte: profile.stripe_byte as usize,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };

  // Case 1: resume_shard_off > 0 without persisted CRC state marks scan_crc_incomplete.
  let (codec, shards, drives, keys) =
    setup_shards(profile, &payload, "lr2_40_ec09/no_state_resume").await;
  flip_byte_silently(&drives[0], &keys[0], &shards[0], 17).await;
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 105,
    resume_shard_off: unit,
  };
  let mut budget = HealBudget::new(HealBudgetCfg::default());
  let report = healer
    .heal_object_windowed_with_budget(&mut req, wcfg, &mut dedup, &mut budget)
    .await
    .unwrap();
  assert!(report.checkpoint.completed);
  assert!(
    !dedup.contains(keys[0].as_str(), req.generation),
    "must not insert into HealDeduplicator when CRC state is incomplete"
  );

  // Case 2: short/corrupt HLP1 frames are rejected, forcing a full scan from offset 0.
  let (_, shards2, drives2, keys2) =
    setup_shards(profile, &payload, "lr2_40_ec09/short_hlp1").await;
  drives2[2]
    .delete(&keys2[2], DeleteCond::any())
    .await
    .unwrap();
  let generation2 = 106_u64;
  let state_key2 = ExtentKeyCodec::encode_stage_state_key(generation2, &keys2[0]).unwrap();
  let mut req2 = WindowHealReq {
    drive_li: &drives2,
    shard_key_li: &keys2,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: generation2,
    resume_shard_off: 0,
  };
  let mut pause_budget = HealBudget::new(HealBudgetCfg {
    max_scan_byte_per_pass: Some(2 * unit),
    ..HealBudgetCfg::default()
  });
  let paused = healer
    .heal_object_windowed_with_budget(&mut req2, wcfg, &mut dedup, &mut pause_budget)
    .await
    .unwrap();
  assert!(paused.stats.paused_for_budget);
  assert_eq!(paused.checkpoint.scan_shard_off, unit);

  let valid_raw = drives2[0].get(&state_key2).await.unwrap().data;
  assert!(valid_raw.starts_with(b"HLP1"));
  assert_eq!(u16::from_le_bytes([valid_raw[4], valid_raw[5]]), 2);
  assert!(valid_raw.len() > 24);

  // Replace valid state on drive 0 with a short frame and on drive 1 with a truncated frame.
  let truncated_raw = &valid_raw[..valid_raw.len() - 5];
  let mut bad_incompat = valid_raw.clone();
  bad_incompat[11] |= 0x80;
  let mut trailing_raw = valid_raw.clone();
  trailing_raw.push(0xaa);
  drives2[0]
    .put(
      &state_key2,
      b"HLP1\x02\x00",
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  drives2[1]
    .put(
      &state_key2,
      truncated_raw,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  drives2[2]
    .put(
      &state_key2,
      &bad_incompat,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  drives2[0]
    .put(
      &state_key2,
      &trailing_raw,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  flip_byte_silently(&drives2[0], &keys2[0], &shards2[0], 17).await;

  req2.resume_shard_off = 0;
  let mut budget2 = HealBudget::new(HealBudgetCfg::default());
  let err = healer
    .heal_object_windowed_with_budget(&mut req2, wcfg, &mut dedup, &mut budget2)
    .await
    .unwrap_err();
  assert_eq!(err, HealErr::Unrecoverable);
  assert!(!dedup.contains(keys2[0].as_str(), req2.generation));

  // Also verify a CRC-corrupted HLP1 frame is rejected and repairs cleanly from offset 0.
  let (_, _, drives3, keys3) = setup_shards(profile, &payload, "lr2_40_ec09/corrupt_crc").await;
  drives3[2]
    .delete(&keys3[2], DeleteCond::any())
    .await
    .unwrap();
  let generation3 = 107_u64;
  let state_key3 = ExtentKeyCodec::encode_stage_state_key(generation3, &keys3[0]).unwrap();
  let mut corrupt_raw = valid_raw;
  let flip_idx = corrupt_raw.len() - 1;
  corrupt_raw[flip_idx] ^= 0xff;
  for idx in [0, 1] {
    drives3[idx]
      .put(
        &state_key3,
        &corrupt_raw,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }
  let mut req3 = WindowHealReq {
    drive_li: &drives3,
    shard_key_li: &keys3,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: generation3,
    resume_shard_off: 0,
  };
  let mut budget3 = HealBudget::new(HealBudgetCfg::default());
  let report3 = healer
    .heal_object_windowed_with_budget(&mut req3, wcfg, &mut dedup, &mut budget3)
    .await
    .unwrap();
  assert!(report3.checkpoint.completed);
  assert_eq!(report3.stats.rebuilt_shard, 1);
  assert!(dedup.contains(keys3[0].as_str(), req3.generation));
}
