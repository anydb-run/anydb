//! Regression tests for `LR2_40` EC-09: multi-window scan persists and restores incremental
//! CRC32C state across budget pauses, preserves legacy `HLP1` decoding, and skips
//! `HealDeduplicator` insertion whenever CRC coverage is incomplete.

mod common;

use anydb_obj_heal::{
  BitrotHealer, HealBudget, HealBudgetCfg, HealCfg, HealDeduplicator, HealErr, WindowHealCfg,
  WindowHealReq,
};
use anydb_spi_obj::{CodecKind, DeleteCond, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;
use crc32c_simd::crc32c;
use ec_stripe::{EcCodec, EcProfile};
use icode::{Decode, Encode};

#[derive(Encode, Decode)]
struct LegacyWireResumeState {
  magic: [u8; 4],
  scan_off: u64,
  bad_mask: Vec<u8>,
  crc: u32,
  seq: u64,
}

fn encode_legacy_hlp1(scan_off: u64, seq: u64, bad_mask: &[bool]) -> Vec<u8> {
  let bad_u8: Vec<u8> = bad_mask.iter().map(|&b| u8::from(b)).collect();
  let mut crc_buf = Vec::with_capacity(16 + bad_u8.len());
  crc_buf.extend_from_slice(&scan_off.to_le_bytes());
  crc_buf.extend_from_slice(&seq.to_le_bytes());
  crc_buf.extend_from_slice(&bad_u8);
  let crc = crc32c(&crc_buf);
  icode::encode(&LegacyWireResumeState {
    magic: *b"HLP1",
    scan_off,
    bad_mask: bad_u8,
    crc,
    seq,
  })
}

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
async fn lr2_40_ec09_incomplete_crc_and_legacy_hlp1_skip_dedup() {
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

  // Case 2: legacy 5-field HLP1 state decodes cleanly, repairs missing shard, and skips dedup.
  let (_, shards2, drives2, keys2) =
    setup_shards(profile, &payload, "lr2_40_ec09/legacy_hlp1").await;
  drives2[2]
    .delete(&keys2[2], DeleteCond::any())
    .await
    .unwrap();
  let generation = 106_u64;
  let state_key = ObjKey::parse(&format!(
    "sys/heal/stage/{generation:016x}/obj/{}/state",
    keys2[0].as_str()
  ))
  .unwrap();
  let legacy_raw = encode_legacy_hlp1(unit, 1, &[false, false, true]);
  for idx in [0, 1] {
    drives2[idx]
      .put(
        &state_key,
        &legacy_raw,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();
  }
  let mut req2 = WindowHealReq {
    drive_li: &drives2,
    shard_key_li: &keys2,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation,
    resume_shard_off: 0,
  };
  let mut budget2 = HealBudget::new(HealBudgetCfg::default());
  let report2 = healer
    .heal_object_windowed_with_budget(&mut req2, wcfg, &mut dedup, &mut budget2)
    .await
    .unwrap();
  assert!(report2.checkpoint.completed);
  assert_eq!(report2.stats.rebuilt_shard, 1);
  assert_eq!(drives2[2].get(&keys2[2]).await.unwrap().data, shards2[2]);
  assert!(
    !dedup.contains(keys2[0].as_str(), req2.generation),
    "legacy HLP1 without scan_crc_state must not insert into HealDeduplicator"
  );
}
