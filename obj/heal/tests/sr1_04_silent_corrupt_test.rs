//! SR1_04 background silent-corruption detection and repair tests for `2+1` and `4+2` EC sets.

mod common;

use anydb_obj_heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealErr, WindowHealCfg, WindowHealReq,
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use common::SpyMemStore;
use crc32c_simd::crc32c;
use ec_stripe::{EcCodec, EcProfile};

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

fn sample_payload(len: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * 37 + 13) % 251) as u8).collect()
}

#[hio::test]
async fn sr1_04_ec_2_1_repairs_silent_data_parity_and_middle_window() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let unit = profile.shard_stripe_byte();
  let payload = sample_payload(3 * 2 * 1024);
  let stored_crc = crc32c(&payload);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2 * 1024,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };
  let middle_off = 2 * unit + 17;

  // Test data shard 0, data shard 1, and parity shard 2 flipped in the middle window.
  for bad_idx in 0..3 {
    let tag = format!("sr1_04/ec21/mid_{bad_idx}");
    let (codec, shards, drives, keys) = setup_shards(profile, &payload, &tag).await;
    flip_byte_silently(
      &drives[bad_idx],
      &keys[bad_idx],
      &shards[bad_idx],
      middle_off,
    )
    .await;

    let healer = BitrotHealer::new(codec, HealCfg::default());
    let mut dedup = HealDeduplicator::new(16);
    let mut req = WindowHealReq {
      drive_li: &drives,
      shard_key_li: &keys,
      orig_len: payload.len() as u64,
      stored_crc32c: Some(stored_crc),
      generation: 10 + bad_idx as u64,
      resume_shard_off: 0,
    };

    let stats = healer
      .heal_object_windowed(&mut req, wcfg, &mut dedup)
      .await
      .unwrap();
    assert!(stats.silent_corrupt_detected >= 1);
    assert_eq!(stats.rebuilt_shard, 1);
    assert_eq!(stats.rebuilt_obj, 1);
    for idx in 0..3 {
      let actual = drives[idx].get(&keys[idx]).await.unwrap().data;
      assert_eq!(actual, shards[idx], "shard {idx} mismatch after heal");
    }
  }
}

#[hio::test]
async fn sr1_04_ec_2_1_unrecoverable_preserves_healthy_shard() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  let payload = sample_payload(3 * 2 * 1024);
  let stored_crc = crc32c(&payload);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2 * 1024,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };

  // Corrupt 2 shards (> M=1) in the same window.
  let (codec, shards, drives, keys) = setup_shards(profile, &payload, "sr1_04/ec21/over_m").await;
  let flip_off = profile.shard_stripe_byte() * 2 + 5;
  flip_byte_silently(&drives[0], &keys[0], &shards[0], flip_off).await;
  flip_byte_silently(&drives[1], &keys[1], &shards[1], flip_off).await;

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 20,
    resume_shard_off: 0,
  };
  let err = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert_eq!(err, HealErr::Unrecoverable);
  assert_eq!(drives[2].get(&keys[2]).await.unwrap().data, shards[2]);

  // Without stored_crc32c, 2+1 cannot disambiguate even a single silent flip.
  let (_, shards2, drives2, keys2) = setup_shards(profile, &payload, "sr1_04/ec21/no_crc").await;
  flip_byte_silently(&drives2[0], &keys2[0], &shards2[0], 11).await;
  let mut req_no_crc = WindowHealReq {
    drive_li: &drives2,
    shard_key_li: &keys2,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 21,
    resume_shard_off: 0,
  };
  let err2 = healer
    .heal_object_windowed(&mut req_no_crc, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert_eq!(err2, HealErr::Unrecoverable);
  assert_eq!(drives2[1].get(&keys2[1]).await.unwrap().data, shards2[1]);
  assert_eq!(drives2[2].get(&keys2[2]).await.unwrap().data, shards2[2]);
}

#[hio::test]
async fn sr1_04_ec_4_2_repairs_silent_data_parity_and_middle_window() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let unit = profile.shard_stripe_byte();
  let payload = sample_payload(3 * 2 * 1024);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2 * 1024,
    max_inflight: 6,
    max_byte_per_pass: 64 * 1024,
  };
  let middle_off = 2 * unit + 23;

  // M >= 2 locates a single silent flip in any data or parity shard without stored_crc32c.
  for bad_idx in [0, 3, 4, 5] {
    let tag = format!("sr1_04/ec42/mid_{bad_idx}");
    let (codec, shards, drives, keys) = setup_shards(profile, &payload, &tag).await;
    flip_byte_silently(
      &drives[bad_idx],
      &keys[bad_idx],
      &shards[bad_idx],
      middle_off,
    )
    .await;

    let healer = BitrotHealer::new(codec, HealCfg::default());
    let mut dedup = HealDeduplicator::new(16);
    let mut req = WindowHealReq {
      drive_li: &drives,
      shard_key_li: &keys,
      orig_len: payload.len() as u64,
      stored_crc32c: None,
      generation: 30 + bad_idx as u64,
      resume_shard_off: 0,
    };

    let stats = healer
      .heal_object_windowed(&mut req, wcfg, &mut dedup)
      .await
      .unwrap();
    assert_eq!(stats.silent_corrupt_detected, 1);
    assert_eq!(stats.rebuilt_shard, 1);
    assert_eq!(stats.rebuilt_obj, 1);
    for idx in 0..6 {
      let actual = drives[idx].get(&keys[idx]).await.unwrap().data;
      assert_eq!(actual, shards[idx], "shard {idx} mismatch after heal");
    }
  }
}

#[hio::test]
async fn sr1_04_ec_4_2_double_corrupt_with_crc_and_over_m_unrecoverable() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let unit = profile.shard_stripe_byte();
  let payload = sample_payload(3 * 2 * 1024);
  let stored_crc = crc32c(&payload);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2 * 1024,
    max_inflight: 6,
    max_byte_per_pass: 64 * 1024,
  };
  let middle_off = 2 * unit + 9;

  // Exactly M=2 silent corruptions are recovered when stored_crc32c is available.
  let (codec, shards, drives, keys) = setup_shards(profile, &payload, "sr1_04/ec42/two_bad").await;
  flip_byte_silently(&drives[1], &keys[1], &shards[1], middle_off).await;
  flip_byte_silently(&drives[4], &keys[4], &shards[4], middle_off).await;

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 40,
    resume_shard_off: 0,
  };
  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(stats.silent_corrupt_detected >= 1);
  assert_eq!(stats.rebuilt_shard, 2);
  for idx in 0..6 {
    assert_eq!(drives[idx].get(&keys[idx]).await.unwrap().data, shards[idx]);
  }

  // More than M (3) silent corruptions return Unrecoverable without harming healthy shards.
  let (_, shards3, drives3, keys3) = setup_shards(profile, &payload, "sr1_04/ec42/over_m").await;
  flip_byte_silently(&drives3[0], &keys3[0], &shards3[0], middle_off).await;
  flip_byte_silently(&drives3[2], &keys3[2], &shards3[2], middle_off).await;
  flip_byte_silently(&drives3[5], &keys3[5], &shards3[5], middle_off).await;

  let mut req3 = WindowHealReq {
    drive_li: &drives3,
    shard_key_li: &keys3,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 41,
    resume_shard_off: 0,
  };
  let err = healer
    .heal_object_windowed(&mut req3, wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert_eq!(err, HealErr::Unrecoverable);
  for idx in [1, 3, 4] {
    assert_eq!(
      drives3[idx].get(&keys3[idx]).await.unwrap().data,
      shards3[idx],
      "healthy shard {idx} must remain untouched"
    );
  }
}

#[hio::test]
async fn sr1_04_single_window_tail_padding_flip_detected_and_repaired() {
  let profile = EcProfile::new(2, 1, 1024).unwrap();
  // Non-stripe-aligned length creates zero-padded bytes in the short tail stripe.
  let payload = sample_payload(1000);
  let stored_crc = crc32c(&payload);
  let (codec, shards, drives, keys) = setup_shards(profile, &payload, "sr1_04/ec21/tail_pad").await;
  let last_off = shards[1].len() - 1;
  flip_byte_silently(&drives[1], &keys[1], &shards[1], last_off).await;

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 4096,
    max_inflight: 3,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: Some(stored_crc),
    generation: 50,
    resume_shard_off: 0,
  };

  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(stats.silent_corrupt_detected, 1);
  assert_eq!(stats.rebuilt_shard, 1);
  for idx in 0..3 {
    assert_eq!(drives[idx].get(&keys[idx]).await.unwrap().data, shards[idx]);
  }
}
