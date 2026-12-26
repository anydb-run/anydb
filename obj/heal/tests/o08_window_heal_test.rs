//! O08/RV24 windowed bitrot heal tests: inflight bounding, dedup, budget pause/resume,
//! oversized/partial corrupt exclusion, and bounded `SeenGenerations`.

mod common;

use std::{cell::Cell, rc::Rc};

use anydb_obj_ec::{EcCodec, EcProfile};
use anydb_obj_heal::{
  BitrotHealer, HealCfg, HealDeduplicator, HealErr, RebalanceCheckpoint, SeenGenerations,
  WindowHealCfg, WindowHealReq,
};
use anydb_spi_obj::{Checksum, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;

#[hio::test]
async fn o08_windowed_heal_respects_inflight_window_dedup_and_budget() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..8192).map(|i| (i % 251) as u8).collect();
  let shards = codec.encode(&payload).unwrap();

  let cur_inflight = Rc::new(Cell::new(0));
  let max_inflight = Rc::new(Cell::new(0));
  let drives: Vec<SpyMemStore> = (0..6)
    .map(|_| {
      let mut s = SpyMemStore::new();
      s.hooks.inflight_track = Some((Rc::clone(&cur_inflight), Rc::clone(&max_inflight)));
      s
    })
    .collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("o08/win/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();
  drives[4].hooks.corrupt_bitrot.set(true);

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 2048,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    generation: 7,
    resume_shard_off: 0,
  };

  let s1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(
    max_inflight.get() <= 2,
    "inflight exceeded window 2: {}",
    max_inflight.get()
  );
  assert!(s1.paused_for_budget);
  assert!(!s1.deduplicated);
  assert_eq!(s1.rebuilt_shard, 1);
  assert_eq!(s1.bytes_rebuilt, 2048);

  let rebuilt_2 = drives[2].get(&keys[2]).await.unwrap();
  assert_eq!(rebuilt_2.data, shards[2]);
  assert_eq!(rebuilt_2.meta.checksum, Checksum::crc32c(&shards[2]));
  assert!(matches!(
    drives[4].get(&keys[4]).await,
    Err(ObjErr::Corrupt { .. })
  ));

  let s2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!s2.paused_for_budget);
  assert!(!s2.deduplicated);
  assert_eq!(s2.rebuilt_shard, 1);
  assert_eq!(s2.bytes_rebuilt, 2048);
  assert_eq!(req.resume_shard_off, 2048);

  let rebuilt_4 = drives[4].get(&keys[4]).await.unwrap();
  assert_eq!(rebuilt_4.data, shards[4]);
  assert_eq!(rebuilt_4.meta.checksum, Checksum::crc32c(&shards[4]));

  let dup = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(dup.deduplicated);
  assert_eq!(dup.rebuilt_shard, 0);

  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();
  let mut surviving: Vec<Option<Vec<u8>>> = vec![None, None];
  for idx in 2..6 {
    surviving.push(Some(drives[idx].get(&keys[idx]).await.unwrap().data));
  }
  codec
    .reconstruct_shards(&mut surviving, payload.len())
    .unwrap();
  let mut restored = Vec::with_capacity(payload.len());
  let unit = profile.shard_stripe_byte();
  for stripe in 0..payload.len().div_ceil(profile.stripe_byte as usize) {
    for shard in surviving.iter().take(usize::from(profile.data_cnt)) {
      let s = shard.as_ref().unwrap();
      let take = (payload.len() - restored.len()).min(unit);
      restored.extend_from_slice(&s[stripe * unit..stripe * unit + take]);
    }
  }
  assert_eq!(restored, payload);

  drives[0]
    .put(&keys[0], &shards[0], PutCond::if_absent())
    .await
    .unwrap();
  drives[1]
    .put(&keys[1], &shards[1], PutCond::if_absent())
    .await
    .unwrap();
  drives[3].delete(&keys[3], DeleteCond::any()).await.unwrap();

  let too_tight_wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 2,
    max_byte_per_pass: 128,
  };
  let mut req_tight = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    generation: 9,
    resume_shard_off: 0,
  };
  let werr = healer
    .heal_object_windowed(&mut req_tight, too_tight_wcfg, &mut dedup)
    .await
    .unwrap_err();
  assert!(matches!(
    werr,
    HealErr::BudgetExceeded {
      limit: 128,
      actual: 256
    }
  ));
  assert!(matches!(
    drives[3].get(&keys[3]).await,
    Err(ObjErr::NotFound)
  ));

  let s_retry = healer
    .heal_object_windowed(&mut req_tight, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(s_retry.rebuilt_shard, 1);
  assert!(!s_retry.deduplicated);
  assert_eq!(drives[3].get(&keys[3]).await.unwrap().data, shards[3]);

  drives[5].delete(&keys[5], DeleteCond::any()).await.unwrap();
  let tight_healer = BitrotHealer::new(
    EcCodec::new(profile).unwrap(),
    HealCfg {
      max_obj_per_pass: 1,
      max_byte_per_pass: 64,
    },
  );
  let err = tight_healer
    .heal_object(&drives, &keys, payload.len())
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::BudgetExceeded { .. }));
}

#[test]
fn o08_seen_generations_stays_bounded_under_100k_inserts() {
  let mut bounded = SeenGenerations::with_capacity(64);
  for i in 0..1000_u64 {
    assert!(bounded.insert((format!("k/{i:04}").into_boxed_str(), i)));
  }
  assert_eq!(bounded.len(), 64);
  assert!(!bounded.contains(&(Box::from("k/0000"), 0)));
  assert!(bounded.contains(&(Box::from("k/0999"), 999)));

  let mut ckpt = RebalanceCheckpoint::default();
  for i in 0..100_000_u64 {
    ckpt
      .seen_generations
      .insert((format!("p/{i:06}").into_boxed_str(), 1));
  }
  assert!(ckpt.seen_generations.len() <= 16_384);
}

#[hio::test]
async fn rv24_01_windowed_heal_excludes_oversized_and_partial_corrupt_shards() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..8192)
    .map(|i| ((i * 31 + 7) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();

  let drives: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("rv24/oversize/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();
  drives[4]
    .inner
    .put(&keys[4], &vec![0xE5; 2560], PutCond::overwrite())
    .await
    .unwrap();
  drives[4].hooks.dirty_tail.set(true);

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 4096,
    max_inflight: 4,
    max_byte_per_pass: 64 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    generation: 11,
    resume_shard_off: 0,
  };
  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(stats.rebuilt_shard, 2);
  assert_eq!(drives[4].hooks.range_read_cnt.get(), 0);
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);
  assert_eq!(drives[4].get(&keys[4]).await.unwrap().data, shards[4]);

  drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap();
  drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap();
  let mut surviving: Vec<Option<Vec<u8>>> = vec![
    Some(drives[0].get(&keys[0]).await.unwrap().data),
    None,
    None,
  ];
  for d in drives.iter().zip(&keys).skip(3) {
    surviving.push(Some(d.0.get(d.1).await.unwrap().data));
  }
  codec
    .reconstruct_shards(&mut surviving, payload.len())
    .unwrap();
  let mut restored = Vec::with_capacity(payload.len());
  let unit = profile.shard_stripe_byte();
  for stripe in 0..payload.len().div_ceil(profile.stripe_byte as usize) {
    for shard in surviving.iter().take(usize::from(profile.data_cnt)) {
      let s = shard.as_ref().unwrap();
      let take = (payload.len() - restored.len()).min(unit);
      restored.extend_from_slice(&s[stripe * unit..stripe * unit + take]);
    }
  }
  assert_eq!(restored, payload);

  let drives2: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let keys2: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("rv24/partial/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives2[i]
      .put(&keys2[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives2[0]
    .delete(&keys2[0], DeleteCond::any())
    .await
    .unwrap();
  drives2[4].hooks.corrupt_first_window.set(true);
  drives2[4].hooks.dirty_tail_after_corrupt.set(true);

  let mut req2 = WindowHealReq {
    drive_li: &drives2,
    shard_key_li: &keys2,
    orig_len: payload.len() as u64,
    generation: 12,
    resume_shard_off: 0,
  };
  let stats2 = healer
    .heal_object_windowed(&mut req2, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(stats2.rebuilt_shard, 2);
  assert_eq!(drives2[4].hooks.range_read_cnt.get(), 1);
  assert_eq!(drives2[0].get(&keys2[0]).await.unwrap().data, shards[0]);
  assert_eq!(drives2[4].get(&keys2[4]).await.unwrap().data, shards[4]);
}

#[hio::test]
async fn r2l5_04_windowed_heal_skips_completed_scans_across_four_passes() {
  let profile = EcProfile::new(4, 2, 64 * 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let unit = profile.shard_stripe_byte() as u64;
  let orig_len = 256 * 1024;
  let total_shard_len = profile.shard_len(orig_len as u64);
  assert_eq!(total_shard_len, 4 * unit);

  let payload: Vec<u8> = (0_usize..orig_len)
    .map(|i| ((i * 29) % 251) as u8)
    .collect();
  let shards = codec.encode(&payload).unwrap();
  let drives: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("r2l5_04/scan4/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 64 * 1024,
    max_inflight: 4,
    max_byte_per_pass: unit,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: orig_len as u64,
    generation: 21,
    resume_shard_off: 0,
  };

  for pass in 0..4 {
    let st = healer
      .heal_object_windowed(&mut req, wcfg, &mut dedup)
      .await
      .unwrap();
    if pass < 3 {
      assert!(st.paused_for_budget);
      assert_eq!(st.rebuilt_shard, 0);
    } else {
      assert!(!st.paused_for_budget);
      assert_eq!(st.rebuilt_shard, 1);
    }
  }

  for (idx, d) in drives.iter().enumerate().skip(1) {
    let scanned_bytes = d.hooks.range_read_cnt.get() as u64 * unit;
    assert!(
      scanned_bytes <= 2 * total_shard_len,
      "drive {idx} exceeded 2x scan budget: {scanned_bytes} > {}",
      2 * total_shard_len
    );
  }
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);
}

#[hio::test]
async fn r2l5_04_orphan_stage_on_healthy_drive_is_cleaned_without_rewrite() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..8192).map(|i| ((i * 7) % 251) as u8).collect();
  let shards = codec.encode(&payload).unwrap();

  let drives: Vec<SpyMemStore> = (0..6).map(|_| SpyMemStore::new()).collect();
  let keys: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("r2l5_04/orphan/s{i}")).unwrap())
    .collect();
  for i in 0..6 {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  let orphan_key =
    ObjKey::parse("sys/heal/stage/000000000000002b/obj/r2l5_04/orphan/s0/0/0000000000000000")
      .unwrap();
  drives[0]
    .put(&orphan_key, &shards[0][..256], PutCond::overwrite())
    .await
    .unwrap();

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 2048,
    max_inflight: 4,
    max_byte_per_pass: 4096,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    generation: 0x2b,
    resume_shard_off: 0,
  };
  let st = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(st.rebuilt_shard, 0);
  assert_eq!(st.bytes_rebuilt, 0);
  assert_eq!(st.rebuilt_obj, 0);
  assert_eq!(st.corrupt_or_missing, 0);
  assert!(matches!(
    drives[0].head(&orphan_key).await,
    Err(ObjErr::NotFound)
  ));
  assert_eq!(drives[0].get(&keys[0]).await.unwrap().data, shards[0]);
}
