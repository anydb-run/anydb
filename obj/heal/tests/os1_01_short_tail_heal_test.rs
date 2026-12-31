use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{BitrotHealer, HealCfg, HealDeduplicator, WindowHealCfg, WindowHealReq};
use anydb_spi_obj::{Checksum, DeleteCond, ObjKey, ObjStore, PutCond};
use ec_stripe::{EcCodec, EcProfile};

async fn setup_shards(
  codec: &EcCodec,
  prefix: &str,
  payload: &[u8],
) -> (Vec<Vec<u8>>, Vec<MemObjStore>, Vec<ObjKey>) {
  let shards = codec.encode(payload).unwrap();
  let drives: Vec<MemObjStore> = (0..shards.len()).map(|_| MemObjStore::new()).collect();
  let keys: Vec<ObjKey> = (0..shards.len())
    .map(|i| ObjKey::parse(&format!("{prefix}/s{i}")).unwrap())
    .collect();
  for i in 0..shards.len() {
    drives[i]
      .put(&keys[i], &shards[i], PutCond::if_absent())
      .await
      .unwrap();
  }
  (shards, drives, keys)
}

#[hio::test]
async fn os1_01_windowed_heal_repairs_multi_window_unaligned_1500b_object() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..1500).map(|i| (i * 17 % 251) as u8).collect();
  let (shards, drives, keys) = setup_shards(&codec, "os1_01/1500", &payload).await;

  let expected_shard_len = profile.shard_len(payload.len() as u64);
  assert_eq!(expected_shard_len, 384);
  assert_eq!(shards[0].len() as u64, expected_shard_len);

  // Drop 1 data shard and 1 parity shard so tail-stripe reconstruction is mandatory.
  assert!(drives[1].delete(&keys[1], DeleteCond::any()).await.unwrap());
  assert!(drives[5].delete(&keys[5], DeleteCond::any()).await.unwrap());

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 1024 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 1,
    resume_shard_off: 0,
  };

  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(stats.rebuilt_shard, 2);
  assert_eq!(stats.bytes_rebuilt, expected_shard_len * 2);
  assert_eq!(stats.windows_processed, 2);
  assert!(!stats.paused_for_budget);
  assert_eq!(req.resume_shard_off, expected_shard_len);

  for idx in [1, 5] {
    let got = drives[idx].get(&keys[idx]).await.unwrap();
    assert_eq!(got.data, shards[idx]);
    assert_eq!(got.meta.checksum, Checksum::crc32c(&shards[idx]));
  }

  let mut recovered = Vec::with_capacity(6);
  for i in 0..6 {
    recovered.push(Some(drives[i].get(&keys[i]).await.unwrap().data));
  }
  assert_eq!(
    codec
      .reconstruct_data_only(&mut recovered, payload.len())
      .unwrap(),
    payload
  );
}

#[hio::test]
async fn os1_01_windowed_heal_repairs_sub_stripe_300b_object() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..300).map(|i| (i * 31 % 241) as u8).collect();
  let (shards, drives, keys) = setup_shards(&codec, "os1_01/300", &payload).await;

  let expected_shard_len = profile.shard_len(payload.len() as u64);
  assert_eq!(expected_shard_len, 80);
  assert_eq!(shards[0].len() as u64, expected_shard_len);

  assert!(drives[0].delete(&keys[0], DeleteCond::any()).await.unwrap());
  assert!(drives[4].delete(&keys[4], DeleteCond::any()).await.unwrap());

  let healer = BitrotHealer::new(codec.clone(), HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: 1024 * 1024,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 2,
    resume_shard_off: 0,
  };

  let stats = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert_eq!(stats.rebuilt_shard, 2);
  assert_eq!(stats.bytes_rebuilt, expected_shard_len * 2);
  assert_eq!(stats.windows_processed, 1);
  assert_eq!(req.resume_shard_off, expected_shard_len);

  for idx in [0, 4] {
    let got = drives[idx].get(&keys[idx]).await.unwrap();
    assert_eq!(got.data, shards[idx]);
  }
}

#[hio::test]
async fn os1_01_windowed_heal_budget_pause_and_resume_on_2500b_object() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..2500).map(|i| (i * 13 % 251) as u8).collect();
  let (shards, drives, keys) = setup_shards(&codec, "os1_01/2500", &payload).await;

  let expected_shard_len = profile.shard_len(payload.len() as u64);
  assert_eq!(expected_shard_len, 640);

  assert!(drives[2].delete(&keys[2], DeleteCond::any()).await.unwrap());
  assert!(drives[3].delete(&keys[3], DeleteCond::any()).await.unwrap());

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let mut dedup = HealDeduplicator::new(16);
  let wcfg = WindowHealCfg {
    stripe_window_byte: 1024,
    max_inflight: 2,
    max_byte_per_pass: expected_shard_len,
  };
  let mut req = WindowHealReq {
    drive_li: &drives,
    shard_key_li: &keys,
    orig_len: payload.len() as u64,
    stored_crc32c: None,
    generation: 3,
    resume_shard_off: 0,
  };

  let s1 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(s1.paused_for_budget);
  assert_eq!(s1.rebuilt_shard, 1);
  assert_eq!(s1.bytes_rebuilt, expected_shard_len);

  let s2 = healer
    .heal_object_windowed(&mut req, wcfg, &mut dedup)
    .await
    .unwrap();
  assert!(!s2.paused_for_budget);
  assert_eq!(s2.rebuilt_shard, 1);
  assert_eq!(s2.bytes_rebuilt, expected_shard_len);
  assert_eq!(req.resume_shard_off, expected_shard_len);

  for idx in [2, 3] {
    let got = drives[idx].get(&keys[idx]).await.unwrap();
    assert_eq!(got.data, shards[idx]);
  }
}
