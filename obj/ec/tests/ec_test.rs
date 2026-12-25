use anydb_obj_ec::{EcCodec, EcErr, EcProfile, map_range};
use anydb_spi_obj::RangeSpec;

fn make_data(len: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * 37 + 13) & 0xff) as u8).collect()
}

fn check_profile(data_cnt: u8, parity_cnt: u8, stripe_byte: u32) {
  let profile = EcProfile::new(data_cnt, parity_cnt, stripe_byte).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let total = profile.total_cnt();

  for len in [
    0_usize,
    1,
    7,
    stripe_byte as usize - 1,
    stripe_byte as usize,
    stripe_byte as usize * 3 + 19,
  ] {
    let orig = make_data(len);
    let shards = codec.encode(&orig).unwrap();
    assert_eq!(shards.len(), total);

    // Drop `parity_cnt` data shards.
    let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
    for slot in mixed.iter_mut().take(parity_cnt as usize) {
      *slot = None;
    }
    let recovered = codec.reconstruct(&mut mixed, len).unwrap();
    assert_eq!(recovered, orig);
    assert!(mixed.iter().all(Option::is_some));

    // Drop a mix of data and parity shards.
    let mut mixed2: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
    for i in 0..parity_cnt as usize {
      let drop_idx = if i % 2 == 0 { i } else { total - 1 - i };
      mixed2[drop_idx] = None;
    }
    let recovered2 = codec.reconstruct(&mut mixed2, len).unwrap();
    assert_eq!(recovered2, orig);
    for (orig_shard, got_shard) in shards.iter().zip(mixed2.iter()) {
      assert_eq!(got_shard.as_deref(), Some(orig_shard.as_slice()));
    }

    // Dropping parity_cnt + 1 shards must fail.
    if total > parity_cnt as usize + 1 && len > 0 {
      let mut too_many: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
      for slot in too_many.iter_mut().take(parity_cnt as usize + 1) {
        *slot = None;
      }
      assert!(matches!(
        codec.reconstruct(&mut too_many, len),
        Err(EcErr::TooManyMissing { .. })
      ));
    }
  }
}

#[test]
fn roundtrip_and_reconstruct_profiles() {
  check_profile(4, 2, 256);
  check_profile(8, 4, 512);
  check_profile(12, 4, 768);
}

#[test]
fn invalid_profiles_rejected() {
  for (data_cnt, parity_cnt, stripe_byte) in [
    (0, 2, 64),
    (4, 0, 64),
    (200, 60, 200),
    (4, 2, 65),
    (4, 2, 32),
  ] {
    assert!(
      matches!(
        EcProfile::new(data_cnt, parity_cnt, stripe_byte),
        Err(EcErr::InvalidProfile)
      ),
      "profile ({data_cnt}, {parity_cnt}, {stripe_byte}) must fail with InvalidProfile"
    );
  }
}

#[test]
fn range_plan_reconstructs_exact_bytes() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let orig = make_data(900);
  let shards = codec.encode(&orig).unwrap();

  for (off, len) in [(0, 1), (17, 40), (60, 140), (200, 350), (750, 150)] {
    let plan = map_range(&profile, orig.len() as u64, RangeSpec { off, len }).unwrap();
    let mut out = vec![0_u8; len as usize];
    for stripe in plan {
      for s in stripe.slice_li {
        let src = &shards[s.shard_idx][s.shard_off as usize..s.shard_off as usize + s.len];
        out[s.out_off..s.out_off + s.len].copy_from_slice(src);
      }
    }
    assert_eq!(out, orig[off as usize..(off + len as u64) as usize]);
  }
}

#[test]
fn impossible_length_is_rejected_before_repair() {
  let codec = EcCodec::new(EcProfile::new(4, 2, 256).unwrap()).unwrap();
  let mut shard_li: Vec<_> = codec
    .encode(&[7; 256])
    .unwrap()
    .into_iter()
    .map(Some)
    .collect();
  shard_li[0] = None;
  for len in [257, usize::MAX] {
    assert_eq!(
      codec.reconstruct(&mut shard_li, len),
      Err(EcErr::InvalidRange)
    );
    assert!(shard_li[0].is_none());
  }
  shard_li.fill(None);
  assert_eq!(
    codec.reconstruct(&mut shard_li, 256),
    Err(EcErr::TooManyMissing {
      missing: 6,
      max_parity: 2
    })
  );
}

#[test]
fn reconstruct_data_only_skips_absent_parity_and_unused_tail_data() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let codec = EcCodec::new(profile).unwrap();

  // Case 1: 1 data + 1 parity missing -> data recovered, parity remains None.
  let orig = make_data(900);
  let shards = codec.encode(&orig).unwrap();
  let orig_shard_1 = shards[1].clone();
  let mut mixed: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
  mixed[1] = None;
  mixed[4] = None;
  let recovered = codec.reconstruct_data_only(&mut mixed, orig.len()).unwrap();
  assert_eq!(recovered, orig);
  assert_eq!(mixed[1].as_deref(), Some(orig_shard_1.as_slice()));
  assert!(
    mixed[4].is_none(),
    "read-only recovery must not allocate parity shard"
  );

  // Case 2: short object touching only shard 0 (16 B aligned tail): drop shard 3 & shard 5.
  let short_orig = make_data(12);
  let short_shards = codec.encode(&short_orig).unwrap();
  let mut short_mixed: Vec<Option<Vec<u8>>> = short_shards.into_iter().map(Some).collect();
  short_mixed[3] = None;
  short_mixed[5] = None;
  let short_recovered = codec
    .reconstruct_data_only(&mut short_mixed, short_orig.len())
    .unwrap();
  assert_eq!(short_recovered, short_orig);
  assert!(short_mixed[3].is_none());
  assert!(short_mixed[5].is_none());
}
