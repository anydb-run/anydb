use ec_simd::{ByteRange, EcCodec, EcErr, EcProfile, EcResult, map_range};

fn make_data(len: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * 37 + 13) & 0xff) as u8).collect()
}

fn check_profile(data_cnt: u8, parity_cnt: u8, stripe_byte: u32) -> EcResult<()> {
  let profile = EcProfile::new(data_cnt, parity_cnt, stripe_byte)?;
  let codec = EcCodec::new(profile)?;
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
    let shards = codec.encode(&orig)?;
    assert_eq!(shards.len(), total);
    for shard in &shards {
      assert_eq!(shard.len() as u64, profile.shard_len(len as u64));
    }

    // Verify `encode_into_slab` matches `encode` byte-for-byte with pre-dirty buffer reuse.
    let mut slab_buf = vec![0xAA_u8; 4096];
    let (slab_cnt, slab_len) = codec.encode_into_slab(&orig, &mut slab_buf)?;
    assert_eq!(slab_cnt, total);
    assert_eq!(slab_len as u64, profile.shard_len(len as u64));
    assert_eq!(slab_buf.len(), slab_cnt * slab_len);
    for (idx, shard) in shards.iter().enumerate() {
      let start = idx * slab_len;
      assert_eq!(&slab_buf[start..start + slab_len], shard.as_slice());
    }

    // Drop `parity_cnt` data shards.
    let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
    for slot in mixed.iter_mut().take(parity_cnt as usize) {
      *slot = None;
    }
    let recovered = codec.reconstruct(&mut mixed, len)?;
    assert_eq!(recovered, orig);
    assert!(mixed.iter().all(Option::is_some));

    // Drop a mix of data and parity shards.
    let mut mixed2: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
    for i in 0..parity_cnt as usize {
      let drop_idx = if i % 2 == 0 { i } else { total - 1 - i };
      mixed2[drop_idx] = None;
    }
    let recovered2 = codec.reconstruct(&mut mixed2, len)?;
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
  Ok(())
}

#[test]
fn roundtrip_and_reconstruct_profiles() -> EcResult<()> {
  check_profile(1, 2, 128)?;
  check_profile(4, 2, 256)?;
  check_profile(8, 4, 512)?;
  check_profile(12, 4, 768)?;
  Ok(())
}

#[test]
fn encode_into_strided_slice_batches_and_rejects_short_buffers() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  let codec = EcCodec::new(profile)?;
  let part1 = make_data(512);
  let part2 = make_data(300);
  let shard1 = usize::try_from(profile.shard_len(part1.len() as u64)).unwrap_or(0);
  let shard2 = usize::try_from(profile.shard_len(part2.len() as u64)).unwrap_or(0);
  let stride = shard1 + shard2 + 8;

  // Fill with non-zero sentinel to confirm zero-tail clearing inside strided batches.
  let mut slab = vec![0xEE_u8; profile.total_cnt() * stride];
  let written1 = codec.encode_into_strided_slice(&part1, &mut slab, stride, 0)?;
  assert_eq!(written1, shard1);
  let written2 = codec.encode_into_strided_slice(&part2, &mut slab, stride, written1)?;
  assert_eq!(written2, shard2);

  let expected1 = codec.encode(&part1)?;
  let expected2 = codec.encode(&part2)?;
  for slot in 0..profile.total_cnt() {
    let base = slot * stride;
    assert_eq!(&slab[base..base + written1], expected1[slot].as_slice());
    assert_eq!(
      &slab[base + written1..base + written1 + written2],
      expected2[slot].as_slice()
    );
  }

  let mut too_small = vec![0_u8; profile.total_cnt() * shard1 - 1];
  assert_eq!(
    codec.encode_into_strided_slice(&part1, &mut too_small, shard1, 0),
    Err(EcErr::ShardLenMismatch)
  );
  Ok(())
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
    let raw_profile = EcProfile {
      data_cnt,
      parity_cnt,
      stripe_byte,
    };
    assert!(matches!(
      EcCodec::new(raw_profile),
      Err(EcErr::InvalidProfile)
    ));
    assert_eq!(
      map_range(&raw_profile, 1024, ByteRange::new(0, 16)),
      Err(EcErr::InvalidProfile)
    );
  }
}

#[test]
fn range_plan_reconstructs_exact_bytes() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  let codec = EcCodec::new(profile)?;
  let orig = make_data(900);
  let shards = codec.encode(&orig)?;

  for (off, len) in [
    (0_u64, 1_u64),
    (17, 40),
    (60, 140),
    (200, 350),
    (750, 150),
    (0, 900),
  ] {
    for range in [
      ByteRange::new(off, len),
      ByteRange::from_bounds(off, off + len)?,
    ] {
      let plan = map_range(&profile, orig.len() as u64, range)?;
      let mut out = vec![0_u8; len as usize];
      for stripe in plan {
        for s in stripe.slice_li {
          let src = &shards[s.shard_idx][s.shard_off as usize..s.shard_off as usize + s.len];
          out[s.out_off..s.out_off + s.len].copy_from_slice(src);
        }
      }
      assert_eq!(out, orig[off as usize..(off + len) as usize]);
    }
  }
  Ok(())
}

#[test]
fn invalid_ranges_and_bounds_rejected() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  assert_eq!(ByteRange::from_bounds(10, 10), Err(EcErr::InvalidRange));
  assert_eq!(ByteRange::from_bounds(11, 10), Err(EcErr::InvalidRange));

  for (obj_len, range) in [
    (0, ByteRange::new(0, 1)),
    (100, ByteRange::new(0, 0)),
    (100, ByteRange::new(100, 1)),
    (100, ByteRange::new(50, 51)),
    (100, ByteRange::new(u64::MAX, 1)),
  ] {
    assert_eq!(
      map_range(&profile, obj_len, range),
      Err(EcErr::InvalidRange)
    );
  }

  assert_eq!(
    map_range(&profile, 100, ByteRange::new(0, 10)).map(|p| p.len()),
    Ok(1)
  );
  Ok(())
}

#[test]
fn map_range_handles_u64_max_tail_and_cross_stripe_without_overflow() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  let obj_len = u64::MAX;

  for (off, len) in [(u64::MAX - 10, 10_usize), (u64::MAX - 300, 300)] {
    let plan_li = map_range(&profile, obj_len, ByteRange::new(off, len as u64))?;
    assert!(!plan_li.is_empty());

    let mut covered = 0_usize;
    let mut next_out_off = 0_usize;
    for plan in plan_li {
      for slice in plan.slice_li {
        assert!(slice.shard_idx < usize::from(profile.data_cnt));
        assert!(slice.len > 0);
        assert_eq!(slice.out_off, next_out_off);
        next_out_off += slice.len;
        covered += slice.len;
      }
    }
    assert_eq!(covered, len);
  }
  Ok(())
}

#[test]
fn impossible_length_and_shard_errors_rejected_before_repair() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  let codec = EcCodec::new(profile)?;
  let mut shard_li: Vec<_> = codec.encode(&[7; 256])?.into_iter().map(Some).collect();
  shard_li[0] = None;
  assert_eq!(
    codec.reconstruct(&mut shard_li, 257),
    Err(EcErr::ShardLenMismatch)
  );
  assert!(shard_li[0].is_none());
  assert_eq!(
    codec.reconstruct(&mut shard_li, usize::MAX),
    Err(EcErr::InvalidRange)
  );
  assert!(shard_li[0].is_none());

  let unit = profile.shard_stripe_byte();
  for bad_shard_len in [unit * 10, 32, 48] {
    let mut mismatched: Vec<Option<Vec<u8>>> = vec![Some(vec![0_u8; bad_shard_len]); 6];
    mismatched[0] = None;
    assert_eq!(
      codec.reconstruct_shards(&mut mismatched, 256),
      Err(EcErr::ShardLenMismatch)
    );
    assert!(mismatched[0].is_none());
    assert_eq!(
      codec.reconstruct(&mut mismatched, 256),
      Err(EcErr::ShardLenMismatch)
    );
    assert!(mismatched[0].is_none());
    assert_eq!(
      codec.reconstruct_data_only(&mut mismatched, 256),
      Err(EcErr::ShardLenMismatch)
    );
    assert!(mismatched[0].is_none());
  }

  let mut nonempty_zero: Vec<Option<Vec<u8>>> = vec![Some(vec![0_u8; unit]); 6];
  assert_eq!(
    codec.reconstruct(&mut nonempty_zero, 0),
    Err(EcErr::ShardLenMismatch)
  );

  let mut short_list = shard_li.clone();
  short_list.pop();
  assert_eq!(
    codec.reconstruct(&mut short_list, 256),
    Err(EcErr::ShardCountMismatch)
  );

  let mut bad_len = shard_li.clone();
  bad_len[1] = Some(vec![0; 16]);
  assert_eq!(
    codec.reconstruct(&mut bad_len, 256),
    Err(EcErr::ShardLenMismatch)
  );

  shard_li.fill(None);
  assert_eq!(
    codec.reconstruct(&mut shard_li, 256),
    Err(EcErr::TooManyMissing {
      missing: 6,
      max_parity: 2
    })
  );
  Ok(())
}

#[test]
fn reconstruct_data_only_skips_absent_parity_and_unused_tail_data() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256)?;
  let codec = EcCodec::new(profile)?;

  let orig = make_data(900);
  let shards = codec.encode(&orig)?;
  let orig_shard_1 = shards[1].clone();
  let mut mixed: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
  mixed[1] = None;
  mixed[4] = None;
  let recovered = codec.reconstruct_data_only(&mut mixed, orig.len())?;
  assert_eq!(recovered, orig);
  assert_eq!(mixed[1].as_deref(), Some(orig_shard_1.as_slice()));
  assert!(
    mixed[4].is_none(),
    "read-only recovery must not allocate parity shard"
  );

  let short_orig = make_data(12);
  let short_shards = codec.encode(&short_orig)?;
  let mut short_mixed: Vec<Option<Vec<u8>>> = short_shards.iter().cloned().map(Some).collect();
  short_mixed[3] = None;
  short_mixed[5] = None;
  let short_recovered = codec.reconstruct_data_only(&mut short_mixed, short_orig.len())?;
  assert_eq!(short_recovered, short_orig);
  assert!(short_mixed[3].is_none());
  assert!(short_mixed[5].is_none());

  let mut short_need0: Vec<Option<Vec<u8>>> = short_shards.into_iter().map(Some).collect();
  short_need0[0] = None;
  short_need0[3] = None;
  let recovered0 = codec.reconstruct_data_only(&mut short_need0, short_orig.len())?;
  assert_eq!(recovered0, short_orig);
  assert!(short_need0[0].is_some());
  assert!(short_need0[3].is_none());
  Ok(())
}

#[test]
fn short_tail_stripe_reduces_1kib_amplification_under_2x() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 256 * 1024)?;
  let codec = EcCodec::new(profile)?;
  let orig = make_data(1024);

  let shards = codec.encode(&orig)?;
  assert_eq!(shards.len(), 6);
  let total_phys: usize = shards.iter().map(Vec::len).sum();
  assert!(
    total_phys <= 2 * orig.len(),
    "expected physical shard bytes <= 2x (2048 B), got {total_phys} B"
  );
  for s in &shards {
    assert_eq!(s.len(), 256);
  }

  let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
  mixed[0] = None;
  mixed[2] = None;
  assert_eq!(codec.reconstruct(&mut mixed, orig.len())?, orig);

  let mut deg: Vec<Option<Vec<u8>>> = shards.into_iter().map(Some).collect();
  deg[1] = None;
  deg[5] = None;
  assert_eq!(codec.reconstruct_data_only(&mut deg, orig.len())?, orig);
  Ok(())
}

#[test]
fn short_tail_stripe_multi_stripe_map_range_and_reconstruct() -> EcResult<()> {
  let profile = EcProfile::new(4, 2, 4096)?;
  let codec = EcCodec::new(profile)?;
  let unit = profile.shard_stripe_byte();

  let orig = make_data(4096 + 500);
  let shards = codec.encode(&orig)?;
  for s in &shards {
    assert_eq!(s.len(), unit + 128);
  }

  for (off, len) in [(0_u64, 100_u64), (4090, 200), (4096, 500), (4400, 196)] {
    let plans = map_range(&profile, orig.len() as u64, ByteRange::new(off, len))?;
    let mut out = vec![0_u8; len as usize];
    for stripe in plans {
      for slice in stripe.slice_li {
        let src =
          &shards[slice.shard_idx][slice.shard_off as usize..slice.shard_off as usize + slice.len];
        out[slice.out_off..slice.out_off + slice.len].copy_from_slice(src);
      }
    }
    assert_eq!(out, orig[off as usize..(off + len) as usize]);
  }

  let mut mixed: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
  mixed[2] = None;
  mixed[4] = None;
  assert_eq!(codec.reconstruct(&mut mixed, orig.len())?, orig);

  let p84 = EcProfile::new(8, 4, 8192)?;
  let c84 = EcCodec::new(p84)?;
  for sz in [1_usize, 13, 100, 1025, 8192 + 77] {
    let data = make_data(sz);
    let sh = c84.encode(&data)?;
    assert!(sh[0].len() < p84.shard_stripe_byte() * 2);
    let mut rec: Vec<Option<Vec<u8>>> = sh.into_iter().map(Some).collect();
    rec[0] = None;
    rec[3] = None;
    rec[7] = None;
    rec[9] = None;
    assert_eq!(c84.reconstruct(&mut rec, sz)?, data);
  }
  Ok(())
}
