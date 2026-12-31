use heavy_keeper::HeavyKeeper;

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

fn build_zipf_cdf(n: usize, s: f64) -> Vec<f64> {
  let mut cdf_li = Vec::with_capacity(n);
  let mut sum = 0.0_f64;
  for i in 1..=n {
    sum += 1.0_f64 / (i as f64).powf(s);
    cdf_li.push(sum);
  }
  for v in &mut cdf_li {
    *v /= sum;
  }
  cdf_li
}

fn sample_zipf(cdf_li: &[f64], rng: &mut SplitMix64) -> usize {
  let u = (rng.next_u64() >> 11) as f64 / ((1_u64 << 53) as f64);
  cdf_li.partition_point(|&c| c < u).min(cdf_li.len() - 1)
}

#[test]
fn zipf_hot_key_detection() {
  let universe = 4_096;
  let k = 16;
  let cdf_li = build_zipf_cdf(universe, 1.2);
  let key_li: Vec<Vec<u8>> = (0..universe)
    .map(|i| format!("item:{i:04}").into_bytes())
    .collect();
  let mut rng = SplitMix64(0xCAFE_BABE_1234_5678);
  let mut tracker = HeavyKeeper::new(k, 1024, 4);

  for _ in 0..80_000 {
    let idx = sample_zipf(&cdf_li, &mut rng);
    tracker.record(&key_li[idx]);
  }

  let top_li = tracker.top_li();
  assert_eq!(top_li.len(), k);
  assert!(top_li.windows(2).all(|w| w[0].1 >= w[1].1));
  assert_eq!(tracker.min_top_count(), top_li[k - 1].1);

  let mut hit = 0usize;
  for target_key in key_li.iter().take(8) {
    let target = target_key.as_slice();
    if top_li.iter().any(|&(key, _)| key == target) {
      hit += 1;
    }
  }
  assert!(
    hit >= 7,
    "expected at least 7 of top 8 Zipf keys, got {hit}"
  );
}

#[test]
fn random_flood_keeps_constant_memory_and_evicts_cold() {
  let mut tracker = HeavyKeeper::with_k(8);
  let mem_before = tracker.memory_bytes();

  let hot_li: [&[u8]; 4] = [b"hot:a", b"hot:b", b"hot:c", b"hot:d"];
  for _ in 0..1_200 {
    for &key in &hot_li {
      tracker.record(key);
    }
  }

  let mut rng = SplitMix64(0x0123_4567_89AB_CDEF);
  let mut buf = [0u8; 16];
  for _ in 0..300_000 {
    let a = rng.next_u64();
    let b = rng.next_u64();
    buf[..8].copy_from_slice(&a.to_le_bytes());
    buf[8..].copy_from_slice(&b.to_le_bytes());
    tracker.record(&buf);
  }

  assert_eq!(tracker.memory_bytes(), mem_before);

  let top_li = tracker.top_li();
  assert_eq!(top_li.len(), 8);
  for &key in &hot_li {
    assert!(
      top_li.iter().any(|&(tracked, _)| tracked == key),
      "hot key missing after random flood: {key:?}"
    );
  }

  // Random one-off keys should not retain significant counts.
  let cold_est = tracker.estimate(b"never-seen-key-xyz");
  assert_eq!(cold_est, 0);
}

#[test]
fn boundary_inputs_never_panic() {
  let mut zero_k = HeavyKeeper::new(0, 0, 0);
  assert_eq!(zero_k.min_top_count(), 0);
  assert!(zero_k.top_li().is_empty());
  assert!(zero_k.record(b"") >= 1);
  assert!(zero_k.record(b"") >= 2);
  assert!(zero_k.estimate(b"") >= 2);
  zero_k.decay_all();
  zero_k.clear();

  let mut tiny = HeavyKeeper::new(2, 1, 1);
  assert_eq!(tiny.record(b""), 1);
  assert_eq!(tiny.record(b""), 2);
  assert_eq!(tiny.record(b""), 3);
  assert_eq!(tiny.top_li(), vec![(&b""[..], 3)]);
  assert_eq!(tiny.min_top_count(), 0);

  let mut odd = HeavyKeeper::new(3, 3, 2);
  for _ in 0..10 {
    odd.record(b"dup");
  }
  assert_eq!(odd.estimate(b"dup"), 10);

  // Oversized width/depth must clamp cleanly without overflow panic.
  let clamped = HeavyKeeper::new(4, usize::MAX, usize::MAX);
  assert!(clamped.memory_bytes() > 0);
}

#[test]
fn decay_all_matches_scalar_reference() {
  for width in [1, 4, 8, 13, 64] {
    let mut simd_hk = HeavyKeeper::new(8, width, 3);
    let mut scalar_hk = HeavyKeeper::new(8, width, 3);

    for i in 0..120u64 {
      let reps = (i % 7) + 1;
      let key = format!("k:{i}");
      for _ in 0..reps {
        simd_hk.record(key.as_bytes());
        scalar_hk.record(key.as_bytes());
      }
    }
    simd_hk.record(b"solo");
    scalar_hk.record(b"solo");

    for _ in 0..4 {
      simd_hk.decay_all();
      scalar_hk.decay_all_scalar();
      assert_eq!(simd_hk.top_li(), scalar_hk.top_li());
      for i in 0..120u64 {
        let key = format!("k:{i}");
        assert_eq!(
          simd_hk.estimate(key.as_bytes()),
          scalar_hk.estimate(key.as_bytes())
        );
      }
      assert_eq!(simd_hk.estimate(b"solo"), scalar_hk.estimate(b"solo"));
    }
  }
}

#[test]
fn estimate_batch_matches_single_estimate() {
  let mut tracker = HeavyKeeper::new(16, 256, 4);
  let mut hash_li = Vec::with_capacity(128);
  for i in 0..128u64 {
    let h = ihash::hash64(&i.to_le_bytes());
    hash_li.push(h);
    let reps = if i % 5 == 0 { (i % 19) + 1 } else { 1 };
    for _ in 0..reps {
      tracker.record_hash(h);
    }
  }
  hash_li.push(ihash::hash64(b"missing-key"));

  for len in [0, 1, 7, 8, 9, 25, hash_li.len()] {
    let mut out_li = vec![u32::MAX; len];
    tracker.estimate_batch(&hash_li[..len], &mut out_li);
    for (idx, &h) in hash_li[..len].iter().enumerate() {
      assert_eq!(out_li[idx], tracker.estimate_hash(h), "len={len} idx={idx}");
    }
  }

  // Shorter output buffer only fills the overlapping prefix.
  let mut short_out = vec![0xAAAA_AAAAu32; 5];
  tracker.estimate_batch(&hash_li, &mut short_out);
  for (idx, &val) in short_out.iter().enumerate() {
    assert_eq!(val, tracker.estimate_hash(hash_li[idx]));
  }

  // Shorter hash buffer leaves trailing output elements untouched.
  let mut long_out = vec![0xBBBB_BBBBu32; 12];
  tracker.estimate_batch(&hash_li[..5], &mut long_out);
  for (idx, &val) in long_out[..5].iter().enumerate() {
    assert_eq!(val, tracker.estimate_hash(hash_li[idx]));
  }
  assert!(long_out[5..].iter().all(|&v| v == 0xBBBB_BBBB));
}

#[test]
fn clear_resets_state_for_deterministic_reuse() {
  let mut tracker = HeavyKeeper::with_k(4);
  let mut rng = SplitMix64(0xABCD_EF01_2345_6789);
  let stream_li: Vec<Vec<u8>> = (0..2_000)
    .map(|_| format!("u:{}", rng.next_u64() % 64).into_bytes())
    .collect();

  for key in &stream_li {
    tracker.record(key);
  }
  let first_top_li: Vec<(Vec<u8>, u32)> = tracker
    .top_li()
    .into_iter()
    .map(|(k, c)| (k.to_vec(), c))
    .collect();
  assert!(!first_top_li.is_empty());

  tracker.clear();
  assert!(tracker.top_li().is_empty());
  assert_eq!(tracker.min_top_count(), 0);
  for key in &stream_li[..32] {
    assert_eq!(tracker.estimate(key), 0);
  }

  for key in &stream_li {
    tracker.record(key);
  }
  let second_top_li: Vec<(Vec<u8>, u32)> = tracker
    .top_li()
    .into_iter()
    .map(|(k, c)| (k.to_vec(), c))
    .collect();
  assert_eq!(first_top_li, second_top_li);
}
