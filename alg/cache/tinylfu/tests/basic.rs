use tinylfu::{TinyLfu, halve_nibbles_scalar, halve_nibbles_simd};

#[test]
fn one_hit_wonder_blocked_by_doorkeeper() {
  let mut filter = TinyLfu::with_params(4096, 65536, 0);

  let warm_hash = 0xdead_beef_cafe_babe;
  for _ in 0..5 {
    filter.record_hash(warm_hash);
  }

  let one_hit_n = 1024u64;
  let mut leaked_first = 0u64;
  for i in 1..=one_hit_n {
    if filter.record_hash(i) != 1 {
      leaked_first += 1;
    }
  }
  assert!(
    leaked_first <= 8,
    "too many one-hit wonders bypassed doorkeeper: {leaked_first}/{one_hit_n}"
  );

  // Clearing the Doorkeeper while halving the sketch drops one-hit wonders to zero.
  filter.reset();

  let mut survived = 0u64;
  for i in 1..=one_hit_n {
    if filter.estimate_hash(i) != 0 {
      survived += 1;
    }
  }
  assert!(
    survived <= 8,
    "too many one-hit wonders polluted sketch: {survived}/{one_hit_n}"
  );
  assert!(filter.estimate_hash(warm_hash) >= 2);
}

#[test]
fn hot_key_admitted_over_cold_victim() {
  let mut filter = TinyLfu::new(1024);

  for _ in 0..10 {
    filter.record_key(b"hot");
  }
  filter.record_key(b"cold");
  filter.record_key(b"tie_a");
  filter.record_key(b"tie_b");

  assert!(filter.admit_key(b"hot", b"cold"));
  assert!(!filter.admit_key(b"cold", b"hot"));
  assert!(!filter.admit_key(b"tie_a", b"tie_b"));
  assert!(!filter.admit_hash(0x1234, 0x5678));
}

#[test]
fn periodic_halving_reset_preserves_freshness() {
  let mut filter = TinyLfu::with_params(1024, 16384, 64);
  let old_key = 100u64;
  let new_key = 200u64;

  for _ in 0..16 {
    filter.record_hash(old_key);
  }
  assert_eq!(filter.estimate_hash(old_key), 15);

  // Drive enough unrelated traffic to trigger several automatic halving resets.
  for i in 1000..1600u64 {
    filter.record_hash(i);
  }

  // Old hot key has decayed drastically while new hot key takes over.
  assert!(filter.estimate_hash(old_key) <= 2);

  for _ in 0..12 {
    filter.record_hash(new_key);
  }
  assert!(filter.admit_hash(new_key, old_key));
}

#[test]
fn saturation_cap_at_15() {
  let mut filter = TinyLfu::with_params(256, 2048, 0);
  let key = 42u64;

  for step in 1..=100u8 {
    let est = filter.record_hash(key);
    assert!(
      est <= 15,
      "estimate exceeded 4-bit max at step {step}: {est}"
    );
  }
  assert_eq!(filter.estimate_hash(key), 15);
  assert_eq!(filter.record_hash(key), 15);

  // Disabled Doorkeeper path also saturates cleanly at 15.
  let mut no_dk = TinyLfu::with_params(256, 0, 0);
  for _ in 0..100 {
    assert!(no_dk.record_hash(key) <= 15);
  }
  assert_eq!(no_dk.estimate_hash(key), 15);
}

#[test]
fn reset_simd_vs_scalar_exact_byte_parity() {
  let len_li = [0usize, 1, 15, 31, 32, 33, 63, 64, 127, 128, 1024];
  for &len in &len_li {
    let mut simd_buf: Vec<u8> = (0..len).map(|i| (i & 0xff) as u8).collect();
    let mut scalar_buf = simd_buf.clone();

    halve_nibbles_simd(&mut simd_buf);
    halve_nibbles_scalar(&mut scalar_buf);

    assert_eq!(simd_buf, scalar_buf, "byte mismatch for length {len}");
  }

  // Explicitly verify no bit bleed across packed 4-bit nibbles.
  let mut edge = [0x00u8, 0x01, 0x0f, 0x10, 0x11, 0x80, 0x88, 0xfe, 0xff];
  let expected = [0x00u8, 0x00, 0x07, 0x00, 0x00, 0x40, 0x44, 0x77, 0x77];
  halve_nibbles_simd(&mut edge);
  assert_eq!(edge, expected);

  // Verify full TinyLfu::reset() vs reset_scalar() parity across a key sweep.
  let mut a = TinyLfu::with_params(2048, 16384, 0);
  let mut b = TinyLfu::with_params(2048, 16384, 0);
  for k in 0..500u64 {
    let repeat = (k % 20) + 1;
    for _ in 0..repeat {
      a.record_hash(k);
      b.record_hash(k);
    }
  }
  a.reset();
  b.reset_scalar();

  for k in 0..600u64 {
    assert_eq!(
      a.estimate_hash(k),
      b.estimate_hash(k),
      "reset parity mismatch at key {k}"
    );
  }
}

#[test]
fn estimate_batch_and_record_batch_parity() {
  for dk_bit_n in [0usize, 16384] {
    let hash_li: Vec<u64> = (0..103u64)
      .map(|i| if i % 5 == 0 { i / 5 } else { i % 17 })
      .collect();

    for &len in &[0usize, 1, 2, 3, 4, 5, 7, 8, 33, hash_li.len()] {
      let slice = &hash_li[..len];
      let mut seq = TinyLfu::with_params(512, dk_bit_n, 0);
      let mut bat = TinyLfu::with_params(512, dk_bit_n, 0);

      for &h in slice {
        seq.record_hash(h);
      }
      bat.record_batch(slice);

      let mut bat_out = vec![0u8; len];
      bat.estimate_batch(slice, &mut bat_out);
      for (idx, &h) in slice.iter().enumerate() {
        assert_eq!(
          bat_out[idx],
          seq.estimate_hash(h),
          "dk={dk_bit_n} len={len} idx={idx}"
        );
      }
    }

    // Exercise auto-reset crossing inside record_batch.
    let mut seq_r = TinyLfu::with_params(256, dk_bit_n, 25);
    let mut bat_r = TinyLfu::with_params(256, dk_bit_n, 25);
    for &h in &hash_li {
      seq_r.record_hash(h);
    }
    bat_r.record_batch(&hash_li);
    for k in 0..40u64 {
      assert_eq!(seq_r.estimate_hash(k), bat_r.estimate_hash(k));
    }

    // Mismatched output lengths must never panic and fill only the overlapping prefix.
    let mut short_out = [0xffu8; 3];
    bat_r.estimate_batch(&hash_li, &mut short_out);
    for i in 0..3 {
      assert_eq!(short_out[i], bat_r.estimate_hash(hash_li[i]));
    }
    let mut long_out = [0xeeu8; 10];
    bat_r.estimate_batch(&hash_li[..4], &mut long_out);
    for i in 0..4 {
      assert_eq!(long_out[i], bat_r.estimate_hash(hash_li[i]));
    }
    assert!(long_out[4..].iter().all(|&v| v == 0xee));
  }
}

#[test]
fn tiny_and_zero_param_boundaries() {
  let config_li = [
    TinyLfu::new(0),
    TinyLfu::with_params(0, 0, 0),
    TinyLfu::with_params(1, 1, 1),
    TinyLfu::with_params(3, 7, 2),
    TinyLfu::with_params(64, 0, 100),
  ];

  let batch = [1u64, 2, 3, 4, 5];
  let mut out = [0u8; 5];

  for mut filter in config_li {
    assert!(filter.memory_bytes() > 0);
    let _ = filter.record_hash(0);
    let _ = filter.record_hash(u64::MAX);
    let _ = filter.record_key(b"");
    filter.record_batch(&batch);
    filter.estimate_batch(&batch, &mut out);
    let _ = filter.admit_hash(1, 2);
    let _ = filter.admit_key(b"a", b"b");
    filter.reset();
    filter.clear();
    assert_eq!(filter.estimate_hash(1), 0);
  }
}

#[test]
fn clear_resets_fully() {
  let mut filter = TinyLfu::new(512);
  for k in 0..64u64 {
    for _ in 0..10 {
      filter.record_hash(k);
    }
  }
  assert!(filter.estimate_hash(0) > 0);

  filter.clear();
  for k in 0..64u64 {
    assert_eq!(filter.estimate_hash(k), 0);
  }
  assert_eq!(filter.record_hash(0), 1);
  assert_eq!(filter.estimate_hash(0), 1);
}
