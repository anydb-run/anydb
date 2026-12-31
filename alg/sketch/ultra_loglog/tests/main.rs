use ultra_loglog::{
  Error, HEADER_LEN, UltraLogLog, UltraLogLogRef, merge_bytes, merge_bytes_scalar, merge_reg_scalar,
};

fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

fn spec_merge_reg(a: u8, b: u8) -> u8 {
  if a == 0 {
    return b;
  }
  if b == 0 {
    return a;
  }
  let ra = a >> 2;
  let rb = b >> 2;
  let ha = a & 3;
  let hb = b & 3;
  if ra == rb {
    (ra << 2) | (ha | hb)
  } else if ra > rb {
    match ra - rb {
      1 => (ra << 2) | ha | 2 | ((hb >> 1) & 1),
      2 => (ra << 2) | ha | 1,
      _ => a,
    }
  } else {
    match rb - ra {
      1 => (rb << 2) | hb | 2 | ((ha >> 1) & 1),
      2 => (rb << 2) | hb | 1,
      _ => b,
    }
  }
}

#[test]
fn test_exhaustive_merge_equivalence_and_algebra() {
  let mut dst_simd = vec![0u8; 256];
  let mut dst_scalar = vec![0u8; 256];
  let src: Vec<u8> = (0u8..=255).collect();

  // Check all 256 x 256 byte pairs against the exact spec, SIMD, and scalar.
  for a in 0u8..=255 {
    dst_simd.fill(a);
    dst_scalar.fill(a);
    merge_bytes(&mut dst_simd, &src);
    merge_bytes_scalar(&mut dst_scalar, &src);

    for b in 0u8..=255 {
      let expected = spec_merge_reg(a, b);
      assert_eq!(merge_reg_scalar(a, b), expected, "spec mismatch ({a}, {b})");
      assert_eq!(
        dst_scalar[b as usize], expected,
        "scalar mismatch ({a}, {b})"
      );
      assert_eq!(dst_simd[b as usize], expected, "simd mismatch ({a}, {b})");
      assert_eq!(
        merge_reg_scalar(a, b),
        merge_reg_scalar(b, a),
        "commutativity failed ({a}, {b})"
      );
    }
    assert_eq!(merge_reg_scalar(a, a), a, "idempotency failed ({a})");
  }

  // Test tail lengths covering u8x32, u8x16, and scalar fallback paths.
  for len in [0usize, 1, 7, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 99] {
    let mut seed = 0x1234_5678_9ABC_DEF0u64 ^ len as u64;
    let mut a: Vec<u8> = (0..len).map(|_| splitmix64(&mut seed) as u8).collect();
    let b: Vec<u8> = (0..len).map(|_| splitmix64(&mut seed) as u8).collect();
    let mut a_ref = a.clone();
    merge_bytes(&mut a, &b);
    merge_bytes_scalar(&mut a_ref, &b);
    assert_eq!(a, a_ref, "tail mismatch at len={len}");
  }

  // Associativity across representative valid register values including adjacent ranks.
  let sample_li: [u8; 18] = [
    0, 4, 8, 10, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 247,
  ];
  for &a in &sample_li {
    for &b in &sample_li {
      for &c in &sample_li {
        let lhs = merge_reg_scalar(merge_reg_scalar(a, b), c);
        let rhs = merge_reg_scalar(a, merge_reg_scalar(b, c));
        assert_eq!(lhs, rhs, "associativity failed ({a}, {b}, {c})");
      }
    }
  }
}

#[test]
fn test_precision_validation_and_mismatch() {
  assert_eq!(UltraLogLog::new(0), Err(Error::InvalidPrecision));
  assert_eq!(UltraLogLog::new(3), Err(Error::InvalidPrecision));
  assert_eq!(UltraLogLog::new(21), Err(Error::InvalidPrecision));

  let mut a = UltraLogLog::new(4).expect("p=4");
  let b = UltraLogLog::new(5).expect("p=5");
  assert_eq!(a.merge(&b), Err(Error::PrecisionMismatch));

  let hi = UltraLogLog::new(20).expect("p=20");
  assert_eq!(hi.len(), 1 << 20);
  assert!(hi.is_empty());
}

#[test]
fn test_serialization_roundtrip_and_rejection() {
  let mut ull = UltraLogLog::new(10).expect("p=10");
  let mut seed = 0xCAFE_BABE_DEAD_BEEFu64;
  for _ in 0..5_000 {
    ull.add_hash(splitmix64(&mut seed));
  }
  let bytes = ull.to_bytes();
  assert_eq!(bytes.len(), HEADER_LEN + 1024);

  let decoded = UltraLogLog::from_bytes(&bytes).expect("valid bytes");
  assert_eq!(decoded, ull);

  let view = UltraLogLogRef::from_bytes(&bytes).expect("valid view");
  assert_eq!(view.precision(), 10);
  assert_eq!(view.as_bytes(), ull.as_bytes());
  assert!(!view.is_empty());
  assert_eq!(view.estimate(), ull.estimate());

  // Short header
  assert_eq!(
    UltraLogLogRef::from_bytes(&bytes[..7]),
    Err(Error::InvalidBytes)
  );
  // Bad magic
  let mut bad = bytes.clone();
  bad[0] = b'X';
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Bad version
  let mut bad = bytes.clone();
  bad[3] = 2;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Out-of-range precision
  let mut bad = bytes.clone();
  bad[4] = 3;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Non-zero reserved byte
  let mut bad = bytes.clone();
  bad[5] = 1;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Wrong length
  assert_eq!(
    UltraLogLogRef::from_bytes(&bytes[..bytes.len() - 1]),
    Err(Error::InvalidBytes)
  );
  // Invalid register byte (rank 1 with non-zero history)
  let mut bad = bytes.clone();
  bad[HEADER_LEN] = 5;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Invalid register byte (rank 2 with bit 0 set)
  let mut bad = bytes.clone();
  bad[HEADER_LEN] = 9;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
  // Invalid register byte (rank > 65 - p)
  let mut bad = bytes.clone();
  bad[HEADER_LEN] = (56u8) << 2;
  assert_eq!(UltraLogLogRef::from_bytes(&bad), Err(Error::InvalidBytes));
}

#[test]
fn test_merge_union_and_batch_equivalence() {
  let mut seed = 0x5555_AAAA_1111_EEEEu64;
  let hash_a: Vec<u64> = (0..10_000).map(|_| splitmix64(&mut seed)).collect();
  let hash_b: Vec<u64> = (0..10_000).map(|_| splitmix64(&mut seed)).collect();

  let mut a = UltraLogLog::new(12).expect("p=12");
  let mut b = UltraLogLog::new(12).expect("p=12");
  let mut union = UltraLogLog::new(12).expect("p=12");

  a.add_hash_batch(&hash_a);
  b.add_hash_batch(&hash_b);
  // Insert union in single sketch via add_hash.
  for &h in hash_a.iter().chain(hash_b.iter()) {
    union.add_hash(h);
  }

  a.merge(&b).expect("merge ok");
  assert_eq!(a, union);
  assert_eq!(a.estimate(), union.estimate());

  a.clear();
  assert!(a.is_empty());
  assert_eq!(a.estimate(), 0.0);
}

#[test]
fn test_empirical_accuracy_and_rse() {
  let card_li: [usize; 8] = [0, 1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

  for (p, trials) in [(10u8, 64usize), (12u8, 32usize)] {
    let m = (1usize << p) as f64;
    let theo_rse = (0.611_893_149_697_843_7f64 / m).sqrt();

    for &n in &card_li {
      if n == 0 {
        let ull = UltraLogLog::new(p).expect("valid p");
        assert_eq!(ull.estimate(), 0.0);
        continue;
      }
      // Cap trials at highest cardinality so test suite stays fast.
      let runs = if n >= 1_000_000 { 8 } else { trials };
      let mut sum_rel = 0.0;
      let mut sum_sq_rel = 0.0;
      for t in 0..runs {
        let mut ull = UltraLogLog::new(p).expect("valid p");
        let mut seed = 0xA5A5_5A5A_0000_0001u64
          .wrapping_add((p as u64) << 48)
          .wrapping_add((n as u64) << 16)
          .wrapping_add(t as u64);
        for _ in 0..n {
          ull.add_hash(splitmix64(&mut seed));
        }
        let est = ull.estimate();
        let rel = (est - n as f64) / n as f64;
        sum_rel += rel;
        sum_sq_rel += rel * rel;
      }
      let mean_bias = sum_rel / runs as f64;
      let rse = (sum_sq_rel / runs as f64).sqrt();
      let std_err_mean = theo_rse / (runs as f64).sqrt();

      // Mean bias within statistical noise (and strictly bounded).
      assert!(
        mean_bias.abs() < (4.0 * std_err_mean).max(0.015),
        "p={p} n={n}: mean_bias={mean_bias:.5} rse={rse:.5} theo={theo_rse:.5}"
      );
      // Empirical RSE bounded cleanly relative to theoretical UltraLogLog RSE.
      assert!(
        rse < (2.0 * theo_rse).max(0.05),
        "p={p} n={n}: rse={rse:.5} exceeded bound for theo={theo_rse:.5}"
      );
    }
  }
}
