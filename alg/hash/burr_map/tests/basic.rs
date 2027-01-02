use burr_map::{BurrMap, BurrMapRef, Error};

fn splitmix64(state: &mut u64) -> u64 {
  *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut z = *state;
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

fn gen_pair_li(n: usize, bits: u8) -> Vec<(u64, u64)> {
  let mask = if bits >= 64 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  };
  let mut rng = 0x1234_5678_9ABC_DEF0u64 ^ u64::from(bits);
  let mut out = Vec::with_capacity(n);
  for _ in 0..n {
    let h = splitmix64(&mut rng);
    let v = splitmix64(&mut rng) & mask;
    out.push((h, v));
  }
  out
}

#[test]
fn empty_map() {
  let map = BurrMap::from_pairs(&[], 8).expect("empty build");
  assert!(map.is_empty());
  assert_eq!(map.len(), 0);
  assert_eq!(map.bits(), 8);
  assert_eq!(map.overhead_ratio(), 0.0);
  assert_eq!(map.get_hash(0), 0);
  assert_eq!(map.get_hash(42), 0);
  assert_eq!(map.get_key(b"missing"), 0);

  let mut out = [9u64; 4];
  map.get_batch(&[1, 2, 3], &mut out);
  assert_eq!(&out[..3], &[0, 0, 0]);
  assert_eq!(out[3], 9);

  let wire = map.to_bytes();
  assert_eq!(wire.len(), map.bytes());
  let decoded = BurrMap::from_bytes(&wire).expect("decode empty");
  assert!(decoded.is_empty());
  let view = BurrMapRef::from_bytes(&wire).expect("borrow empty");
  assert!(view.is_empty());
  assert_eq!(view.get_hash(123), 0);
}

#[test]
fn single_key_all_width() {
  for bits in [1u8, 7, 8, 12, 16, 24, 32, 48, 64] {
    let mask = if bits >= 64 {
      u64::MAX
    } else {
      (1u64 << bits) - 1
    };
    let val = 0xDEAD_BEEF_CAFE_BABEu64 & mask;
    let map = BurrMap::from_pairs(&[(0xABCD_1234_5678_9EF0, val)], bits).expect("single build");
    assert_eq!(map.len(), 1);
    assert!(!map.is_empty());
    assert_eq!(map.bits(), bits);
    assert_eq!(map.get_hash(0xABCD_1234_5678_9EF0), val);
    assert_eq!(map.get_hash_scalar(0xABCD_1234_5678_9EF0), val);
    let wire = map.to_bytes();
    let view = BurrMapRef::from_bytes(&wire).expect("borrow single");
    assert_eq!(view.get_hash(0xABCD_1234_5678_9EF0), val);
  }
}

#[test]
fn reject_duplicate_and_invalid_bits() {
  assert_eq!(
    BurrMap::from_pairs(&[(1, 1), (1, 2)], 8).unwrap_err(),
    Error::DuplicateKey
  );
  assert_eq!(
    BurrMap::from_pairs(&[(5, 3), (9, 4), (5, 3)], 16).unwrap_err(),
    Error::DuplicateKey
  );
  assert_eq!(
    BurrMap::from_key_vals(&[(b"dup", 1), (b"dup", 2)], 8).unwrap_err(),
    Error::DuplicateKey
  );
  assert_eq!(BurrMap::from_pairs(&[], 0).unwrap_err(), Error::InvalidBits);
  assert_eq!(
    BurrMap::from_pairs(&[(1, 1)], 65).unwrap_err(),
    Error::InvalidBits
  );
  assert_eq!(
    BurrMap::from_key_vals(&[(b"k", 1)], 0).unwrap_err(),
    Error::InvalidBits
  );
  assert_eq!(
    BurrMap::from_key_vals(&[(b"k", 1)], 255).unwrap_err(),
    Error::InvalidBits
  );
}

#[test]
fn value_masking() {
  let pair_li = [(10u64, 0xFFu64), (20, 0x105), (30, 0xFFFF_FFFF)];
  let map = BurrMap::from_pairs(&pair_li, 4).expect("masked build");
  for &(h, v) in &pair_li {
    assert_eq!(map.get_hash(h), v & 0x0F);
  }
}

#[test]
fn key_val_round_trip() {
  let pair_li: Vec<(String, u64)> = (0..1_000u64)
    .map(|i| (format!("key-{i}"), (i * 2654435761) & 0xFFFF))
    .collect();
  let map = BurrMap::from_key_vals(&pair_li, 16).expect("from_key_vals");
  assert_eq!(map.len(), pair_li.len());
  let wire = map.to_bytes();
  let view = BurrMapRef::from_bytes(&wire).expect("view");
  for (key, val) in &pair_li {
    assert_eq!(map.get_key(key.as_bytes()), *val);
    assert_eq!(view.get_key(key.as_bytes()), *val);
  }
}

#[test]
fn retrieval_100k_and_overhead() {
  let n = 100_000usize;
  for bits in [1u8, 7, 8, 12, 16, 24, 32, 48, 64] {
    let pair_li = gen_pair_li(n, bits);
    let map = BurrMap::from_pairs(&pair_li, bits).expect("build 100k");
    assert_eq!(map.len(), n);
    assert_eq!(map.bits(), bits);

    let overhead = map.overhead_ratio();
    eprintln!(
      "bits={bits:2} n={n} bytes={} overhead_ratio={overhead:.5}",
      map.bytes()
    );
    assert!(
      overhead <= 0.12,
      "bits={bits}: overhead_ratio={overhead:.5} exceeded 0.12 (bytes={})",
      map.bytes(),
    );

    let wire = map.to_bytes();
    assert_eq!(wire.len(), map.bytes());
    let decoded = BurrMap::from_bytes(&wire).expect("decode 100k");
    let view_owned = map.as_ref();

    // Verify unaligned zero-copy borrowing.
    let mut padded = Vec::with_capacity(wire.len() + 3);
    padded.push(0xAA);
    padded.extend_from_slice(&wire);
    padded.push(0xBB);
    let view = BurrMapRef::from_bytes(&padded[1..1 + wire.len()]).expect("unaligned view");

    let hash_li: Vec<u64> = pair_li.iter().map(|&(h, _)| h).collect();
    let mut out_simd = vec![0u64; n];
    let mut out_scalar = vec![0u64; n];
    let mut out_view_simd = vec![0u64; n];
    let mut out_view_scalar = vec![0u64; n];
    map.get_batch(&hash_li, &mut out_simd);
    map.get_batch_scalar(&hash_li, &mut out_scalar);
    view.get_batch(&hash_li, &mut out_view_simd);
    view.get_batch_scalar(&hash_li, &mut out_view_scalar);

    for (i, &(h, expected)) in pair_li.iter().enumerate() {
      assert_eq!(
        out_simd[i], expected,
        "bits={bits} batch simd mismatch at {i}"
      );
      assert_eq!(
        out_scalar[i], expected,
        "bits={bits} batch scalar mismatch at {i}"
      );
      assert_eq!(
        out_view_simd[i], expected,
        "bits={bits} view batch simd mismatch at {i}"
      );
      assert_eq!(
        out_view_scalar[i], expected,
        "bits={bits} view batch scalar mismatch at {i}"
      );
      if i < 256 || i % 197 == 0 {
        assert_eq!(map.get_hash(h), expected);
        assert_eq!(map.get_hash_scalar(h), expected);
        assert_eq!(decoded.get_hash(h), expected);
        assert_eq!(view_owned.get_hash(h), expected);
        assert_eq!(view.get_hash(h), expected);
      }
    }
  }
}

#[test]
fn simd_scalar_parity_absent_and_short_out() {
  let pair_li = gen_pair_li(4_096, 8);
  let map = BurrMap::from_pairs(&pair_li, 8).expect("build parity");
  let wire = map.to_bytes();
  let view = BurrMapRef::from_bytes(&wire).expect("view parity");

  let mut rng = 0xCAFE_BABE_1234_5678u64;
  let query_li: Vec<u64> = (0..515).map(|_| splitmix64(&mut rng)).collect();
  for &h in &query_li {
    let a = map.get_hash(h);
    let b = map.get_hash_scalar(h);
    let c = view.get_hash(h);
    let d = view.get_hash_scalar(h);
    assert_eq!(a, b);
    assert_eq!(a, c);
    assert_eq!(a, d);
  }
  let mut short_out = [77u64; 10];
  map.get_batch(&query_li, &mut short_out);
  for i in 0..short_out.len() {
    assert_eq!(short_out[i], map.get_hash_scalar(query_li[i]));
  }
}

#[test]
fn wire_reject_corrupted() {
  let pair_li = gen_pair_li(200, 7);
  let map = BurrMap::from_pairs(&pair_li, 7).expect("build wire test");
  let wire = map.to_bytes();

  // Truncated at every prefix length.
  for cut in 0..wire.len() {
    assert!(matches!(
      BurrMap::from_bytes(&wire[..cut]),
      Err(Error::Truncated | Error::InvalidFormat)
    ));
    assert!(matches!(
      BurrMapRef::from_bytes(&wire[..cut]),
      Err(Error::Truncated | Error::InvalidFormat)
    ));
  }

  // Bad magic.
  let mut bad = wire.clone();
  bad[0] ^= 1;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidFormat);
  assert_eq!(
    BurrMapRef::from_bytes(&bad).unwrap_err(),
    Error::InvalidFormat
  );

  // Bad version.
  let mut bad = wire.clone();
  bad[4] = 2;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidFormat);

  // Bad bits.
  let mut bad = wire.clone();
  bad[5] = 0;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidBits);
  bad[5] = 65;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidBits);

  // Bad layer_n.
  let mut bad = wire.clone();
  bad[6] = 9;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidLayout);

  // Non-zero reserved flags.
  let mut bad = wire.clone();
  bad[7] = 1;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidFormat);

  // Trailing garbage.
  let mut bad = wire.clone();
  bad.push(0);
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidFormat);
  assert_eq!(
    BurrMapRef::from_bytes(&bad).unwrap_err(),
    Error::InvalidFormat
  );

  // Empty header with non-zero layer_n or trailing byte.
  let empty = BurrMap::from_pairs(&[], 8).expect("empty").to_bytes();
  let mut bad = empty.clone();
  bad[6] = 1;
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidLayout);
  let mut bad = empty;
  bad.push(0);
  assert_eq!(BurrMap::from_bytes(&bad).unwrap_err(), Error::InvalidFormat);

  // Single-bit mutations should never panic.
  for idx in 0..wire.len() {
    let mut mutated = wire.clone();
    mutated[idx] ^= 0x80;
    let _ = BurrMap::from_bytes(&mutated);
    let _ = BurrMapRef::from_bytes(&mutated);
  }
}

#[test]
fn rejects_zero_layers_with_incomplete_fallback() {
  // Header: magic("BURR"), bits=8, layer_n=0, flags=0, len=4, fallback_n=2 (must equal len).
  let mut buf = Vec::new();
  buf.extend_from_slice(b"BURR");
  buf.push(8);
  buf.push(0);
  buf.extend_from_slice(&0_u16.to_le_bytes());
  buf.extend_from_slice(&4_u32.to_le_bytes());
  buf.extend_from_slice(&2_u32.to_le_bytes());
  buf.extend_from_slice(&[0_u8; 2 * 9]);
  assert_eq!(BurrMap::from_bytes(&buf).unwrap_err(), Error::InvalidLayout);
  assert_eq!(
    BurrMapRef::from_bytes(&buf).unwrap_err(),
    Error::InvalidLayout
  );
}
