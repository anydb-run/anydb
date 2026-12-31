use eliasfano::EliasFano;
use ptr_mph::{Error, PtrMph, PtrMphRef};

fn make_hashes(count: usize, seed: u64) -> Vec<u64> {
  let mut out = Vec::with_capacity(count);
  let mut x = seed;
  for i in 0..count {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    out.push(x.wrapping_add(i as u64));
  }
  out
}

fn assert_bijection(mph: &PtrMph, hash_li: &[u64]) {
  let n = hash_li.len();
  assert_eq!(mph.len(), n);
  assert_eq!(mph.is_empty(), n == 0);
  if n == 0 {
    assert_eq!(mph.index_hash(0), 0);
    assert_eq!(mph.index_hash(u64::MAX), 0);
    return;
  }
  let mut seen = vec![false; n];
  for &h in hash_li {
    let idx = mph.index_hash(h);
    assert!(idx < n, "slot {idx} out of range 0..{n}");
    assert!(!seen[idx], "duplicate slot {idx} for hash {h:#x}");
    seen[idx] = true;
  }
  assert!(seen.into_iter().all(|flag| flag));
}

#[test]
fn empty_and_single() {
  let empty = PtrMph::from_hashes(&[]).expect("build empty");
  assert_bijection(&empty, &[]);
  assert_eq!(empty.bits_per_key(), 0.0);

  let raw_empty = empty.to_bytes();
  let dec_empty = PtrMph::from_bytes(&raw_empty).expect("decode empty");
  assert_eq!(dec_empty, empty);
  let view_empty = PtrMphRef::from_bytes(&raw_empty).expect("view empty");
  assert!(view_empty.is_empty());
  assert_eq!(view_empty.index_hash(42), 0);

  let single_hash = 0xDEAD_BEEF_CAFE_BABEu64;
  let single = PtrMph::from_hashes(&[single_hash]).expect("build single");
  assert_bijection(&single, &[single_hash]);

  let raw_single = single.to_bytes();
  let dec_single = PtrMph::from_bytes(&raw_single).expect("decode single");
  assert_eq!(dec_single, single);
  let view_single = PtrMphRef::from_bytes(&raw_single).expect("view single");
  assert_eq!(view_single.len(), 1);
  assert_eq!(view_single.index_hash(single_hash), 0);
  assert_eq!(view_single.index_hash(12345), 0);
}

#[test]
fn small_sets_bijection() {
  for n in 2..=64 {
    let hash_li = make_hashes(n, 0x1234_5678_9ABC_DEF1 ^ (n as u64));
    let mph = PtrMph::from_hashes(&hash_li).expect("build small set");
    assert_bijection(&mph, &hash_li);

    let seq_li: Vec<u64> = (0..n as u64).collect();
    let mph_seq = PtrMph::from_hashes(&seq_li).expect("build sequential small set");
    assert_bijection(&mph_seq, &seq_li);
  }
}

#[test]
fn from_keys_bijection() {
  let key_li: Vec<String> = (0..2_000).map(|i| format!("entry:{i}")).collect();
  let mph = PtrMph::from_keys(&key_li).expect("build from keys");
  assert_eq!(mph.len(), key_li.len());
  let mut seen = vec![false; key_li.len()];
  for key in &key_li {
    let idx = mph.index_key(key.as_bytes());
    assert!(!seen[idx]);
    seen[idx] = true;
  }
  assert!(seen.into_iter().all(|flag| flag));
}

#[test]
fn large_200k_bijection_space_and_roundtrip() {
  let n = 200_000usize;
  let hash_li = make_hashes(n, 0x517C_C1B7_2722_0A95);
  let mph = PtrMph::from_hashes(&hash_li).expect("build 200k");

  assert_bijection(&mph, &hash_li);
  let bpk = mph.bits_per_key();
  assert!(
    bpk <= 3.2,
    "expected bits_per_key <= 3.2 on 200k keys, got {bpk:.3}"
  );

  // Owned roundtrip.
  let raw = mph.to_bytes();
  assert_eq!(raw.len(), mph.bytes());
  let decoded = PtrMph::from_bytes(&raw).expect("decode 200k");
  assert_eq!(decoded, mph);

  // Unaligned zero-copy view equivalence.
  let mut padded = vec![0xA5u8; raw.len() + 3];
  padded[1..1 + raw.len()].copy_from_slice(&raw);
  let view = PtrMphRef::from_bytes(&padded[1..1 + raw.len()]).expect("unaligned view");
  assert_eq!(view.len(), n);
  for &h in hash_li.iter().step_by(37) {
    assert_eq!(view.index_hash(h), mph.index_hash(h));
  }

  // Batch and stream prefetch pipeline parity against single-key lookup across windows and remainders.
  let sample = &hash_li[..1027];
  let expected: Vec<usize> = sample.iter().map(|&h| mph.index_hash(h)).collect();

  let mut out_batch = vec![0usize; sample.len()];
  let mut out_w16 = vec![0usize; sample.len()];
  let mut out_w32 = vec![0usize; sample.len()];
  let mut out_view = vec![0usize; sample.len()];
  let mut out_view_w32 = vec![0usize; sample.len()];
  mph.index_batch(sample, &mut out_batch);
  mph.index_batch_window::<16>(sample, &mut out_w16);
  mph.index_batch_window::<32>(sample, &mut out_w32);
  view.index_batch(sample, &mut out_view);
  view.index_batch_window::<32>(sample, &mut out_view_w32);

  assert_eq!(out_batch, expected);
  assert_eq!(out_w16, expected);
  assert_eq!(out_w32, expected);
  assert_eq!(out_view, expected);
  assert_eq!(out_view_w32, expected);

  let stream_owned: Vec<usize> = mph.index_stream(sample.iter().copied()).collect();
  let stream_view: Vec<usize> = view.index_stream(sample.iter().copied()).collect();
  let stream_w16: Vec<usize> = view
    .index_stream_window::<16, _>(sample.iter().copied())
    .collect();
  assert_eq!(stream_owned, expected);
  assert_eq!(stream_view, expected);
  assert_eq!(stream_w16, expected);

  // Verify partial `.next()` followed by `.fold()` matches full `expected`.
  let mut partial = view.index_stream(sample.iter().copied());
  let mut combined = Vec::with_capacity(sample.len());
  for _ in 0..7 {
    combined.push(partial.next().expect("initial stream item"));
  }
  partial.fold((), |(), slot| combined.push(slot));
  assert_eq!(combined, expected);

  // Verify common-prefix behavior when output slice is shorter than input.
  let mut short = [0usize; 5];
  mph.index_batch(sample, &mut short);
  assert_eq!(&short[..], &expected[..5]);
}

#[test]
fn duplicate_key_rejected() {
  assert_eq!(PtrMph::from_hashes(&[7, 7]), Err(Error::DuplicateKey));
  let hash_li = [11u64, 22, 33, 44, 22, 55];
  assert_eq!(PtrMph::from_hashes(&hash_li), Err(Error::DuplicateKey));
  assert_eq!(
    PtrMph::from_keys(&["alpha", "beta", "alpha"]),
    Err(Error::DuplicateKey)
  );
}

#[test]
fn wire_validation_rejects_corrupted_and_never_panics() {
  let hash_li = make_hashes(500, 0x9E37_79B9_7F4A_7C15);
  let mph = PtrMph::from_hashes(&hash_li).expect("build 500");
  let raw = mph.to_bytes();

  // Truncated header and body.
  assert_eq!(PtrMph::from_bytes(&[]), Err(Error::Truncated));
  assert_eq!(PtrMph::from_bytes(&raw[..47]), Err(Error::Truncated));
  assert_eq!(
    PtrMph::from_bytes(&raw[..raw.len() - 1]),
    Err(Error::Truncated)
  );
  assert_eq!(
    PtrMphRef::from_bytes(&raw[..12]).unwrap_err(),
    Error::Truncated
  );

  // Bad magic, version, and reserved bytes.
  let mut bad_magic = raw.clone();
  bad_magic[0] = b'X';
  assert_eq!(PtrMph::from_bytes(&bad_magic), Err(Error::InvalidFormat));

  let mut bad_version = raw.clone();
  bad_version[4] = 2;
  assert_eq!(PtrMph::from_bytes(&bad_version), Err(Error::InvalidFormat));

  let mut bad_reserved = raw.clone();
  bad_reserved[7] = 1;
  assert_eq!(PtrMph::from_bytes(&bad_reserved), Err(Error::InvalidFormat));

  // Trailing byte rejected.
  let mut trailing = raw.clone();
  trailing.push(0);
  assert_eq!(PtrMph::from_bytes(&trailing), Err(Error::InvalidLayout));

  // Corrupt len=0 with nonzero seed.
  let mut bad_empty = PtrMph::from_hashes(&[]).expect("empty").to_bytes();
  bad_empty[32] = 1;
  assert_eq!(PtrMph::from_bytes(&bad_empty), Err(Error::InvalidLayout));

  // Corrupt len=1 with wrong slot_count.
  let mut bad_single = PtrMph::from_hashes(&[99]).expect("single").to_bytes();
  bad_single[24..32].copy_from_slice(&2u64.to_le_bytes());
  assert_eq!(PtrMph::from_bytes(&bad_single), Err(Error::InvalidLayout));

  // Craft a valid EliasFano remap whose max value exceeds len-1.
  let mut crafted = Vec::new();
  let bad_remap = EliasFano::from_sorted(&[0, 5]).expect("ef").to_bytes();
  crafted.extend_from_slice(b"PTMH");
  crafted.push(1);
  crafted.extend_from_slice(&[0, 0, 0]);
  crafted.extend_from_slice(&4u64.to_le_bytes()); // len = 4
  crafted.extend_from_slice(&2u64.to_le_bytes()); // bucket_count = 2
  crafted.extend_from_slice(&6u64.to_le_bytes()); // slot_count = 6 (overflow_cap = 2)
  crafted.extend_from_slice(&0u64.to_le_bytes()); // seed = 0
  crafted.extend_from_slice(&(bad_remap.len() as u64).to_le_bytes());
  crafted.extend_from_slice(&[1, 2]);
  crafted.extend_from_slice(&bad_remap);
  assert_eq!(PtrMph::from_bytes(&crafted), Err(Error::InvalidLayout));

  // Craft a valid header with valid remap in range and corrupted pilots: lookup stays in 0..len.
  let mut fuzzed = raw.clone();
  for byte in &mut fuzzed[48..48 + 100] {
    *byte ^= 0xFF;
  }
  let view = PtrMphRef::from_bytes(&fuzzed).expect("pilots are arbitrary bytes");
  for &h in &hash_li {
    assert!(view.index_hash(h) < hash_li.len());
  }
  assert!(view.index_hash(u64::MAX) < hash_li.len());
}
