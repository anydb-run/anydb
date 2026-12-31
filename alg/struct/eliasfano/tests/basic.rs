use eliasfano::{EliasFano, EliasFanoRef, Error, estimate_bytes};

struct Rng(u64);

impl Rng {
  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn next_range(&mut self, upper: u64) -> u64 {
    self.next_u64() % upper
  }
}

fn check_full_equivalence(src: &[u64]) {
  let ef = EliasFano::from_sorted(src).expect("simd encode");
  let ef_scalar = EliasFano::from_sorted_scalar(src).expect("scalar encode");
  assert_eq!(ef, ef_scalar, "simd and scalar encodings must match");

  let raw = ef.to_bytes();
  assert_eq!(raw.len(), ef.bytes());

  // Check encode_to appends identically.
  let mut appended = vec![0xAA, 0xBB, 0xCC];
  ef.encode_to(&mut appended);
  assert_eq!(&appended[3..], raw.as_slice());

  let decoded = EliasFano::from_bytes(&raw).expect("owned decode");
  assert_eq!(decoded, ef);

  // Also test unaligned buffer slicing for zero-copy view.
  let view = EliasFanoRef::from_bytes(&appended[3..]).expect("zero-copy unaligned decode");
  assert_eq!(view.len(), src.len());
  assert_eq!(view.is_empty(), src.is_empty());
  assert_eq!(view.max_val(), src.last().copied());
  assert_eq!(ef.max_val(), src.last().copied());

  assert!(ef.iter().eq(src.iter().copied()));
  assert!(view.iter().eq(src.iter().copied()));
  assert_eq!(ef.iter().len(), src.len());
  assert_eq!(view.iter().len(), src.len());

  for (i, &expected) in src.iter().enumerate() {
    assert_eq!(ef.get(i), Some(expected));
    assert_eq!(view.get(i), Some(expected));
    assert_eq!(ef.next_geq(expected).map(|(_, v)| v), Some(expected));
    let first_idx = src.partition_point(|&v| v < expected);
    assert_eq!(ef.next_geq(expected), Some((first_idx, src[first_idx])));
    assert_eq!(view.next_geq(expected), Some((first_idx, src[first_idx])));
  }

  assert_eq!(ef.get(src.len()), None);
  assert_eq!(view.get(src.len()), None);

  // Batch lookup parity (including out-of-bounds and tail sizes).
  let mut idx_li: Vec<usize> = (0..src.len()).step_by(3).collect();
  idx_li.push(src.len());
  idx_li.push(src.len().saturating_add(99));
  if !src.is_empty() {
    idx_li.push(src.len() - 1);
  }
  let mut out_simd = vec![None; idx_li.len()];
  let mut out_scalar = vec![None; idx_li.len()];
  let mut out_view = vec![None; idx_li.len()];
  ef.get_batch(&idx_li, &mut out_simd);
  ef.get_batch_scalar(&idx_li, &mut out_scalar);
  view.get_batch(&idx_li, &mut out_view);
  assert_eq!(out_simd, out_scalar);
  assert_eq!(out_simd, out_view);
  for (&idx, &got) in idx_li.iter().zip(&out_simd) {
    assert_eq!(got, src.get(idx).copied());
  }
}

#[test]
fn edge_sequences() {
  check_full_equivalence(&[]);
  check_full_equivalence(&[0]);
  check_full_equivalence(&[42]);
  check_full_equivalence(&[u64::MAX]);
  check_full_equivalence(&[0; 1024]);
  check_full_equivalence(&[7; 300]);
  check_full_equivalence(&[u64::MAX; 512]);
  check_full_equivalence(&[0, u64::MAX]);
  check_full_equivalence(&[0, 0, u64::MAX / 2, u64::MAX - 1, u64::MAX]);
  check_full_equivalence(&[0, u64::MAX - 1, u64::MAX]);
}

#[test]
fn estimate_bytes_matches_encoded_len() {
  assert_eq!(estimate_bytes(0, 0), 32);
  let cases: &[&[u64]] = &[
    &[],
    &[0],
    &[1; 257],
    &[42; 300],
    &[u64::MAX],
    &[0, u64::MAX / 2, u64::MAX],
    &[7; 1024],
  ];
  for src in cases {
    let ef = EliasFano::from_sorted(src).expect("encode");
    let max_val = src.last().copied().unwrap_or(0);
    assert_eq!(estimate_bytes(src.len(), max_val), ef.bytes());
  }
  let offset_li: Vec<u64> = (0..16_384).map(|i| i * 4).collect();
  let ef = EliasFano::from_sorted(&offset_li).expect("encode offsets");
  assert_eq!(
    estimate_bytes(offset_li.len(), *offset_li.last().unwrap()),
    ef.bytes()
  );
}

#[test]
fn non_sorted_rejected() {
  assert_eq!(EliasFano::from_sorted(&[1, 0]), Err(Error::NotSorted));
  assert_eq!(
    EliasFano::from_sorted(&[0, 5, 5, 4, 10]),
    Err(Error::NotSorted)
  );
  assert_eq!(
    EliasFano::from_sorted_scalar(&[u64::MAX, u64::MAX - 1]),
    Err(Error::NotSorted)
  );
}

#[test]
fn sst_offsets_compression_ratio() {
  let offset_li: Vec<u64> = (0..16_384).map(|i| i * 4).collect();
  let ef = EliasFano::from_sorted(&offset_li).expect("encode offsets");
  let bpe = ef.bits_per_entry();
  assert!(
    (2.0..=5.5).contains(&bpe),
    "expected ~4.3 bits/entry for stride-4 SST offsets, got {bpe:.2}"
  );
  check_full_equivalence(&offset_li);
}

#[test]
fn random_sequences_and_next_geq() {
  let mut rng = Rng(0x9E37_79B9_7F4A_7C15);

  for case_idx in 0..8 {
    let n = 1 + rng.next_range(1200) as usize;
    let mut seq = Vec::with_capacity(n);
    let mut cur = match case_idx {
      0 => 0,
      1 => 1 << 40,
      _ => rng.next_range(100),
    };
    for _ in 0..n {
      let step = match case_idx {
        0 => rng.next_range(3),            // very dense u32
        1 => rng.next_range(1 << 20),      // wide u64
        2 => 0,                            // all equal
        3 => rng.next_range(64),           // SST-like u32
        4 => rng.next_u64() & 0xFFFF_FFFF, // huge jumps
        _ => rng.next_range(1000) + rng.next_range(2) * 100_000,
      };
      cur = cur.saturating_add(step);
      seq.push(cur);
    }
    check_full_equivalence(&seq);

    let ef = EliasFano::from_sorted(&seq).expect("encode");
    let raw = ef.to_bytes();
    let view = EliasFanoRef::from_bytes(&raw).expect("view");

    // Probe targets below min, between entries, exact hits, and above max.
    let probes = [
      0,
      1,
      seq[0].saturating_sub(1),
      seq[n - 1],
      seq[n - 1].saturating_add(1),
      u64::MAX,
    ];
    for target in probes {
      let want = {
        let idx = seq.partition_point(|&v| v < target);
        seq.get(idx).copied().map(|v| (idx, v))
      };
      assert_eq!(ef.next_geq(target), want);
      assert_eq!(view.next_geq(target), want);
    }
    for _ in 0..128 {
      let target = if seq[n - 1] == 0 {
        0
      } else {
        rng.next_u64() % seq[n - 1].saturating_add(16).max(1)
      };
      let want = {
        let idx = seq.partition_point(|&v| v < target);
        seq.get(idx).copied().map(|v| (idx, v))
      };
      assert_eq!(ef.next_geq(target), want);
      assert_eq!(view.next_geq(target), want);
    }
  }
}

#[test]
fn corrupted_wire_buffers_rejected_without_panic() {
  let seq: Vec<u64> = (0..600).map(|i| i * 17 + (i % 5)).collect();
  let ef = EliasFano::from_sorted(&seq).expect("encode");
  let raw = ef.to_bytes();

  // Empty & truncated.
  assert_eq!(EliasFano::from_bytes(&[]), Err(Error::Truncated));
  assert_eq!(
    EliasFanoRef::from_bytes(&raw[..10]).err(),
    Some(Error::Truncated)
  );
  assert_eq!(
    EliasFano::from_bytes(&raw[..raw.len() - 1]),
    Err(Error::Truncated)
  );

  // Bad magic, bad version, non-zero reserved.
  let mut bad = raw.clone();
  bad[0] ^= 0xFF;
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidFormat));
  assert_eq!(
    EliasFanoRef::from_bytes(&bad).err(),
    Some(Error::InvalidFormat)
  );

  let mut bad = raw.clone();
  bad[4] = 99;
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidFormat));

  let mut bad = raw.clone();
  bad[6] = 1;
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidFormat));

  // Trailing garbage.
  let mut trailing = raw.clone();
  trailing.push(0);
  assert_eq!(EliasFano::from_bytes(&trailing), Err(Error::InvalidLayout));
  assert_eq!(
    EliasFanoRef::from_bytes(&trailing).err(),
    Some(Error::InvalidLayout)
  );

  // Invalid low_bit (> 64).
  let mut bad = raw.clone();
  bad[5] = 65;
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidLayout));

  // Inconsistent length / upper_words / select_len.
  let mut bad = raw.clone();
  bad[8..16].copy_from_slice(&999u64.to_le_bytes());
  assert!(EliasFano::from_bytes(&bad).is_err());

  let mut bad = raw.clone();
  bad[16..24].copy_from_slice(&0u64.to_le_bytes());
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidLayout));

  let mut bad = raw.clone();
  bad[24..32].copy_from_slice(&1u64.to_le_bytes());
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidLayout));

  // Corrupted select_index entry.
  let mut bad = raw.clone();
  let last = bad.len() - 8;
  bad[last] ^= 0x01;
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidLayout));

  // Non-monotonic lower bits within identical high bucket.
  let spaced: Vec<u64> = (0..100).map(|i| (i / 2) * 32).collect();
  let spaced_ef = EliasFano::from_sorted(&spaced).expect("encode spaced");
  let mut spaced_raw = spaced_ef.to_bytes();
  // Flip lower bits of index 0 while index 1 stays 0 in the same high bucket (0).
  spaced_raw[32] = 0x0F;
  assert_eq!(
    EliasFano::from_bytes(&spaced_raw),
    Err(Error::InvalidLayout)
  );
  assert_eq!(
    EliasFanoRef::from_bytes(&spaced_raw).err(),
    Some(Error::InvalidLayout)
  );
}

#[test]
fn empty_header_invariants() {
  let empty = EliasFano::from_sorted(&[]).expect("empty");
  let raw = empty.to_bytes();
  assert_eq!(raw.len(), 32);

  let mut bad = raw.clone();
  bad[5] = 1; // non-zero low_bit with len == 0
  assert_eq!(EliasFano::from_bytes(&bad), Err(Error::InvalidLayout));

  let mut bad = raw.clone();
  bad.push(0);
  assert_eq!(
    EliasFanoRef::from_bytes(&bad).err(),
    Some(Error::InvalidLayout)
  );
}

#[test]
fn from_sorted_u32_matches_u64_and_rejects_non_sorted() {
  assert_eq!(EliasFano::from_sorted_u32(&[1, 0]), Err(Error::NotSorted));
  assert_eq!(
    EliasFano::from_sorted_u32(&[0, 5, 5, 4, 10]),
    Err(Error::NotSorted)
  );
  assert_eq!(
    EliasFano::from_sorted_u32(&[u32::MAX, u32::MAX - 1]),
    Err(Error::NotSorted)
  );

  // Exercise empty, SIMD chunk boundaries (8 / 64), flat duplicates, and wide u32 jumps.
  let mut cases: Vec<Vec<u32>> = vec![
    vec![],
    vec![0],
    vec![u32::MAX],
    vec![0; 130],
    vec![0, u32::MAX / 2, u32::MAX - 1, u32::MAX],
  ];
  for len in [7_u32, 8, 9, 63, 64, 65, 130, 513] {
    cases.push((0..len).map(|i| i * 4).collect());
    cases.push((0..len).map(|i| i.saturating_mul(8_388_607)).collect());
  }

  for src_u32 in cases {
    let src_u64: Vec<u64> = src_u32.iter().copied().map(u64::from).collect();
    let ef_u32 = EliasFano::from_sorted_u32(&src_u32).expect("from_sorted_u32");
    let ef_u64 = EliasFano::from_sorted(&src_u64).expect("from_sorted");
    let ef_scalar = EliasFano::from_sorted_scalar(&src_u64).expect("from_sorted_scalar");

    assert_eq!(ef_u32, ef_u64);
    assert_eq!(ef_u32, ef_scalar);
    assert_eq!(ef_u32.to_bytes(), ef_u64.to_bytes());
    let decoded: Vec<u64> = ef_u32.iter().collect();
    assert_eq!(decoded, src_u64);

    let idx_li: Vec<usize> = (0..=src_u32.len() + 2).step_by(3).collect();
    let mut out_u32 = vec![None; idx_li.len()];
    let mut out_scalar = vec![None; idx_li.len()];
    ef_u32.get_batch(&idx_li, &mut out_u32);
    ef_u32.get_batch_scalar(&idx_li, &mut out_scalar);
    assert_eq!(out_u32, out_scalar);
  }
}
