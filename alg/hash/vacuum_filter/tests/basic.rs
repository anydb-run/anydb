#[cfg(feature = "test-support")]
use vacuum_filter::ScalarProbe;
use vacuum_filter::{Error, Vf8, Vf16};

fn gen_hash_li(prefix: u64, n: usize) -> Vec<u64> {
  let mut out = Vec::with_capacity(n);
  let mut buf = [0u8; 16];
  buf[..8].copy_from_slice(&prefix.to_le_bytes());
  for idx in 0..n {
    buf[8..].copy_from_slice(&(idx as u64).to_le_bytes());
    out.push(ihash::hash64(&buf));
  }
  out
}

#[test]
fn vf8_high_load_and_fpr() {
  let item_n = 100_000usize;
  let mut f = Vf8::with_capacity(item_n);
  let insert_li = gen_hash_li(1, item_n);
  for &h in &insert_li {
    f.insert_hash(h)
      .expect("insert under capacity must succeed");
  }
  assert_eq!(f.len(), item_n);
  assert!(f.load_factor() >= 0.85, "load={}", f.load_factor());

  for &h in &insert_li {
    assert!(f.contains_hash(h), "false negative detected");
  }

  let probe_li = gen_hash_li(2, 100_000);
  let mut hit_n = 0usize;
  for &h in &probe_li {
    if f.contains_hash(h) {
      hit_n += 1;
    }
  }
  let fpr = hit_n as f64 / probe_li.len() as f64;
  assert!((0.01..0.05).contains(&fpr), "unexpected Vf8 fpr={fpr}");
}

#[test]
fn vf16_high_load_and_fpr() {
  let item_n = 100_000usize;
  let mut f = Vf16::with_capacity(item_n);
  let insert_li = gen_hash_li(11, item_n);
  for &h in &insert_li {
    f.insert_hash(h)
      .expect("insert under capacity must succeed");
  }
  assert_eq!(f.len(), item_n);
  assert!(f.load_factor() >= 0.85, "load={}", f.load_factor());

  for &h in &insert_li {
    assert!(f.contains_hash(h), "false negative detected");
  }

  let probe_li = gen_hash_li(12, 200_000);
  let mut hit_n = 0usize;
  for &h in &probe_li {
    if f.contains_hash(h) {
      hit_n += 1;
    }
  }
  let fpr = hit_n as f64 / probe_li.len() as f64;
  assert!(fpr < 0.001, "unexpected Vf16 fpr={fpr}");
}

#[test]
fn compact_mode_ninety_percent_load() {
  let item_n = 10_000usize;
  let insert_li = gen_hash_li(21, item_n);

  let mut vf8 = Vf8::with_capacity(item_n);
  for &h in &insert_li {
    vf8.insert_hash(h).expect("compact Vf8 insert must succeed");
  }
  assert!(vf8.load_factor() >= 0.90, "vf8 load={}", vf8.load_factor());
  for &h in &insert_li {
    assert!(vf8.contains_hash(h));
  }

  let mut vf16 = Vf16::with_capacity(item_n);
  for &h in &insert_li {
    vf16
      .insert_hash(h)
      .expect("compact Vf16 insert must succeed");
  }
  assert!(
    vf16.load_factor() >= 0.90,
    "vf16 load={}",
    vf16.load_factor()
  );
  for &h in &insert_li {
    assert!(vf16.contains_hash(h));
  }
}

#[test]
fn delete_and_reinsert() {
  let item_n = 5_000usize;
  let hash_li = gen_hash_li(31, item_n);
  let mut vf8 = Vf8::with_capacity(item_n);
  let mut vf16 = Vf16::with_capacity(item_n);

  for &h in &hash_li {
    vf8.insert_hash(h).expect("vf8 insert");
    vf16.insert_hash(h).expect("vf16 insert");
  }

  let half = item_n / 2;
  for &h in &hash_li[..half] {
    assert!(vf8.delete_hash(h));
    assert!(vf16.delete_hash(h));
  }
  assert_eq!(vf8.len(), item_n - half);
  assert_eq!(vf16.len(), item_n - half);

  for &h in &hash_li[half..] {
    assert!(vf8.contains_hash(h));
    assert!(vf16.contains_hash(h));
  }

  let mut miss_n = 0usize;
  for &h in &hash_li[..half] {
    if !vf16.contains_hash(h) {
      miss_n += 1;
    }
  }
  assert!(miss_n > half - 10, "vf16 delete did not clear enough items");

  for &h in &hash_li[..half] {
    vf8.insert_hash(h).expect("vf8 reinsert");
    vf16.insert_hash(h).expect("vf16 reinsert");
  }
  assert_eq!(vf8.len(), item_n);
  assert_eq!(vf16.len(), item_n);
  for &h in &hash_li {
    assert!(vf8.contains_hash(h));
    assert!(vf16.contains_hash(h));
  }
}

#[test]
fn rollback_preserves_all_prior_keys_on_full() {
  for is_vf16 in [false, true] {
    let mut kept_li = Vec::new();
    let probe_li = gen_hash_li(41, 2_000);
    if !is_vf16 {
      let mut f = Vf8::with_capacity(200);
      let mut hit_full = false;
      for &h in &probe_li {
        match f.insert_hash(h) {
          Ok(()) => kept_li.push(h),
          Err(Error::Full) => {
            hit_full = true;
            assert_eq!(f.len(), kept_li.len());
            for &prev in &kept_li {
              assert!(f.contains_hash(prev), "Vf8 rollback lost a key");
            }
            break;
          }
          Err(e) => panic!("unexpected error: {e}"),
        }
      }
      assert!(hit_full, "Vf8 should eventually hit Error::Full");
      assert!(f.load_factor() >= 0.85, "vf8 full load={}", f.load_factor());
    } else {
      let mut f = Vf16::with_capacity(200);
      let mut hit_full = false;
      for &h in &probe_li {
        match f.insert_hash(h) {
          Ok(()) => kept_li.push(h),
          Err(Error::Full) => {
            hit_full = true;
            assert_eq!(f.len(), kept_li.len());
            for &prev in &kept_li {
              assert!(f.contains_hash(prev), "Vf16 rollback lost a key");
            }
            break;
          }
          Err(e) => panic!("unexpected error: {e}"),
        }
      }
      assert!(hit_full, "Vf16 should eventually hit Error::Full");
      assert!(
        f.load_factor() >= 0.85,
        "vf16 full load={}",
        f.load_factor()
      );
    }
  }
}

#[test]
fn duplicate_insert_and_delete() {
  let mut vf8 = Vf8::with_capacity(32);
  let mut vf16 = Vf16::with_capacity(32);
  let key = b"dup-key";

  vf8.insert_key(key).expect("first vf8 insert");
  vf8.insert_key(key).expect("second vf8 insert");
  assert_eq!(vf8.len(), 2);
  assert!(vf8.delete_key(key));
  assert!(vf8.contains_key(key));
  assert!(vf8.delete_key(key));
  assert!(!vf8.contains_key(key));
  assert!(!vf8.delete_key(key));
  assert_eq!(vf8.len(), 0);

  vf16.insert_key(key).expect("first vf16 insert");
  vf16.insert_key(key).expect("second vf16 insert");
  assert_eq!(vf16.len(), 2);
  assert!(vf16.delete_key(key));
  assert!(vf16.contains_key(key));
  assert!(vf16.delete_key(key));
  assert!(!vf16.contains_key(key));
  assert!(!vf16.delete_key(key));
  assert_eq!(vf16.len(), 0);
}

#[test]
fn capacity_zero_and_one_boundaries() {
  let mut vf8_zero = Vf8::with_capacity(0);
  assert!(vf8_zero.is_empty());
  assert_eq!(vf8_zero.capacity(), 0);
  assert_eq!(vf8_zero.bytes(), 0);
  assert_eq!(vf8_zero.load_factor(), 0.0);
  assert_eq!(vf8_zero.insert_hash(42), Err(Error::Full));
  assert!(!vf8_zero.contains_hash(42));
  assert!(!vf8_zero.delete_hash(42));
  let mut out = [true; 3];
  vf8_zero.contains_batch(&[1, 2, 3], &mut out);
  assert_eq!(out, [false, false, false]);

  let mut vf16_zero = Vf16::with_capacity(0);
  assert_eq!(vf16_zero.insert_hash(42), Err(Error::Full));
  assert!(!vf16_zero.contains_hash(42));
  assert!(!vf16_zero.delete_hash(42));
  let mut out16 = [true; 2];
  vf16_zero.contains_batch(&[1, 2], &mut out16);
  assert_eq!(out16, [false, false]);

  let mut vf8_one = Vf8::with_capacity(1);
  vf8_one.insert_hash(7).expect("cap 1 vf8 insert");
  assert!(vf8_one.contains_hash(7));
  assert!(vf8_one.delete_hash(7));
  assert!(!vf8_one.contains_hash(7));

  let mut vf16_one = Vf16::with_capacity(1);
  vf16_one.insert_hash(7).expect("cap 1 vf16 insert");
  assert!(vf16_one.contains_hash(7));
  assert!(vf16_one.delete_hash(7));
  assert!(!vf16_one.contains_hash(7));
}

#[test]
fn zero_fingerprint_remapping_and_clear() {
  // hash 0 produces raw fingerprint 0 before remapping to 1.
  let mut vf8 = Vf8::with_capacity(16);
  let mut vf16 = Vf16::with_capacity(16);
  vf8.insert_hash(0).expect("vf8 hash 0");
  vf16.insert_hash(0).expect("vf16 hash 0");
  assert!(vf8.contains_hash(0));
  assert!(vf16.contains_hash(0));
  assert!(vf8.delete_hash(0));
  assert!(vf16.delete_hash(0));
  assert!(!vf8.contains_hash(0));
  assert!(!vf16.contains_hash(0));

  vf8.insert_key(b"keep").expect("vf8 insert");
  let cap8 = vf8.capacity();
  let bytes8 = vf8.bytes();
  vf8.clear();
  assert!(vf8.is_empty());
  assert_eq!(vf8.capacity(), cap8);
  assert_eq!(vf8.bytes(), bytes8);
  assert!(!vf8.contains_key(b"keep"));

  vf16.insert_key(b"keep").expect("vf16 insert");
  let cap16 = vf16.capacity();
  let bytes16 = vf16.bytes();
  vf16.clear();
  assert!(vf16.is_empty());
  assert_eq!(vf16.capacity(), cap16);
  assert_eq!(vf16.bytes(), bytes16);
  assert!(!vf16.contains_key(b"keep"));
}

#[test]
fn batch_vs_single_parity() {
  let item_n = 4_000usize;
  let insert_li = gen_hash_li(51, item_n);
  let mut probe_li = insert_li[..2_000].to_vec();
  probe_li.extend(gen_hash_li(52, 2_003)); // odd length exercises tail path

  let mut vf8 = Vf8::with_capacity(item_n);
  let mut vf16 = Vf16::with_capacity(item_n);
  for &h in &insert_li {
    vf8.insert_hash(h).expect("vf8 insert");
    vf16.insert_hash(h).expect("vf16 insert");
  }

  let mut batch8 = vec![false; probe_li.len()];
  let single8: Vec<bool> = probe_li.iter().map(|&h| vf8.contains_hash(h)).collect();
  vf8.contains_batch(&probe_li, &mut batch8);
  assert_eq!(batch8, single8);

  let mut batch16 = vec![false; probe_li.len()];
  let single16: Vec<bool> = probe_li.iter().map(|&h| vf16.contains_hash(h)).collect();
  vf16.contains_batch(&probe_li, &mut batch16);
  assert_eq!(batch16, single16);

  // Overlapping prefix semantics when `out` is shorter than `probe_li`.
  let mut short = [true; 5];
  vf8.contains_batch(&probe_li, &mut short);
  assert_eq!(&short[..], &single8[..5]);

  // Empty slice leaves output untouched.
  let mut intact = [true; 2];
  vf8.contains_batch(&[], &mut intact);
  assert_eq!(intact, [true, true]);
}

#[cfg(feature = "test-support")]
#[test]
fn batch_simd_vs_scalar_parity() {
  let item_n = 4_000usize;
  let insert_li = gen_hash_li(51, item_n);
  let mut probe_li = insert_li[..2_000].to_vec();
  probe_li.extend(gen_hash_li(52, 2_003)); // odd length exercises tail path

  let mut vf8 = Vf8::with_capacity(item_n);
  let mut vf16 = Vf16::with_capacity(item_n);
  for &h in &insert_li {
    vf8.insert_hash(h).expect("vf8 insert");
    vf16.insert_hash(h).expect("vf16 insert");
  }

  let mut simd8 = vec![false; probe_li.len()];
  let mut scalar8 = vec![false; probe_li.len()];
  vf8.contains_batch(&probe_li, &mut simd8);
  vf8.contains_batch_scalar(&probe_li, &mut scalar8);
  assert_eq!(simd8, scalar8);

  let mut simd16 = vec![false; probe_li.len()];
  let mut scalar16 = vec![false; probe_li.len()];
  vf16.contains_batch(&probe_li, &mut simd16);
  vf16.contains_batch_scalar(&probe_li, &mut scalar16);
  assert_eq!(simd16, scalar16);

  for &h in &probe_li {
    assert_eq!(vf8.contains_hash(h), vf8.contains_hash_scalar(h));
    assert_eq!(vf16.contains_hash(h), vf16.contains_hash_scalar(h));
  }

  // Overlapping prefix semantics when `out` is shorter than `probe_li`.
  let mut short = [true; 5];
  vf8.contains_batch(&probe_li, &mut short);
  assert_eq!(&short[..], &scalar8[..5]);

  // Empty slice leaves output untouched.
  let mut intact = [true; 2];
  vf8.contains_batch(&[], &mut intact);
  assert_eq!(intact, [true, true]);
}
