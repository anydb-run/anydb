mod common;

use common::{fpr, make_hash_li};
use xor_filter::{Bf8, Bf8Ref, Bf16, Bf16Ref, Desc, Error, Scratch};

#[test]
fn no_false_negatives() {
  for n in [0, 1, 2, 3, 5, 64, 1_000, 100_000] {
    let hash_li = make_hash_li(n, 7);
    let filter = Bf8::try_from_hashes(&hash_li).unwrap();
    assert_eq!(filter.len(), hash_li.len());
    for &hash in &hash_li {
      assert!(filter.contains(hash), "n={n} hash={hash}");
    }
  }
}

#[test]
fn bf16_false_positive_rate_is_bounded() {
  let key_li = make_hash_li(100_000, 11);
  let probe_li = make_hash_li(100_000, 99_991);
  let filter16 = Bf16::try_from_hashes(&key_li).unwrap();
  let (rate16, tested) = fpr(&|h| filter16.contains(h), &key_li, &probe_li);
  assert!(tested > 90_000);
  assert!(rate16 < 0.0001, "Bf16 false positive rate {rate16}");
}

#[test]
fn memory_is_compact() {
  let key_li = make_hash_li(100_000, 13);
  let bf8 = Bf8::try_from_hashes(&key_li).unwrap();
  let bf16 = Bf16::try_from_hashes(&key_li).unwrap();
  assert!(bf8.bits_per_key() < 9.8, "{}", bf8.bits_per_key());
  assert!(bf16.bits_per_key() < 19.3, "{}", bf16.bits_per_key());
}

#[test]
fn sorted_input_is_strict() {
  let key_li = make_hash_li(100, 17);
  let filter = Bf8::from_sorted_hashes(&key_li).unwrap();
  assert_eq!(filter.len(), key_li.len());

  let mut unsorted = key_li.clone();
  unsorted.swap(0, 1);
  assert!(matches!(
    Bf8::from_sorted_hashes(&unsorted),
    Err(Error::NotSorted)
  ));

  let mut duplicate = key_li.clone();
  duplicate.push(duplicate[0]);
  duplicate.sort_unstable();
  assert!(matches!(
    Bf8::from_sorted_hashes(&duplicate),
    Err(Error::NotSorted)
  ));
}

#[test]
fn raw_input_is_deduped() {
  let key_li = make_hash_li(100, 19);
  let mut raw = key_li.clone();
  raw.extend_from_slice(&key_li);
  let filter = Bf8::try_from_hashes(&raw).unwrap();
  assert_eq!(filter.len(), key_li.len());
  for &hash in &key_li {
    assert!(filter.contains(hash));
  }
}

#[test]
fn exposed_parts_reconstruct_borrowed_view() {
  let key_li = make_hash_li(10_000, 23);
  let filter = Bf8::try_from_hashes(&key_li).unwrap();
  let desc = filter.desc();
  assert_eq!(filter.bytes(), filter.fingerprint_li().len());

  let borrowed = Bf8Ref::from_parts(
    filter.len() as u32,
    desc.seed,
    desc.seg_len,
    desc.seg_count_len,
    filter.fingerprint_li(),
  )
  .unwrap();
  for &hash in &key_li {
    assert!(borrowed.contains(hash));
    assert!(filter.contains(hash));
  }
  assert_eq!(
    borrowed.fingerprint_li().as_ptr(),
    filter.fingerprint_li().as_ptr()
  );
}

#[test]
fn borrowed_parts_match_owned() {
  let key_li = make_hash_li(5_000, 29);
  let filter = Bf8::try_from_hashes(&key_li).unwrap();
  let desc = filter.desc();
  let borrowed = Bf8Ref::from_parts(
    filter.len() as u32,
    desc.seed,
    desc.seg_len,
    desc.seg_count_len,
    filter.fingerprint_li(),
  )
  .unwrap();
  let probe_li = make_hash_li(5_000, 31);
  for &hash in &probe_li {
    assert_eq!(filter.contains(hash), borrowed.contains(hash));
  }
}

#[test]
fn batch_matches_scalar() {
  let key_li = make_hash_li(10_000, 37);
  let filter = Bf8::try_from_hashes(&key_li).unwrap();
  let probe_li = make_hash_li(10_000, 41);
  let mut batch = vec![false; probe_li.len()];
  filter.contains_batch(&probe_li, &mut batch);
  for (i, &hash) in probe_li.iter().enumerate() {
    assert_eq!(batch[i], filter.contains(hash));
  }
  assert_eq!(filter.contains_batch_vec(&probe_li), batch);
}

#[test]
fn empty_filter() {
  let filter = Bf8::default();
  assert!(filter.is_empty());
  assert!(!filter.contains(123));
  assert_eq!(filter.bytes(), 0);
  assert_eq!(Desc::default().fingerprint_len(), 0);
  assert!(!Bf8Ref::from_parts(0, 0, 0, 0, &[]).unwrap().contains(123));
}

#[test]
fn invalid_descriptors_are_rejected() {
  assert_eq!(Desc::new(0, 8, 0), Err(Error::InvalidLayout));
  assert_eq!(Desc::new(0, 3, 6), Err(Error::InvalidLayout));
  assert_eq!(Desc::new(0, 8, 12), Err(Error::InvalidLayout));
  // 2 * seg_len overflows the 32-bit span.
  assert_eq!(Desc::new(0, 1 << 30, 3 << 30), Err(Error::InvalidLayout));
  assert_eq!(Desc::new(0, 1 << 21, 1 << 21), Err(Error::InvalidLayout));
  #[cfg(target_pointer_width = "64")]
  assert_eq!(Desc::for_size(u32::MAX as usize + 1), Err(Error::TooLarge));
}

#[test]
fn key_api_uses_ihash() {
  let key_li: [&[u8]; 4] = [b"alpha", b"beta", b"gamma", b"delta"];
  let filter = Bf8::from_keys(&key_li).unwrap();
  for key in key_li {
    assert!(filter.contains_key(key));
  }
  assert!(!filter.contains_key(b"epsilon"));

  let probe_li: [&[u8]; 5] = [b"alpha", b"beta", b"gamma", b"delta", b"epsilon"];
  let present: Vec<bool> = probe_li
    .iter()
    .map(|key| filter.contains(ihash::hash64(key)))
    .collect();
  assert_eq!(present, [true, true, true, true, false]);

  let duplicate: [&[u8]; 2] = [b"alpha", b"alpha"];
  assert_eq!(Bf8::from_keys(&duplicate).unwrap().len(), 1);
}

#[test]
fn probe_matches_contiguous_query() {
  let key_li = make_hash_li(10_000, 29);
  let filter = Bf8::try_from_hashes(&key_li).unwrap();
  let desc = filter.desc();
  let seg_len = desc.seg_len as usize;
  assert_eq!(desc.fingerprint_len(), filter.fingerprint_li().len());

  for &hash in key_li.iter().take(1_000) {
    let probe = desc.probe::<u8>(hash);
    let [i0, i1, i2] = probe.index_li.map(|index| index as usize);
    let base = i0 & !(seg_len - 1);
    for index in [i0, i1, i2] {
      assert!((base..base + 3 * seg_len).contains(&index));
    }
    let got =
      filter.fingerprint_li()[i0] ^ filter.fingerprint_li()[i1] ^ filter.fingerprint_li()[i2];
    assert_eq!(got, probe.fingerprint);
  }
}

#[test]
fn scratch_is_reused() {
  let key_li = make_hash_li(10_000, 37);
  let mut scratch = Scratch::new();
  let first = Bf8::from_sorted_hashes_with(&mut scratch, &key_li).unwrap();
  let reserved = scratch.bytes();
  assert!(reserved > 0);

  let second = Bf8::from_sorted_hashes_with(&mut scratch, &key_li).unwrap();
  assert_eq!(first.fingerprint_li(), second.fingerprint_li());
  assert!(scratch.bytes() >= reserved);

  let raw = Bf8::try_from_hashes_with(&mut scratch, &key_li).unwrap();
  assert_eq!(raw.len(), key_li.len());
  assert_eq!(raw.fingerprint_li(), first.fingerprint_li());
  assert!(scratch.bytes() >= reserved);

  let byte_key_li: Vec<[u8; 8]> = key_li.iter().map(|hash| hash.to_le_bytes()).collect();
  let from_keys = Bf8::from_keys_with(&mut scratch, &byte_key_li).unwrap();
  assert_eq!(from_keys.len(), key_li.len());
  assert_ne!(from_keys.fingerprint_li(), first.fingerprint_li());
}

#[test]
fn scratch_reuse_across_sizes() {
  let big = make_hash_li(40_000, 43);
  let small = make_hash_li(5, 47);
  let big_ref = Bf8::from_sorted_hashes(&big).unwrap();
  let small_ref = Bf8::from_sorted_hashes(&small).unwrap();

  // Start below the big layout so the scratch grows, then shrinks and grows
  // again through the warm-buffer path.
  let mut scratch = Scratch::with_capacity(1_024);
  let got_big = Bf8::from_sorted_hashes_with(&mut scratch, &big).unwrap();
  assert_eq!(got_big.fingerprint_li(), big_ref.fingerprint_li());

  let got_small = Bf8::from_sorted_hashes_with(&mut scratch, &small).unwrap();
  assert_eq!(got_small.fingerprint_li(), small_ref.fingerprint_li());

  let got_empty = Bf8::from_sorted_hashes_with(&mut scratch, &[]).unwrap();
  assert!(got_empty.is_empty());
  assert_eq!(got_empty.fingerprint_li(), []);

  let again = Bf8::from_sorted_hashes_with(&mut scratch, &big).unwrap();
  assert_eq!(again.fingerprint_li(), big_ref.fingerprint_li());
  for &hash in &big {
    assert!(again.contains(hash));
  }
  for &hash in &small {
    assert!(got_small.contains(hash));
  }
}

#[test]
fn probe_handles_degenerate_descriptors() {
  let empty = Desc::default();
  assert_eq!(empty.fingerprint_len(), 0);
  let probe = empty.probe::<u8>(123);
  assert_eq!(probe.index_li, [0, 0, 0]);

  // A zero `seg_len` must not panic and must keep index_li inside the reported
  // length, even though such a descriptor cannot come from `Desc::new`.
  let bad = Desc {
    seed: 0,
    seg_len: 0,
    seg_count_len: 8,
  };
  let probe = bad.probe::<u8>(123);
  assert!(
    probe
      .index_li
      .iter()
      .all(|&index| (index as usize) < bad.fingerprint_len())
  );
  assert!(!bad.validate(8));
  assert!(!empty.validate(0));
}

/// Acceptance: false positive rate and bits/key across the sizes SST
/// partitions actually use (doc/task 04: 10K, 100K, 1M).
#[test]
fn false_positive_rate_by_size() {
  for (n, bpk_max, fp_max) in [
    (10_000, 12.0, 0.008),
    (100_000, 10.5, 0.006),
    (1_000_000, 9.8, 0.005),
  ] {
    let key_li = make_hash_li(n, 41 + n as u64);
    let filter = Bf8::try_from_hashes(&key_li).unwrap();
    let bpk = filter.bits_per_key();
    assert!(bpk < bpk_max, "n={n} bits/key {bpk} > {bpk_max}");

    let probe_li = make_hash_li(n, 777 + n as u64);
    let (rate, _) = fpr(&|h| filter.contains(h), &key_li, &probe_li);
    assert!(rate < fp_max, "n={n} false positive rate {rate} > {fp_max}");
  }
}

/// Corrupted fingerprint slices must fail loudly, never degrade into
/// "absent": a truncated array cannot satisfy the descriptor's segment
/// arithmetic.
#[test]
fn corrupted_fingerprints_are_rejected() {
  let key_li = make_hash_li(1_000, 71);
  let filter = Bf8::try_from_hashes(&key_li).unwrap();
  let desc = filter.desc();
  let n = filter.len() as u32;
  let fp = filter.fingerprint_li();

  let full = Bf8Ref::from_parts(n, desc.seed, desc.seg_len, desc.seg_count_len, fp).unwrap();
  assert!(full.contains(key_li[0]));

  for cut in [1, fp.len() / 2, fp.len() - 1] {
    assert_eq!(
      Bf8Ref::from_parts(n, desc.seed, desc.seg_len, desc.seg_count_len, &fp[..cut]).unwrap_err(),
      Error::InvalidLayout,
      "truncated fingerprint_li must be rejected"
    );
  }
  // A mismatched descriptor with a consistent-looking length is also caught:
  // a non-power-of-two seg_len fails layout, a halved one fails the length check.
  assert_eq!(
    Bf8Ref::from_parts(n, desc.seed, desc.seg_len + 1, desc.seg_count_len, fp).unwrap_err(),
    Error::InvalidLayout
  );
  assert_eq!(
    Bf8Ref::from_parts(n, desc.seed, desc.seg_len / 2, desc.seg_count_len, fp).unwrap_err(),
    Error::LengthMismatch
  );
}

/// Prefix filters share the hash API: callers pass `ihash::hash64(prefix)`.
#[test]
fn prefix_hashes_build_the_same_way() {
  let prefix_li = ["user:", "order:", "cart:"];
  let hash_li: Vec<u64> = prefix_li
    .iter()
    .map(|p| ihash::hash64(p.as_bytes()))
    .collect();
  let filter = Bf8::try_from_hashes(&hash_li).unwrap();
  for &h in &hash_li {
    assert!(filter.contains(h));
  }
  assert!(!filter.contains(ihash::hash64(b"session:")));
  // Duplicate prefixes dedupe like duplicate key_li.
  assert_eq!(
    Bf8::try_from_hashes([hash_li[0], hash_li[0]])
      .unwrap()
      .len(),
    1
  );
}

#[test]
fn empty_batch_preserves_out_tail() {
  let empty = Bf8::default();
  let mut out = [true; 5];
  empty.contains_batch(&[1, 2], &mut out);
  assert_eq!(out, [false, false, true, true, true]);

  let mut key_out = [true; 4];
  let keys: [&[u8]; 1] = [b"a"];
  empty.contains_keys(&keys, &mut key_out);
  assert_eq!(key_out, [false, true, true, true]);
}

#[test]
fn from_parts_contains_keys_and_bf16_ref() {
  let key_li: [&[u8]; 6] = [b"k0", b"k1", b"k2", b"k3", b"k4", b"k5"];
  let owned = Bf16::from_keys(&key_li).unwrap();
  let desc = owned.desc();
  let rebuilt = Bf16::from_parts(
    owned.len() as u32,
    desc.seed,
    desc.seg_len,
    desc.seg_count_len,
    owned.fingerprint_li().to_vec().into_boxed_slice(),
  )
  .unwrap();
  let view: Bf16Ref<'_> = rebuilt.as_ref();
  assert_eq!(view.bytes(), owned.bytes());

  let probe_li: [&[u8]; 7] = [b"k0", b"k1", b"k2", b"k3", b"k4", b"k5", b"miss"];
  let mut out_owned = [false; 7];
  let mut out_ref = [false; 7];
  rebuilt.contains_keys(&probe_li, &mut out_owned);
  view.contains_keys(&probe_li, &mut out_ref);
  assert_eq!(out_owned, out_ref);
  for &flag in &out_owned[..6] {
    assert!(flag);
  }
}

#[test]
fn zero_key_builds_reliably() {
  let hash_li = [0u64, 1, 2, 3, 4, 5, 6, 7];
  let filter = Bf8::from_sorted_hashes(&hash_li).unwrap();
  for &h in &hash_li {
    assert!(filter.contains(h));
  }
}
