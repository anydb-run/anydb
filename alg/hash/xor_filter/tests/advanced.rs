mod common;

use common::{fpr, make_hash_li};
use xor_filter::{
  Bf8, Error, FastLocalBloom, FastLocalBloomRef, LocalDesc, MAX_BLOCK_N, RangeDigest, Ribbon,
  RibbonRef, Scratch, push_prefix_hash,
};

#[test]
fn fast_bloom_has_no_false_negatives() {
  for n in [0, 1, 2, 3, 7, 64, 1_000, 100_000] {
    let hash_li = make_hash_li(n, 7);
    let filter = FastLocalBloom::try_from_hashes(&hash_li).unwrap();
    for &hash in &hash_li {
      assert!(filter.contains(hash), "n={n} hash={hash}");
    }
  }
}

#[test]
fn fast_bloom_false_positive_rate_and_bits() {
  let key_li = make_hash_li(100_000, 11);
  let filter = FastLocalBloom::try_from_hashes(&key_li).unwrap();
  let probe_li = make_hash_li(100_000, 99_991);
  let (rate, _) = fpr(&|h| filter.contains(h), &key_li, &probe_li);
  assert!(rate < 0.02, "fast bloom fpr {rate}");
  let bpk = filter.bits_per_key(key_li.len());
  assert!(bpk < 10.5, "fast bloom bits/key {bpk}");
  assert_eq!(filter.as_bytes().len(), filter.desc().block_n as usize * 64);
}

#[test]
fn fast_bloom_borrowed_view_matches() {
  let hash_li = make_hash_li(10_000, 13);
  let filter = FastLocalBloom::try_from_hashes(&hash_li).unwrap();
  let borrowed =
    FastLocalBloomRef::from_parts(filter.desc().seed, filter.desc().block_n, filter.as_bytes())
      .unwrap();
  for &hash in &hash_li {
    assert!(borrowed.contains(hash));
    assert_eq!(borrowed.contains(hash), filter.contains(hash));
  }
}

#[test]
fn ribbon_has_no_false_negatives() {
  for n in [0, 1, 2, 3, 7, 64, 1_000, 20_000, 100_000] {
    let hash_li = make_hash_li(n, 17);
    let filter = Ribbon::try_from_hashes(&hash_li).unwrap();
    assert_eq!(filter.len(), hash_li.len());
    for &hash in &hash_li {
      assert!(filter.contains(hash), "n={n} hash={hash}");
    }
    if !filter.is_empty() {
      let borrowed = RibbonRef::from_parts(
        filter.seed(),
        filter.slot_n(),
        filter.bits(),
        filter.as_bytes(),
      )
      .unwrap();
      for &hash in &hash_li {
        assert!(borrowed.contains(hash));
      }
    }
  }
}

#[test]
fn ribbon_false_positive_rate_and_bits() {
  let key_li = make_hash_li(100_000, 19);
  let filter = Ribbon::try_from_hashes(&key_li).unwrap();
  let probe_li = make_hash_li(100_000, 99_977);
  let (rate, _) = fpr(&|h| filter.contains(h), &key_li, &probe_li);
  assert!(rate < 0.02, "ribbon fpr {rate}");
  assert!(
    filter.bits_per_key() < 8.5,
    "ribbon bits/key {}",
    filter.bits_per_key()
  );

  let tight = Ribbon::try_from_hashes_with_bits(&key_li, 8).unwrap();
  let (rate8, _) = fpr(&|h| tight.contains(h), &key_li, &probe_li);
  assert!(rate8 < 0.01, "ribbon 8-bit fpr {rate8}");
}

#[test]
fn ribbon_is_cheaper_than_bf8() {
  let key_li = make_hash_li(100_000, 23);
  let ribbon = Ribbon::try_from_hashes(&key_li).unwrap();
  let bf8 = Bf8::try_from_hashes(&key_li).unwrap();
  assert!(
    ribbon.bits_per_key() < bf8.bits_per_key(),
    "ribbon {} vs bf8 {}",
    ribbon.bits_per_key(),
    bf8.bits_per_key()
  );
}

fn make_key_li(n: usize) -> Vec<Vec<u8>> {
  (0..n)
    .map(|i| {
      let tenant = (i / 256) as u32;
      let row = (i % 256) as u32;
      let mut key = Vec::with_capacity(12);
      key.extend_from_slice(&tenant.to_be_bytes());
      key.extend_from_slice(&row.to_be_bytes());
      key.extend_from_slice(&(i as u32).to_be_bytes());
      key
    })
    .collect()
}

fn digest(key_li: &[Vec<u8>], max_len: u8) -> RangeDigest {
  let mut hash_li = Vec::new();
  for key in key_li {
    push_prefix_hash(key, max_len, &mut hash_li);
  }
  RangeDigest::from_prefix_hash_li(&hash_li, max_len).unwrap()
}

#[test]
fn range_digest_has_no_false_negatives() {
  let key_li = make_key_li(4_096);
  let digest = digest(&key_li, 8);
  for key in &key_li {
    assert!(digest.contains_prefix(key), "prefix of {key:?}");
    // A one-byte extension of an existing key may exist or not, but the key
    // itself must always be found as a range of length one.
    let mut hi = key.clone();
    hi.push(0);
    assert!(digest.may_have_range(key, &hi), "range at {key:?}");
  }
}

#[test]
fn range_digest_prunes_empty_prefix_ranges() {
  let key_li = make_key_li(4_096);
  let digest = digest(&key_li, 8);
  // Only tenants 0..16 exist, so 64 higher tenant prefixes are all empty.
  // Each probe is one Bloom lookup, so roughly 1% may be false positives.
  let mut pruned = 0usize;
  for tenant in 100u32..164 {
    let lo = tenant.to_be_bytes();
    let mut hi = lo.to_vec();
    hi[3] += 1;
    if !digest.may_have_range(&lo, &hi) {
      pruned += 1;
    }
  }
  assert!(pruned >= 60, "only {pruned}/64 empty ranges pruned");

  let present_lo = 0u32.to_be_bytes();
  let mut present_hi = present_lo.to_vec();
  present_hi[3] += 1;
  assert!(digest.may_have_range(&present_lo, &present_hi));

  assert!(!digest.may_have_range(b"zzzz", b"zzzzz"));
  assert!(!digest.may_have_range(b"b", b"a"));
}

#[test]
fn range_digest_checks_all_prefix_lengths() {
  let key_li = make_key_li(1_000);
  let digest = digest(&key_li, 8);
  // Randomly absent prefixes at lengths 1..=8 must be rejected often enough
  // to be useful; a single absent one must never be a false negative for a
  // stored prefix.
  for key in key_li.iter().take(64) {
    for len in 1..=key.len().min(8) {
      assert!(digest.contains_prefix(&key[..len]));
    }
  }
}

#[test]
fn test_block_rejects_out_of_range_bit() {
  let full = [0xFFu8; xor_filter::BLOCK_BYTES];
  assert!(!xor_filter::test_block(&full, &[0, 1, 2, 3, 4, 5, 6, 512]));
  assert!(!xor_filter::test_block(
    &full,
    &[0, 1, 2, 3, 4, 5, 6, u32::MAX]
  ));
  assert!(xor_filter::test_block(&full, &[0, 1, 2, 3, 4, 5, 6, 511]));
}

#[test]
fn range_digest_handles_empty_key_and_empty_digest() {
  let empty = RangeDigest::from_prefix_hash_li(&[], 8).unwrap();
  assert!(!empty.contains_prefix(b""));
  assert!(!empty.may_have_range(b"", b"\x01"));

  let mut hash_li = Vec::new();
  push_prefix_hash(b"", 8, &mut hash_li);
  let digest = RangeDigest::from_prefix_hash_li(&hash_li, 8).unwrap();
  assert!(digest.contains_prefix(b""));
  assert!(digest.may_have_range(b"", b"\x01"));
}

#[test]
fn local_desc_rejects_block_n_overflow() {
  assert_eq!(
    LocalDesc::new(0, MAX_BLOCK_N + 1, 64),
    Err(Error::InvalidLayout)
  );
}

#[test]
fn fast_bloom_and_ribbon_batch_and_empty_ribbon_ref() {
  let hash_li = make_hash_li(1_000, 101);
  let probe_li = make_hash_li(500, 202);
  let bloom = FastLocalBloom::try_from_hashes(&hash_li).unwrap();
  let bloom_ref =
    FastLocalBloomRef::from_parts(bloom.desc().seed, bloom.desc().block_n, bloom.as_bytes())
      .unwrap();
  assert_eq!(bloom_ref.as_bytes(), bloom.as_bytes());
  let mut b_out = [false; 500];
  let mut b_ref_out = [false; 500];
  bloom.contains_batch(&probe_li, &mut b_out);
  bloom_ref.contains_batch(&probe_li, &mut b_ref_out);
  assert_eq!(b_out, b_ref_out);
  let key_li_bytes: Vec<[u8; 8]> = hash_li.iter().map(|h| h.to_le_bytes()).collect();
  let fb = FastLocalBloom::from_keys(&key_li_bytes).unwrap();
  let mut fb_out = [false; 500];
  fb.contains_batch(&probe_li, &mut fb_out);
  assert_eq!(fb_out.len(), 500);
  for k in &key_li_bytes {
    assert!(fb.contains_key(k));
  }

  let empty_ribbon = RibbonRef::from_parts(0, 0, 7, &[]).unwrap();
  assert!(!empty_ribbon.contains(42));
  let mut r_empty_out = [true; 4];
  empty_ribbon.contains_batch(&[1, 2], &mut r_empty_out);
  assert_eq!(r_empty_out, [false, false, true, true]);
  assert_eq!(
    RibbonRef::from_parts(0, 0, 7, &[1]).unwrap_err(),
    Error::LengthMismatch
  );

  let mut scratch = Scratch::new();
  let key_li: Vec<[u8; 8]> = hash_li.iter().map(|h| h.to_le_bytes()).collect();
  let ribbon = Ribbon::from_keys_with(&mut scratch, &key_li, 7).unwrap();
  let mut r_out = [false; 1_000];
  let r_hashes: Vec<u64> = key_li.iter().map(|k| ihash::hash64(k)).collect();
  ribbon.contains_batch(&r_hashes, &mut r_out);
  assert!(r_out.iter().all(|&hit| hit));
}

#[test]
fn range_digest_from_sorted_keys_and_deep_prefix_pruning() {
  let key_li = make_key_li(2_048);
  let digest = RangeDigest::from_sorted_keys(&key_li, 6).unwrap();
  let view = digest.as_ref();
  for key in key_li.iter().take(128) {
    let mut hi = key.clone();
    hi.push(0);
    assert!(view.may_have_range(key, &hi));
  }
  // Empty deep range beyond max_len=6 must be pruned cleanly without false negatives.
  assert!(!view.may_have_range(b"zzzzzzzzzzza", b"zzzzzzzzzzzz"));
}

fn bloom_scalar_ref(desc: LocalDesc, data: &[u8], hash: u64) -> bool {
  let probe = desc.probe(hash);
  let at = probe.byte_off as usize;
  let Some(block) = data.get(at..at + xor_filter::BLOCK_BYTES) else {
    return false;
  };
  let (word_li, _) = block.as_chunks::<8>();
  probe.bit_li.iter().all(|&bit| {
    let word = u64::from_le_bytes(word_li[(bit >> 6) as usize]);
    (word >> (bit & 63)) & 1 == 1
  })
}

fn ribbon_scalar_ref(view: RibbonRef<'_>, hash: u64) -> bool {
  let desc = view.desc();
  if desc.slot_n == 0 {
    return false;
  }
  let probe = desc.probe(hash);
  let data = view.as_bytes();
  let bits = desc.bits as usize;
  let mut acc = 0u8;
  let mut rest = probe.coeff;
  if bits == 8 {
    while rest != 0 {
      let col = probe.start as usize + rest.trailing_zeros() as usize;
      if let Some(&b) = data.get(col) {
        acc ^= b;
      }
      rest &= rest - 1;
    }
    return acc == probe.result;
  }
  while rest != 0 {
    let col = probe.start as usize + rest.trailing_zeros() as usize;
    let at = col * bits;
    let byte = at >> 3;
    let shift = at & 7;
    if let Some(&lo) = data.get(byte) {
      let hi = data.get(byte + 1).copied().unwrap_or(0);
      acc ^= ((u16::from(lo) | (u16::from(hi) << 8)) >> shift) as u8;
    }
    rest &= rest - 1;
  }
  (acc & ((1u8 << desc.bits) - 1)) == probe.result
}

#[test]
fn fast_bloom_simd_matches_scalar_reference() {
  for n in [0, 1, 2, 3, 7, 64, 1_000, 20_003] {
    let key_li = make_hash_li(n, 307);
    let probe_li = make_hash_li(1_003, 509);
    let filter = FastLocalBloom::try_from_hashes(&key_li).unwrap();
    // Copy into an unaligned view (+1 byte offset) to verify safe unaligned loads.
    let mut unaligned = Vec::with_capacity(filter.as_bytes().len() + 1);
    unaligned.push(0xAA);
    unaligned.extend_from_slice(filter.as_bytes());
    let view =
      FastLocalBloomRef::from_parts(filter.desc().seed, filter.desc().block_n, &unaligned[1..])
        .unwrap();

    for &hash in &key_li {
      assert!(view.contains(hash));
      assert!(bloom_scalar_ref(view.desc(), view.as_bytes(), hash));
    }
    let mut batch = vec![false; probe_li.len()];
    view.contains_batch(&probe_li, &mut batch);
    for (i, &hash) in probe_li.iter().enumerate() {
      let expected = bloom_scalar_ref(view.desc(), view.as_bytes(), hash);
      assert_eq!(filter.contains(hash), expected, "n={n} i={i}");
      assert_eq!(view.contains(hash), expected, "unaligned n={n} i={i}");
      assert_eq!(batch[i], expected, "batch n={n} i={i}");
    }
  }

  // Test single-bit misses across every byte and bit position of a 64 B block.
  let mut block = [0xFFu8; xor_filter::BLOCK_BYTES];
  for bit in 0..512u32 {
    block[(bit >> 3) as usize] &= !(1u8 << (bit & 7));
    let probe = [
      bit,
      (bit + 17) & 511,
      (bit + 93) & 511,
      (bit + 181) & 511,
      (bit + 257) & 511,
      (bit + 333) & 511,
      (bit + 401) & 511,
      (bit + 499) & 511,
    ];
    assert!(!xor_filter::test_block(&block, &probe), "cleared bit={bit}");
    block[(bit >> 3) as usize] |= 1u8 << (bit & 7);
    assert!(xor_filter::test_block(&block, &probe), "restored bit={bit}");
  }
}

#[test]
fn ribbon_simd_matches_scalar_reference() {
  for bits in 1..=8u8 {
    for n in [0, 1, 2, 3, 7, 63, 64, 65, 515] {
      let key_li = make_hash_li(n, 701 + u64::from(bits));
      let probe_li = make_hash_li(1_007, 911 + u64::from(bits));
      let filter = Ribbon::try_from_hashes_with_bits(&key_li, bits).unwrap();
      let view = filter.as_ref();

      let mut hit_batch = vec![false; key_li.len()];
      view.contains_batch(&key_li, &mut hit_batch);
      for (i, &hash) in key_li.iter().enumerate() {
        assert!(view.contains(hash), "bits={bits} n={n} i={i}");
        assert!(hit_batch[i], "bits={bits} n={n} batch i={i}");
      }

      let mut probe_batch = vec![false; probe_li.len()];
      view.contains_batch(&probe_li, &mut probe_batch);
      for (i, &hash) in probe_li.iter().enumerate() {
        let expected = ribbon_scalar_ref(view, hash);
        assert_eq!(view.contains(hash), expected, "bits={bits} n={n} i={i}");
        assert_eq!(probe_batch[i], expected, "bits={bits} n={n} batch i={i}");
      }
    }
  }

  // Exact boundary window: slot_n == 64 (bits = 7 => 56 B, bits = 8 => 64 B).
  for bits in [7u8, 8u8] {
    let byte_n = (64usize * usize::from(bits)).div_ceil(8);
    let data: Vec<u8> = (0..byte_n).map(|i| (i as u8).wrapping_mul(37)).collect();
    let view = RibbonRef::from_parts(0x1234, 64, bits, &data).unwrap();
    let probe_li = make_hash_li(500, 1_301);
    for &hash in &probe_li {
      assert_eq!(
        view.contains(hash),
        ribbon_scalar_ref(view, hash),
        "boundary bits={bits}"
      );
    }
  }
}

#[test]
fn fast_local_bloom_builder_matches_from_hashes() {
  use xor_filter::{DEFAULT_BITS_PER_KEY, FastLocalBloomBuilder};

  // Empty builder finishes to `None`.
  let empty = FastLocalBloomBuilder::with_key_count(16).unwrap();
  assert_eq!(empty.key_cnt(), 0);
  assert!(empty.finish().is_none());

  let key_li = make_hash_li(2_500, 2_026);
  let probe_li = make_hash_li(2_000, 9_999);
  assert_eq!(
    FastLocalBloomBuilder::byte_len_for_keys(2_500, DEFAULT_BITS_PER_KEY),
    Some(
      FastLocalBloom::from_hashes(&key_li)
        .unwrap()
        .as_bytes()
        .len()
    )
  );

  let expected = FastLocalBloom::from_hashes(&key_li).unwrap();
  let mut builder = FastLocalBloomBuilder::with_key_count(key_li.len()).unwrap();
  for &hash in &key_li {
    builder.push_hash(hash);
  }
  assert_eq!(builder.key_cnt(), key_li.len());
  let built = builder.finish().unwrap();
  assert_eq!(built.desc(), expected.desc());
  assert_eq!(built.as_bytes(), expected.as_bytes());

  let mut built_out = vec![false; probe_li.len()];
  let mut exp_out = vec![false; probe_li.len()];
  built.contains_batch(&probe_li, &mut built_out);
  expected.contains_batch(&probe_li, &mut exp_out);
  assert_eq!(built_out, exp_out);
  let view =
    FastLocalBloomRef::from_parts(built.desc().seed, built.desc().block_n, built.as_bytes())
      .unwrap();
  for &hash in &key_li {
    assert!(view.contains(hash));
  }
}

#[test]
fn fast_local_bloom_and_ribbon_from_parts_round_trip() {
  use xor_filter::Error;
  let key_li = make_hash_li(512, 7_777);
  let probe_li = make_hash_li(512, 8_888);

  let bloom = FastLocalBloom::from_hashes(&key_li).unwrap();
  let bdesc = bloom.desc();
  let rebuilt_bloom =
    FastLocalBloom::from_parts(bdesc.seed, bdesc.block_n, bloom.as_bytes().into()).unwrap();
  for &h in &key_li {
    assert!(rebuilt_bloom.contains(h));
  }
  let mut a = vec![false; probe_li.len()];
  let mut b = vec![false; probe_li.len()];
  bloom.contains_batch(&probe_li, &mut a);
  rebuilt_bloom.contains_batch(&probe_li, &mut b);
  assert_eq!(a, b);
  assert!(matches!(
    FastLocalBloom::from_parts(bdesc.seed, 0, vec![].into()),
    Err(Error::InvalidLayout)
  ));
  assert!(matches!(
    FastLocalBloom::from_parts(bdesc.seed, bdesc.block_n, vec![0u8; 7].into()),
    Err(Error::InvalidLayout)
  ));

  let ribbon = Ribbon::from_hashes(&key_li).unwrap();
  let rdesc = ribbon.desc();
  let rebuilt_ribbon = Ribbon::from_parts(
    rdesc.seed,
    rdesc.slot_n,
    rdesc.bits,
    ribbon.as_bytes().into(),
  )
  .unwrap();
  for &h in &key_li {
    assert!(rebuilt_ribbon.contains(h));
  }
  ribbon.contains_batch(&probe_li, &mut a);
  rebuilt_ribbon.contains_batch(&probe_li, &mut b);
  assert_eq!(a, b);
  let empty_ribbon = Ribbon::from_parts(0, 0, 7, vec![].into()).unwrap();
  assert!(!empty_ribbon.contains(42));
  assert!(matches!(
    Ribbon::from_parts(rdesc.seed, rdesc.slot_n, 0, ribbon.as_bytes().into()),
    Err(Error::InvalidLayout)
  ));
  assert!(matches!(
    Ribbon::from_parts(rdesc.seed, rdesc.slot_n, rdesc.bits, vec![0u8; 3].into()),
    Err(Error::LengthMismatch)
  ));
}

#[test]
fn streaming_fast_local_bloom_and_truncated_ref_contract() {
  use xor_filter::{BLOCK_BYTES, DEFAULT_BITS_PER_KEY, FastLocalBloomBuilder};

  let unique = make_hash_li(512, 4_242);
  let mut shuffled_dups = unique.clone();
  shuffled_dups.reverse();
  shuffled_dups.extend_from_slice(&unique[..128]);

  let via_try = FastLocalBloom::try_from_hashes(&shuffled_dups).unwrap();
  let via_try_bits =
    FastLocalBloom::try_from_hashes_with_bits(&shuffled_dups, DEFAULT_BITS_PER_KEY).unwrap();
  let via_stream = FastLocalBloom::from_hashes(&shuffled_dups).unwrap();
  let mut builder = FastLocalBloomBuilder::with_key_count(shuffled_dups.len()).unwrap();
  for &h in &shuffled_dups {
    builder.push_hash(h);
  }
  let via_builder = builder.finish().unwrap();

  assert_eq!(via_try.desc(), via_stream.desc());
  assert_eq!(via_try.as_bytes(), via_stream.as_bytes());
  assert_eq!(via_try_bits.as_bytes(), via_stream.as_bytes());
  assert_eq!(via_builder.as_bytes(), via_stream.as_bytes());

  let probe_li = make_hash_li(2_000, 88_888);
  for &h in &unique {
    assert!(via_try.contains(h));
    assert!(bloom_scalar_ref(via_try.desc(), via_try.as_bytes(), h));
  }
  let (rate, _) = fpr(&|h| via_try.contains(h), &unique, &probe_li);
  assert!(rate < 0.02, "streaming bloom fpr {rate}");

  // `from_keys` streams unsorted/duplicate byte keys without sorting or false negatives.
  let mut key_li: Vec<[u8; 8]> = unique.iter().rev().map(|h| h.to_le_bytes()).collect();
  key_li.extend_from_within(..64);
  let by_keys = FastLocalBloom::from_keys(&key_li).unwrap();
  for k in &key_li {
    assert!(by_keys.contains_key(k));
    assert!(bloom_scalar_ref(
      by_keys.desc(),
      by_keys.as_bytes(),
      ihash::hash64(k)
    ));
  }

  // Truncated slices must never enter `FastLocalBloomRef` as a silent hit.
  let truncated = [0u8; BLOCK_BYTES - 1];
  assert_eq!(
    FastLocalBloomRef::from_parts(by_keys.desc().seed, 1, &truncated).unwrap_err(),
    Error::InvalidLayout
  );
}
