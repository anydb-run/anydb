//! Regression tests for `DF1_23`: `key_domain`-aware filter lookups, `O(log C)` chunk
//! binary search without linear false-positive amplification, and compact section headers.

use core::error::Error;

use anydb_kv_format::{
  FILTER_HEADER_LEN, FilterKeyDomain, FilterPolicy, FormatErr, SstFilter, SstFilterBuilder,
  SstFilterRef, crc32c,
};

type TestResult = Result<(), Box<dyn Error>>;

fn mvcc_key(prefix: &str, ts: u64, logical: u32) -> Vec<u8> {
  let mut key = Vec::with_capacity(prefix.len() + 13);
  key.extend_from_slice(prefix.as_bytes());
  key.extend_from_slice(&ts.to_be_bytes());
  key.extend_from_slice(&logical.to_be_bytes());
  key.push(0x01);
  key
}

#[test]
fn df1_23_user_key_prefix_multi_chunk_zero_false_negatives() -> TestResult {
  let policies = [
    FilterPolicy::FastLocalBloom { bits_per_key: 10 },
    FilterPolicy::Bf8 {
      fallback_bits_per_key: 10,
    },
    FilterPolicy::Ribbon { result_bits: 7 },
  ];

  for policy in policies {
    let mut builder = SstFilterBuilder::new(policy)?
      .with_chunk_keys(256)
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);

    for i in 0_usize..1024 {
      let key = mvcc_key(&format!("user:{i:06}"), 1000, 0);
      builder.push_key(&key)?;
    }

    let built = builder.finish()?;
    assert_eq!(built.chunk_cnt(), 4);
    assert_eq!(built.key_domain(), FilterKeyDomain::UserKeyPrefix);

    let encoded = built.encode()?;
    assert_eq!(encoded[7], FilterKeyDomain::UserKeyPrefix as u8);

    let decoded = SstFilter::decode(&encoded)?;
    let view = SstFilterRef::decode(&encoded)?;
    assert_eq!(decoded.key_domain(), FilterKeyDomain::UserKeyPrefix);
    assert_eq!(view.key_domain(), FilterKeyDomain::UserKeyPrefix);

    // Query interior keys in every chunk using a different 13-byte MVCC trailer;
    // both owned and borrowed filters must strip the trailer per `key_domain`.
    for i in 0_usize..1024 {
      if i % 256 == 0 || i % 256 == 255 {
        continue;
      }
      let probe = mvcc_key(&format!("user:{i:06}"), 9999, 42);
      assert!(
        decoded.may_contain(&probe),
        "false negative on owned SstFilter for {policy:?} at key {i}"
      );
      assert!(
        view.may_contain(&probe),
        "false negative on borrowed SstFilterRef for {policy:?} at key {i}"
      );
    }

    // Keys outside the chunk bounds are pruned immediately by binary search.
    let before_all = mvcc_key("a:000000", 1000, 0);
    let after_all = mvcc_key("user:999999", 1000, 0);
    assert!(!decoded.may_contain(&before_all));
    assert!(!view.may_contain(&before_all));
    assert!(!decoded.may_contain(&after_all));
    assert!(!view.may_contain(&after_all));
  }
  Ok(())
}

#[test]
fn df1_23_sixteen_chunks_false_positive_rate_within_single_chunk_budget() -> TestResult {
  let mut builder = SstFilterBuilder::new(FilterPolicy::Bf8 {
    fallback_bits_per_key: 10,
  })?
  .with_chunk_keys(512)
  .with_key_domain(FilterKeyDomain::UserKeyPrefix);

  let total_keys = 16 * 512;
  for i in 0_usize..total_keys {
    let key = mvcc_key(&format!("k:{:06}:present", i * 2), 500, 0);
    builder.push_key(&key)?;
  }

  let built = builder.finish()?;
  assert_eq!(built.chunk_cnt(), 16);
  let encoded = built.encode()?;
  let decoded = SstFilter::decode(&encoded)?;
  let view = SstFilterRef::decode(&encoded)?;

  // Construct 10,000 absent MVCC keys that each fall strictly inside an interior
  // chunk's `[first_key, last_key]` bounds so every lookup probes one chunk.
  let mut fp_owned = 0_usize;
  let mut fp_ref = 0_usize;
  let mut probes = 0_usize;
  let mut idx = 1_usize;
  while probes < 10_000 {
    if idx % 512 != 0 {
      for tag in ["absent0", "absent1"] {
        if probes >= 10_000 {
          break;
        }
        let absent = mvcc_key(&format!("k:{:06}:{tag}", idx * 2), 777, 1);
        if decoded.may_contain(&absent) {
          fp_owned += 1;
        }
        if view.may_contain(&absent) {
          fp_ref += 1;
        }
        probes += 1;
      }
    }
    idx += 1;
  }

  assert_eq!(probes, 10_000);
  assert_eq!(fp_owned, fp_ref);
  assert!(
    fp_ref <= 100,
    "expected <= 1.0% single-chunk FPR across 10,000 probes, got {fp_ref}"
  );
  Ok(())
}

#[test]
fn df1_23_rejects_corrupt_key_domain_and_keeps_compact_empty_frame() -> TestResult {
  let empty = SstFilterBuilder::new(FilterPolicy::default())?
    .with_key_domain(FilterKeyDomain::UserKeyPrefix)
    .finish()?;
  let empty_raw = empty.encode()?;
  // Empty filter has 12B header + 4B CRC32C and zero chunk payload bytes.
  assert_eq!(empty_raw.len(), FILTER_HEADER_LEN + 4);
  let decoded = SstFilter::decode(&empty_raw)?;
  assert_eq!(decoded.key_domain(), FilterKeyDomain::UserKeyPrefix);

  let mut bad_domain = empty_raw;
  bad_domain[7] = 99;
  let body_end = bad_domain.len() - 4;
  let sum = crc32c(&bad_domain[..body_end]);
  bad_domain[body_end..].copy_from_slice(&sum.to_le_bytes());

  assert!(matches!(
    SstFilter::decode(&bad_domain),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilterRef::decode(&bad_domain),
    Err(FormatErr::InvalidBlock(_))
  ));
  Ok(())
}
