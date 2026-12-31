//! Mathematical soundness of the static runtime filter.

use std::str::FromStr;

use anydb_base::{OwnedDatum, SqlDecimal};
use anydb_exec::{BLOB_BF8, MAX_BLOOM_KEY_CNT, RuntimeFilter};
use anydb_spi_type::SqlType;
use bigdecimal::BigDecimal;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn numeric(text: &str) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(
    BigDecimal::from_str(text).expect("decimal"),
  ))
}

#[test]
fn small_build_uses_bloom_without_false_negative() {
  let key_li: Vec<OwnedDatum> = (0..1_000_i64).map(int).collect();
  let filter = RuntimeFilter::build(&key_li, SqlType::Int8, true).expect("filter");
  assert!(filter.is_enabled());
  for value in [0_i64, 1, 500, 999] {
    assert!(filter.may_contain(&int(value), SqlType::Int8));
    assert!(filter.may_contain_datum(int(value).as_datum(), SqlType::Int8));
  }
  assert!(!filter.may_contain(&int(9_999_999), SqlType::Int8));
  assert!(!filter.may_contain_datum(int(9_999_999).as_datum(), SqlType::Int8));
}

#[test]
fn large_build_uses_binary_fuse_without_fallback() {
  let key_li: Vec<OwnedDatum> = (0..MAX_BLOOM_KEY_CNT + 5_000)
    .map(|value| int(value as i64))
    .collect();
  let filter = RuntimeFilter::build(&key_li, SqlType::Int8, true).expect("filter");
  assert!(filter.is_enabled());
  assert_eq!(filter.to_blob().expect("blob")[0], BLOB_BF8);
  assert!(filter.may_contain(&int(MAX_BLOOM_KEY_CNT as i64), SqlType::Int8));
  assert!(!filter.may_contain(&int(-9_999_999), SqlType::Int8));
}

#[test]
fn zero_sign_and_numeric_scale_are_canonical() {
  let filter =
    RuntimeFilter::build(&[OwnedDatum::Float8(-0.0)], SqlType::Float8, true).expect("filter");
  assert!(filter.may_contain(&OwnedDatum::Float8(0.0), SqlType::Float8));

  let numeric_filter =
    RuntimeFilter::build(&[numeric("1.0")], SqlType::Numeric, true).expect("filter");
  assert!(numeric_filter.may_contain(&numeric("1.00"), SqlType::Numeric));
  assert!(!numeric_filter.may_contain(&numeric("2.0"), SqlType::Numeric));
}

#[test]
fn non_binary_collation_disables_the_filter() {
  let filter =
    RuntimeFilter::build(&[OwnedDatum::Text("a".into())], SqlType::Text, false).expect("filter");
  assert!(!filter.is_enabled());
  // A disabled filter never rejects a probe: it answers "may contain".
  assert!(filter.may_contain(&OwnedDatum::Text("zzz".into()), SqlType::Text));
}

#[test]
fn null_build_disables_not_in_short_circuit() {
  let key_li = vec![int(1), OwnedDatum::Null];
  let filter = RuntimeFilter::build_with_null(&key_li, SqlType::Int8, true, true).expect("filter");
  assert!(filter.build_has_null());
  assert!(filter.forbids_anti_shortcut());
  // Even a key absent from the build must not be pruned for `NOT IN`.
  assert!(!filter.may_skip_anti(&int(2), SqlType::Int8));
}

#[test]
fn probe_blob_roundtrip_rejects_absent_key_only() {
  let key_li: Vec<OwnedDatum> = (0..100_i64).map(int).collect();
  let filter = RuntimeFilter::build(&key_li, SqlType::Int8, true).expect("filter");
  let blob = filter.to_blob().expect("blob");
  let present = anydb_exec::canonical_hash(&int(42), SqlType::Int8).expect("hash");
  let absent = anydb_exec::canonical_hash(&int(4_242), SqlType::Int8).expect("hash");
  assert_eq!(anydb_exec::probe_blob(&blob, present), Some(true));
  assert_eq!(anydb_exec::probe_blob(&blob, absent), Some(false));
}

#[test]
fn canonical_key_normalizes_integer_and_float_widths() {
  assert_eq!(
    anydb_exec::canonical_encode(&int(1), SqlType::Unknown),
    anydb_exec::canonical_encode(&OwnedDatum::Uint4(1), SqlType::Unknown)
  );
  assert_ne!(
    anydb_exec::canonical_encode(&int(-1), SqlType::Unknown),
    anydb_exec::canonical_encode(&OwnedDatum::Uint4(1), SqlType::Unknown)
  );
  assert_eq!(
    anydb_exec::canonical_encode(&OwnedDatum::Float4(1.5), SqlType::Unknown),
    anydb_exec::canonical_encode(&OwnedDatum::Float8(1.5), SqlType::Unknown)
  );
}

#[test]
fn batch_probe_matches_scalar_for_bloom_bf8_and_disabled() {
  // Bloom path.
  let bloom_keys: Vec<OwnedDatum> = (0..1_000_i64).map(int).collect();
  let bloom = RuntimeFilter::build(&bloom_keys, SqlType::Int8, true).expect("bloom");
  let probe_hashes: Vec<u64> = (0..2_000_i64)
    .step_by(7)
    .map(|v| anydb_exec::canonical_hash(&int(v), SqlType::Int8).expect("hash"))
    .collect();
  let mut out = Vec::new();
  bloom.may_contain_batch(&probe_hashes, &mut out);
  assert_eq!(out.len(), probe_hashes.len());
  for (&h, &got) in probe_hashes.iter().zip(&out) {
    assert_eq!(got, bloom.may_contain_hash(h));
  }

  // Bf8 path (exceeds MAX_BLOOM_KEY_CNT).
  let bf8_keys: Vec<OwnedDatum> = (0..MAX_BLOOM_KEY_CNT + 2_000)
    .map(|v| int(v as i64))
    .collect();
  let bf8 = RuntimeFilter::build(&bf8_keys, SqlType::Int8, true).expect("bf8");
  assert_eq!(bf8.to_blob().expect("blob")[0], BLOB_BF8);
  let bf8_probes: Vec<u64> = (-500_i64..=MAX_BLOOM_KEY_CNT as i64 + 5_000)
    .step_by(31)
    .map(|v| anydb_exec::canonical_hash(&int(v), SqlType::Int8).expect("hash"))
    .collect();
  bf8.may_contain_batch(&bf8_probes, &mut out);
  assert_eq!(out.len(), bf8_probes.len());
  for (&h, &got) in bf8_probes.iter().zip(&out) {
    assert_eq!(got, bf8.may_contain_hash(h));
  }

  // Sub-vector, exact 4/8/64 boundaries, duplicate keys, and high-skew repeats.
  for probe_len in [0_usize, 1, 3, 4, 8, 64, 67] {
    let sub: Vec<u64> = (0..probe_len)
      .map(|i| {
        let key = if i % 3 == 0 { 42_i64 } else { (i as i64) * 13 };
        anydb_exec::canonical_hash(&int(key), SqlType::Int8).expect("hash")
      })
      .collect();
    bloom.may_contain_batch(&sub, &mut out);
    assert_eq!(out.len(), probe_len);
    for (&h, &got) in sub.iter().zip(&out) {
      assert_eq!(got, bloom.may_contain_hash(h));
    }
    bf8.may_contain_batch(&sub, &mut out);
    assert_eq!(out.len(), probe_len);
    for (&h, &got) in sub.iter().zip(&out) {
      assert_eq!(got, bf8.may_contain_hash(h));
    }
  }

  // Disabled filter path.
  let disabled =
    RuntimeFilter::build(&[OwnedDatum::Text("a".into())], SqlType::Text, false).expect("disabled");
  disabled.may_contain_batch(&probe_hashes, &mut out);
  assert_eq!(out.len(), probe_hashes.len());
  assert!(out.iter().all(|&flag| flag));
}
