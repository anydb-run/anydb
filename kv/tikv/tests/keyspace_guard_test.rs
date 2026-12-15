//! Keyspace guard: memcomparable range packing and destroy-range validation.

use std::error::Error;

use anydb_base::{
  KeyspaceId, TenantId, unbiject64, valkey_db_bounds, valkey_tenant_bounds, valkey_version_bounds,
};
use anydb_kv::KeyspaceCodec;

type TestResult = Result<(), Box<dyn Error>>;

const KEYSPACE_ID: u32 = 7;
const MIN_PHYSICAL_TABLE_ID: i64 = 1024;

fn codec() -> KeyspaceCodec {
  let id = KeyspaceId::new(KEYSPACE_ID).expect("keyspace id inside the 24-bit space");
  KeyspaceCodec::new(id, "ks_7")
}

/// Packs one logical range the same way `unsafe_destroy_range` does.
fn physical_range(codec: &KeyspaceCodec, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
  let physical_start = codec.pack_key(start);
  let physical_end = if end.is_empty() {
    codec.end_key().to_vec()
  } else {
    codec.pack_key(end)
  };
  (physical_start, physical_end)
}

#[test]
fn mce_range_with_empty_end_covers_up_to_the_keyspace_bound() {
  let codec = codec();
  let (bound_start, bound_end) = codec.mce_bound();
  let (start, end) = codec.mce_range(b"", b"");
  assert_eq!(start, bound_start);
  assert_eq!(end, bound_end);

  // A non-empty begin with an empty end must stay a valid forward interval
  // instead of inverting to the bare prefix.
  let (start, end) = codec.mce_range(b"\x74\x80", b"");
  assert!(start < end);
  assert_eq!(end, bound_end);
  assert!(start > bound_start);
}

#[test]
fn destroy_accepts_a_whole_valkey_tenant_interval() {
  let codec = codec();
  let (start, end) = valkey_tenant_bounds(TenantId::new(9_000_000_000));
  let (start, end) = physical_range(&codec, &start, &end);
  codec
    .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
    .expect("one tenant interval must be destroyable");
}

#[test]
fn destroy_rejects_a_tenant_interval_that_widens() {
  let codec = codec();
  let (start, _) = valkey_tenant_bounds(TenantId::new(9_000_000_000));
  let (_, wrong_end) = valkey_tenant_bounds(TenantId::new(9_000_000_002));
  let (start, wrong_end) = physical_range(&codec, &start, &wrong_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&start, &wrong_end, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a two-tenant interval must not pass the guard"
  );
}

#[test]
fn destroy_keeps_db_and_version_intervals_valid() {
  let codec = codec();
  let tenant = TenantId::new(3);
  let (start, end) = valkey_db_bounds(tenant, 0, 0, 5);
  let (start, end) = physical_range(&codec, &start, &end);
  codec
    .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
    .expect("one physical database interval stays valid");

  // `biject64` spreads the logical version over the whole key space, so the
  // exclusive end tag is reached by the version that maps to `u64::MAX`.
  let (start, end) = valkey_version_bounds(tenant, 0, 1, 2, unbiject64(u64::MAX));
  let (start, end) = physical_range(&codec, &start, &end);
  codec
    .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
    .expect("the final version uses the exclusive end tag");
}

#[test]
fn destroy_rejects_a_range_outside_the_keyspace() -> TestResult {
  let codec = codec();
  let other = KeyspaceCodec::new(KeyspaceId::new(KEYSPACE_ID + 1)?, "ks_8");
  let (start, end) = physical_range(&other, b"", b"");
  assert!(
    codec
      .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a foreign keyspace prefix must be rejected before any byte leaves"
  );
  Ok(())
}
