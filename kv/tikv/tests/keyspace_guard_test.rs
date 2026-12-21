//! Keyspace guard: memcomparable range packing and destroy-range validation.

use std::error::Error;

use anydb_base::{
  KeyspaceId, OrgId, strinc, unbiject64, valkey_db_bounds, valkey_org_bounds, valkey_version_bounds,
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
fn destroy_accepts_a_whole_valkey_org_interval() {
  let codec = codec();
  let (start, end) = valkey_org_bounds(OrgId::new(9_000_000_000));
  let (start, end) = physical_range(&codec, &start, &end);
  codec
    .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
    .expect("one org interval must be destroyable");
}

#[test]
fn destroy_rejects_a_org_interval_that_widens() {
  let codec = codec();
  let (start, _) = valkey_org_bounds(OrgId::new(9_000_000_000));
  let (_, wrong_end) = valkey_org_bounds(OrgId::new(9_000_000_002));
  let (start, wrong_end) = physical_range(&codec, &start, &wrong_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&start, &wrong_end, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a two-org interval must not pass the guard"
  );
}

#[test]
fn destroy_keeps_db_and_version_intervals_valid() {
  let codec = codec();
  let org = OrgId::new(3);
  let (start, end) = valkey_db_bounds(org, 0, 0, 5);
  let (start, end) = physical_range(&codec, &start, &end);
  codec
    .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
    .expect("one physical database interval stays valid");

  // `biject64` spreads the logical version over the whole key space, so the
  // exclusive end tag is reached by the version that maps to `u64::MAX`.
  let (start, end) = valkey_version_bounds(org, 0, 1, 2, unbiject64(u64::MAX));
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

/// Builds the full boundary of one physical table exactly as the GC producer
/// now emits it: the next complete table id, or `u` after `i64::MAX`.
fn sql_table_range(table_id: i64) -> (Vec<u8>, Vec<u8>) {
  use anydb_tuple::{TABLE_PREFIX, encode_i64};
  let mut start = vec![TABLE_PREFIX];
  start.extend_from_slice(&encode_i64(table_id));
  let end = match table_id.checked_add(1) {
    Some(next) => {
      let mut end = vec![TABLE_PREFIX];
      end.extend_from_slice(&encode_i64(next));
      end
    }
    None => vec![TABLE_PREFIX + 1],
  };
  (start, end)
}

#[test]
fn r8k2_sql_guard_accepts_next_table_bounds_and_rejects_tampering() {
  let codec = codec();
  for id in [
    1278_i64,
    1279,
    0xFFFF,
    0xFF_FFFF_FFFF,
    1_073_742_079,
    i64::MAX,
  ] {
    let (start, end) = sql_table_range(id);
    let (start, end) = physical_range(&codec, &start, &end);
    codec
      .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
      .unwrap_or_else(|err| panic!("table {id} rejected: {err}"));
  }

  let (start, _) = sql_table_range(1279);
  let (_, later_table) = sql_table_range(1280);
  let (physical_start, physical_later) = physical_range(&codec, &start, &later_table);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_later, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a bound skipping the next table must fail"
  );

  let truncated = strinc(&start).expect("trailing 0xFF still has successor");
  let (physical_start, physical_truncated) = physical_range(&codec, &start, &truncated);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_truncated, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "the truncated trailing table id must fail"
  );
  let physical_start = codec.pack_key(&start);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, codec.end_key(), MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "the keyspace edge must not widen a SQL destroy range"
  );
  let (_, physical_edge) = physical_range(&codec, &start, b"u");
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_edge, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a non-maximum table cannot end at the table namespace edge"
  );
}

#[test]
fn r8k2_sql_guard_limits_scope_and_index_ranges_to_their_own_interval() {
  use anydb_tuple::{scope_index_range, scope_range};
  let codec = codec();
  for range in [
    scope_range(1279, 7).to_kv_bounds(),
    scope_index_range(1279, 9, 7).to_kv_bounds(),
  ] {
    let (start, end) = physical_range(&codec, &range.0, &range.1);
    codec
      .validate_unsafe_destroy_range(&start, &end, MIN_PHYSICAL_TABLE_ID)
      .expect("a produced scope or index interval stays valid");
  }
  let (start, _) = scope_range(1279, 7).to_kv_bounds();
  let (_, wide_end) = scope_range(1279, 8).to_kv_bounds();
  let (physical_start, physical_wide) = physical_range(&codec, &start, &wide_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_wide, MIN_PHYSICAL_TABLE_ID)
      .is_err(),
    "a scope interval must not widen into the next scope"
  );
  let (_, table_end) = sql_table_range(1279);
  let (_, physical_table_end) = physical_range(&codec, &start, &table_end);
  assert!(
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_table_end, MIN_PHYSICAL_TABLE_ID,)
      .is_err(),
    "a scope interval must not widen into the whole table"
  );
}

#[test]
fn r32b03_sql_guard_accepts_one_complete_phys_extent() {
  let codec = codec();
  for (start_id, end_id) in [(1024_i64, 1088_i64), (1088, 1344), (72_000, 137_536)] {
    let (start, _) = sql_table_range(start_id);
    let (end, _) = sql_table_range(end_id);
    let (physical_start, physical_end) = physical_range(&codec, &start, &end);
    codec
      .validate_unsafe_destroy_range(&physical_start, &physical_end, MIN_PHYSICAL_TABLE_ID)
      .unwrap_or_else(|err| panic!("extent {start_id}..{end_id} rejected: {err}"));
  }
  for (start_id, end_id) in [
    (1024_i64, 1344_i64),
    (1025, 1089),
    (1024, 1089),
    (1023, 1087),
    (1024, 2048),
  ] {
    let (start, _) = sql_table_range(start_id);
    let (end, _) = sql_table_range(end_id);
    let (physical_start, physical_end) = physical_range(&codec, &start, &end);
    assert!(
      codec
        .validate_unsafe_destroy_range(&physical_start, &physical_end, MIN_PHYSICAL_TABLE_ID)
        .is_err(),
      "invalid extent {start_id}..{end_id} must be rejected"
    );
  }
}
