//! Contract tests for OS5_27 shared shard/manifest/SST/WAL object key formatting and parsing.

use std::error::Error;

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, SstMeta, manifest_edit_key, manifest_edit_prefix,
  parse_manifest_edit_seq, parse_sst_key_id, parse_wal_seq, scope_shard_id, shard_manifest_key,
  shard_segment, shard_sst_key, sst_obj_key, sst_prefix, sst_prefix_for_scope, try_shard_segment,
  try_sst_obj_key, try_sst_prefix_for_scope, wal_key, wal_prefix,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn os5_27_shared_paths_round_trip_and_reject_malformed_keys() -> TestResult {
  assert_eq!(shard_segment("shard/17"), "17");
  assert_eq!(shard_segment("shard:17"), "17");
  assert_eq!(shard_segment("17"), "17");

  assert_eq!(scope_shard_id("0")?, 0);
  assert_eq!(scope_shard_id("shard/42")?, 42);
  assert_eq!(scope_shard_id("shard:9")?, 9);
  assert!(matches!(
    scope_shard_id("01"),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    scope_shard_id("shard/abc"),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    scope_shard_id(""),
    Err(FormatErr::InvalidBlock(_))
  ));

  assert_eq!(shard_manifest_key(7), "shard/7/manifest");

  let edit_pfx = manifest_edit_prefix(7);
  assert_eq!(edit_pfx, "shard/7/manifest.edit/");
  let edit_k = manifest_edit_key(7, 123);
  assert_eq!(edit_k, "shard/7/manifest.edit/00000000000000000123");
  assert_eq!(parse_manifest_edit_seq(&edit_pfx, &edit_k)?, 123);
  assert!(matches!(
    parse_manifest_edit_seq(&edit_pfx, "shard/7/manifest.edit/123"),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    parse_manifest_edit_seq(&edit_pfx, "shard/8/manifest.edit/00000000000000000123"),
    Err(FormatErr::InvalidBlock(_))
  ));

  let s_pfx = sst_prefix(7);
  assert_eq!(s_pfx, "shard/7/sst/");
  assert_eq!(sst_prefix_for_scope("shard/7"), s_pfx);
  assert_eq!(sst_prefix_for_scope("shard:7"), s_pfx);
  let s_key = shard_sst_key(7, 55);
  assert_eq!(s_key, "shard/7/sst/00000000000000000055");
  assert_eq!(sst_obj_key("shard/7", 55), s_key);
  assert_eq!(parse_sst_key_id(&s_pfx, &s_key)?, 55);
  assert!(matches!(
    parse_sst_key_id(&s_pfx, "shard/7/sst/0000000000000000005x"),
    Err(FormatErr::InvalidBlock(_))
  ));

  let meta_local = SstMeta::new(
    55,
    0,
    (b"a".to_vec(), b"z".to_vec()),
    64,
    1,
    FilterKeyDomain::FullKey,
  );
  assert_eq!(meta_local.sst_obj_key(7), s_key);
  let mut meta_virtual = SstMeta::new(
    55,
    1,
    (b"a".to_vec(), b"z".to_vec()),
    64,
    1,
    FilterKeyDomain::FullKey,
  );
  meta_virtual.backing = Some((99, 888));
  assert_eq!(meta_virtual.sst_obj_key(7), shard_sst_key(99, 888));

  let w_pfx = wal_prefix(7);
  assert_eq!(w_pfx, "shard/7/wal/");
  let w_key = wal_key(7, 9);
  assert_eq!(w_key, "shard/7/wal/00000000000000000009");
  assert_eq!(parse_wal_seq(&w_pfx, &w_key)?, 9);
  assert!(matches!(
    parse_wal_seq(&w_pfx, &wal_key(8, 9)),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    parse_wal_seq(&w_pfx, "shard/7/wal/0000000000000000000x"),
    Err(FormatErr::InvalidBlock(_))
  ));

  assert_eq!(try_shard_segment("shard/17")?, "17");
  assert_eq!(try_sst_prefix_for_scope("shard:7")?, s_pfx);
  assert_eq!(try_sst_obj_key("shard/7", 55)?, s_key);
  for bad_scope in [
    "",
    ".",
    "..",
    "../secret",
    "shard/../secret",
    "shard/1/extra",
    "shard:1\\2",
    "shard/1\0x",
  ] {
    assert!(matches!(
      try_shard_segment(bad_scope),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(matches!(
      try_sst_prefix_for_scope(bad_scope),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(matches!(
      try_sst_obj_key(bad_scope, 1),
      Err(FormatErr::InvalidBlock(_))
    ));
  }

  Ok(())
}
