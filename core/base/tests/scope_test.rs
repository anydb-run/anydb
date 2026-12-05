use anydb_base::{
  EngineKind, KEYSPACE_PREFIX_LEN, KeyBound, KeyPrefix, KeyRange, KeyspaceId, MAX_KEYSPACE_ID,
  RootScope,
};

#[test]
fn keyspace_id_enforces_24_bit_limit_and_api_v2_prefix() {
  let ks = KeyspaceId::new(0x0012_3456).unwrap();
  assert_eq!(ks.get(), 0x0012_3456);
  assert_eq!(ks.api_v2_prefix(), [b'x', 0x12, 0x34, 0x56]);

  assert!(KeyspaceId::new(MAX_KEYSPACE_ID).is_ok());
  assert!(KeyspaceId::new(MAX_KEYSPACE_ID + 1).is_err());
}

#[test]
fn root_scope_default_named_and_numeric_id() {
  assert_eq!(RootScope::default(), RootScope::Default);
  assert_eq!(RootScope::default().keyspace_name(), Some("anydb"));

  let named = RootScope::named("prod_cluster").unwrap();
  assert_eq!(named.keyspace_name(), Some("prod_cluster"));
  assert!(RootScope::named("").is_err());
  assert!(RootScope::named("a/b").is_err());

  let numeric = RootScope::id(7).unwrap();
  assert_eq!(numeric.keyspace_name(), None);
  assert!(RootScope::id(MAX_KEYSPACE_ID + 1).is_err());
}

#[test]
fn key_prefix_packs_strips_and_bounds_range() {
  let empty = KeyPrefix::empty();
  let inner = KeyRange::new(b"a", b"b");
  assert_eq!(empty.pack_range(&inner), inner);

  let prefix = KeyPrefix::from_keyspace(KeyspaceId::new(7).unwrap());
  assert_eq!(prefix.len(), 4);
  assert_eq!(prefix.as_slice(), &[b'x', 0, 0, 7]);

  let packed = prefix.pack(b"t\x80\0\0\0\0\0\0\x01_r");
  assert_eq!(
    prefix.strip(&packed),
    Some(b"t\x80\0\0\0\0\0\0\x01_r".as_slice())
  );
  assert_eq!(prefix.strip(b"wrong"), None);
  assert!(!prefix.range().is_all());

  let packed_range = prefix.pack_range(&inner);
  assert!(packed_range.contains(&prefix.pack(b"a")));
  assert!(!packed_range.contains(&prefix.pack(b"b")));

  let open_range = KeyRange::with_bound(KeyBound::Excluded(b"a".to_vec()), KeyBound::Unbounded);
  let packed_open = prefix.pack_range(&open_range);
  assert!(!packed_open.contains(&prefix.pack(b"a")));
  assert!(packed_open.contains(&prefix.pack(b"z")));
  assert!(!packed_open.contains(&[b'x', 0, 0, 8]));
}

#[test]
fn keyspace_upper_bound_matches_tikv_api_v2() {
  let normal = KeyspaceId::new(0x0012_3456).unwrap();
  let upper = normal.api_v2_upper_bound();
  assert_eq!(upper.as_slice(), &[b'x', 0x12, 0x34, 0x57]);
  assert_eq!(upper.len(), KEYSPACE_PREFIX_LEN);
  assert_eq!(normal.api_v2_end_key(), vec![b'x', 0x12, 0x34, 0x57]);

  let last = KeyspaceId::new(MAX_KEYSPACE_ID).unwrap();
  let upper = last.api_v2_upper_bound();
  assert_eq!(upper.as_slice(), b"y");
  assert_eq!(last.api_v2_end_key(), vec![b'y']);

  // The existing prefix range already ends at the same non-empty bound.
  let range = KeyPrefix::from_keyspace(last).range();
  assert!(matches!(&range.end, KeyBound::Excluded(end) if end == b"y"));

  // Out-of-range ids cannot be constructed at all.
  assert!(KeyspaceId::new(u32::MAX).is_err());
  assert_eq!(
    KeyspaceId::new(MAX_KEYSPACE_ID)
      .unwrap()
      .api_v2_upper_bound()
      .as_slice(),
    b"y"
  );
}

#[test]
fn keyspace_prefix_and_pd_names_stay_within_pd_9_limits() {
  use anydb_base::{KeyspaceLayout, MAX_KEYSPACE_NAME_LEN, MAX_KEYSPACE_PREFIX_LEN};

  assert_eq!(MAX_KEYSPACE_PREFIX_LEN, 12);
  assert_eq!(MAX_KEYSPACE_NAME_LEN, 20);
  assert!(KeyspaceLayout::new("abcdefghijkl").is_ok());
  assert!(KeyspaceLayout::new("abcdefghijklm").is_err());
  assert!(KeyspaceLayout::new("bad.name").is_err());

  let layout = KeyspaceLayout::new("abcdefghijkl").unwrap();
  let maria = layout.engine_name(EngineKind::MariaDb);
  assert_eq!(maria.as_str(), "abcdefghijkl_mariadb");
  assert_eq!(maria.len(), 20);
  assert!(maria.is_inline());
}

#[test]
fn named_root_scope_rejects_non_pd_characters_and_long_names() {
  assert!(RootScope::named("anydb-1").is_ok());
  assert!(RootScope::named("").is_err());
  assert!(RootScope::named("with space").is_err());
  assert!(RootScope::named("with.dot").is_err());
  assert!(RootScope::named("with/slash").is_err());
  assert!(RootScope::named(&"a".repeat(20)).is_ok());
  assert!(RootScope::named(&"a".repeat(21)).is_err());
}
