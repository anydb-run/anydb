use anydb_base::{EngineKind, KeyRange, KeyspaceCodec, KeyspaceId, RootScope};

const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

#[test]
fn keyspace_id_enforces_24_bit_limit_and_api_v2_prefix() {
  let ks = KeyspaceId::new(0x0012_3456).unwrap();
  assert_eq!(ks.get(), 0x0012_3456);
  assert_eq!(ks.api_v2_prefix(), [b'x', 0x12, 0x34, 0x56]);

  assert!(KeyspaceId::new(MAX_KEYSPACE_ID).is_ok());
  assert!(KeyspaceId::new(MAX_KEYSPACE_ID + 1).is_err());
}

#[test]
fn root_scope_default_and_named() {
  assert_eq!(RootScope::default(), RootScope::Default);
  assert_eq!(RootScope::default().keyspace_name(), Some("anydb"));

  let named = RootScope::named("prod_cluster").unwrap();
  assert_eq!(named.keyspace_name(), Some("prod_cluster"));
  assert!(RootScope::named("").is_err());
  assert!(RootScope::named("a/b").is_err());
}

#[test]
fn keyspace_upper_bound_matches_tikv_api_v2() {
  let normal = KeyspaceId::new(0x0012_3456).unwrap();
  let upper = normal.api_v2_upper_bound();
  assert_eq!(upper.as_slice(), &[b'x', 0x12, 0x34, 0x57]);
  assert_eq!(upper.len(), normal.api_v2_prefix().len());
  assert_eq!(upper.to_vec(), vec![b'x', 0x12, 0x34, 0x57]);

  let last = KeyspaceId::new(MAX_KEYSPACE_ID).unwrap();
  let upper = last.api_v2_upper_bound();
  assert_eq!(upper.as_slice(), b"y");
  assert_eq!(upper.to_vec(), vec![b'y']);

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
fn keyspace_prefix_and_pd_name_stay_within_pd_9_limit() {
  use anydb_base::KeyspaceLayout;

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
fn named_root_scope_rejects_non_pd_character_and_long_name() {
  assert!(RootScope::named("anydb-1").is_ok());
  assert!(RootScope::named("").is_err());
  assert!(RootScope::named("with space").is_err());
  assert!(RootScope::named("with.dot").is_err());
  assert!(RootScope::named("with/slash").is_err());
  assert!(RootScope::named(&"a".repeat(20)).is_ok());
  assert!(RootScope::named(&"a".repeat(21)).is_err());
}

#[test]
fn keyspace_codec_pack_strip_and_clamp() {
  let id = KeyspaceId::new(42).unwrap();
  let codec = KeyspaceCodec::new(id, "tenant_a");
  assert_eq!(codec.id(), id);
  assert_eq!(codec.name(), "tenant_a");
  assert!(codec.assert_keyspace_id(id).is_ok());
  assert!(
    codec
      .assert_keyspace_id(KeyspaceId::new(43).unwrap())
      .is_err()
  );

  let packed = codec.pack_key(b"tbl_1");
  assert_eq!(packed, [b'x', 0, 0, 42, b't', b'b', b'l', b'_', b'1']);
  assert_eq!(codec.strip_key(&packed).unwrap(), b"tbl_1");
  assert_eq!(codec.try_strip_key(&packed), Some(b"tbl_1".as_slice()));
  assert!(codec.contains_physical_key(&packed));

  let other = KeyspaceCodec::from_id(KeyspaceId::new(43).unwrap()).pack_key(b"tbl_1");
  assert!(codec.strip_key(&other).is_err());
  assert_eq!(codec.try_strip_key(&other), None);
  assert!(!codec.contains_physical_key(&other));
  assert!(!codec.contains_physical_key(codec.end_key()));

  // pack_range with empty end maps to keyspace upper bound.
  let (s1, e1) = codec.pack_range(b"a", b"");
  assert_eq!(s1, codec.pack_key(b"a"));
  assert_eq!(e1, codec.end_key());
  assert!(codec.validate_physical_range(&s1, &e1).is_ok());

  let (s2, e2) = codec.pack_key_range(&KeyRange::new(b"a", b"z"));
  assert_eq!(s2, codec.pack_key(b"a"));
  assert_eq!(e2, codec.pack_key(b"z"));

  // clamp_physical_bounds enforces [prefix, end_key) and out_start <= out_end.
  let (cs, ce) = codec.clamp_physical_bounds(b"a", b"");
  assert_eq!(cs, codec.prefix());
  assert_eq!(ce, codec.end_key());

  let (cs2, ce2) = codec.clamp_physical_bounds(b"z", b"zz");
  assert_eq!(cs2, codec.end_key());
  assert_eq!(ce2, codec.end_key());
  assert!(codec.validate_physical_range(&cs2, &ce2).is_err());

  let (cs3, ce3) = codec.clamp_physical_bounds(&codec.pack_key(b"m"), &codec.pack_key(b"a"));
  assert_eq!(cs3, codec.pack_key(b"m"));
  assert_eq!(ce3, codec.pack_key(b"m"));
}
