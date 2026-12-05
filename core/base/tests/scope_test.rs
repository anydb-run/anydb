use anydb_base::{EngineKind, KeyPrefix, KeyRange, KeyspaceId, RootScope};

const KEYSPACE_PREFIX_LEN: usize = 4;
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
fn key_prefix_empty_is_an_identity() {
  let empty = KeyPrefix::empty();
  assert!(empty.is_empty());
  assert_eq!(empty.len(), 0);
  assert!(empty.range().is_all());

  let inner = KeyRange::new(b"a", b"b");
  assert_eq!(empty.pack_range(&inner), inner);
  assert_eq!(empty.pack(b"key"), b"key");
  assert_eq!(empty.strip(b"key"), Some(b"key".as_slice()));
}

#[test]
fn keyspace_upper_bound_matches_tikv_api_v2() {
  let normal = KeyspaceId::new(0x0012_3456).unwrap();
  let upper = normal.api_v2_upper_bound();
  assert_eq!(upper.as_slice(), &[b'x', 0x12, 0x34, 0x57]);
  assert_eq!(upper.len(), KEYSPACE_PREFIX_LEN);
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
