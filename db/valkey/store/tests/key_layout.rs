use anydb_base::{DatabaseId, KeyspaceId, TenantId};
use anydb_valkey_store::{
  SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta, key_hash8, meta_key,
  parse_meta_key, parse_user_key_scope, parse_version_key, sub_key,
};

#[test]
fn meta_key_embeds_hash_and_original_bytes() {
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(9);
  let key = meta_key(tenant_id, db_id, b"user:1");
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &7_u64.to_be_bytes());
  assert_eq!(&key[9..17], &9_u64.to_be_bytes());
  assert_eq!(key[17], b'M');
  assert_eq!(&key[18..26], &key_hash8(b"user:1"));
  assert_eq!(&key[26..], b"user:1");
}

#[test]
fn sub_key_places_version_before_tag() {
  let key = sub_key(
    TenantId::new(1),
    DatabaseId::new(2),
    0x0102_0304_0506_0708,
    SubTag::Data,
    b"payload",
  );
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &1_u64.to_be_bytes());
  assert_eq!(&key[9..17], &2_u64.to_be_bytes());
  assert_eq!(key[17], b'V');
  assert_eq!(&key[18..26], &0x0102_0304_0506_0708_u64.to_be_bytes());
  assert_eq!(key[26], b'D');
  assert_eq!(&key[27..], b"payload");
}

#[test]
fn meta_round_trips_all_fields() {
  let meta = ValkeyMeta {
    kind: ValkeyType::ZSet,
    version: 42,
    expire_at_ms: 1_700_000_000_000,
    encoding: 3,
    len_mode: 1,
    exact_len: -1,
    ext_header: b"bct".to_vec(),
  };
  let raw = encode_meta(&meta).unwrap();
  assert_eq!(decode_meta(&raw).unwrap(), meta);
}

#[test]
fn corrupt_meta_is_rejected() {
  assert!(decode_meta(b"short").is_err());
}

#[test]
fn keyspace_packs_and_strips_prefix() {
  let id = KeyspaceId::new(11).unwrap();
  let keyspace = ValkeyKeyspace::new(id, "valkey");
  let logical = sub_key(TenantId::new(3), DatabaseId::new(4), 5, SubTag::Index, b"m");
  let physical = keyspace.pack(&logical);
  assert!(physical.starts_with(keyspace.codec().prefix()));
  assert_eq!(keyspace.strip(&physical).unwrap(), logical.as_slice());
  assert!(!keyspace.end_key().is_empty());
}

#[test]
fn physical_key_parsers_decode_head_and_payload() {
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(9);
  let meta = meta_key(tenant_id, db_id, b"user:1");
  let view = parse_meta_key(&meta).expect("meta key");
  assert_eq!(view.tenant_id, tenant_id);
  assert_eq!(view.db_id, db_id);
  assert_eq!(view.hash, key_hash8(b"user:1"));
  assert_eq!(view.key, b"user:1");
  assert!(parse_version_key(&meta).is_none());
  assert_eq!(parse_user_key_scope(&meta), Some((tenant_id, db_id)));

  let sub = sub_key(tenant_id, db_id, 0x0102_0304_0506_0708, SubTag::Index, b"m");
  let view = parse_version_key(&sub).expect("version key");
  assert_eq!(view.tenant_id, tenant_id);
  assert_eq!(view.db_id, db_id);
  assert_eq!(view.version, 0x0102_0304_0506_0708);
  assert_eq!(view.sub_tag, SubTag::Index);
  assert_eq!(view.payload, b"m");
  assert!(parse_meta_key(&sub).is_none());
  assert_eq!(parse_user_key_scope(&sub), Some((tenant_id, db_id)));
}
