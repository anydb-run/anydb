//! Integration tests for S10 metadata keys, placement boundaries, listing, and pack refs.

use anydb_obj_s3::{
  BucketRecord, ObjectCurrentRecord, ObjectVersionRecord, PackBackRefRecord, PackCatalogRecord,
  Placement, is_valid_bucket_name,
  key::{
    OBJ_PREFIX, ObjKey, decode_obj_key, object_current_key, object_prefix_bounds,
    object_version_key, pack_backref_key,
  },
  placement_for,
};

#[test]
fn key_roundtrip_and_placement_boundaries() {
  let key = object_current_key(42, "photos/2025/a.jpg");
  assert_eq!(key[0], OBJ_PREFIX);
  let decoded = decode_obj_key(&key).expect("decode");
  assert!(matches!(
    decoded,
    ObjKey::ObjectCurrent { bucket_id: 42, key } if key == "photos/2025/a.jpg"
  ));
  assert_eq!(
    decode_obj_key(&pack_backref_key(42, 7, 9)),
    Ok(ObjKey::PackBackRef {
      bucket_id: 42,
      pack_id: 7,
      blob_id: 9,
    })
  );
  let cat = PackCatalogRecord {
    bucket_id: 42,
    pack_id: 7,
    total_byte: 1024,
    live_byte: 512,
    sealed: true,
  };
  assert_eq!(
    icode::decode::<PackCatalogRecord>(&icode::encode(&cat)).unwrap(),
    cat
  );
  let backref = PackBackRefRecord {
    bucket_id: 42,
    pack_id: 7,
    blob_id: 9,
    object_key: "a".to_owned(),
    version_seq: 1,
  };
  assert_eq!(
    icode::decode::<PackBackRefRecord>(&icode::encode(&backref)).unwrap(),
    backref
  );
  let (start, end) = object_prefix_bounds(42, "photos/").expect("bounds");
  assert!(start < end);
  let newest = object_version_key(42, "k", 100, 0, 2);
  let older = object_version_key(42, "k", 100, 0, 1);
  assert!(newest < older);

  assert_eq!(placement_for(16 * 1024, false), Placement::Inline);
  assert_eq!(placement_for(16 * 1024 + 1, false), Placement::Pack);
  assert_eq!(placement_for(1024 * 1024, false), Placement::Pack);
  assert_eq!(placement_for(1024 * 1024 + 1, false), Placement::Strip);
  assert_eq!(placement_for(1, true), Placement::Strip);

  let record = BucketRecord {
    bucket_id: 42,
    org_id: 7,
    namespace: "ns".to_owned(),
    bucket_name: "photos".to_owned(),
    incarnation: 3,
    created_ms: 1,
    updated_ms: 2,
  };
  let raw = icode::encode(&record);
  assert_eq!(icode::decode::<BucketRecord>(&raw).expect("decode"), record);
  let current = ObjectCurrentRecord {
    version_seq: 3,
    size_byte: 8,
    etag: [0xaa; 16],
    multipart_parts: 2,
    placement: Placement::Inline,
    inline_data: b"inline!!".to_vec(),
    updated_ms: 1_700_000_000_000,
    ..ObjectCurrentRecord::default()
  };
  let raw = icode::encode(&current);
  assert_eq!(
    icode::decode::<ObjectCurrentRecord>(&raw).expect("decode"),
    current
  );
  let version = ObjectVersionRecord {
    size_byte: 8,
    etag: [0xbb; 16],
    multipart_parts: 0,
    is_current: true,
    placement: Placement::Inline,
    inline_data: b"inline!!".to_vec(),
    ..ObjectVersionRecord::default()
  };
  let raw_ver = icode::encode(&version);
  assert_eq!(
    icode::decode::<ObjectVersionRecord>(&raw_ver).expect("decode ver"),
    version
  );
}

#[test]
fn os2_07_canonical_bucket_name_validation_matches_s3_rules() {
  assert!(is_valid_bucket_name("assets-backup.01"));
  for invalid in ["ab", "my_bucket", "a..b", "127.0.0.1", "MyBucket", "a.-b"] {
    assert!(
      !is_valid_bucket_name(invalid),
      "expected `{invalid}` to be rejected"
    );
  }
}
