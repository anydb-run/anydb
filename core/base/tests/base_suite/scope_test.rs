use anydb_base::{
  OBJ_BUCKET_CONFIG, OBJ_PREFIX, OBJ_UPPER, blob_ref_key, bucket_by_id_key, bucket_by_name_key,
  bucket_config_key, decode_obj_key, lifecycle_expire_key, multipart_part_key,
  multipart_session_key, object_current_key, object_version_key, pack_backref_key,
  pack_catalog_key,
};

#[test]
fn object_domain_is_disjoint_and_roundtrips() {
  const {
    assert!(OBJ_PREFIX == b'o');
    assert!(OBJ_PREFIX < OBJ_UPPER);
    assert!(OBJ_UPPER <= b'p');
  }
  let key_li = [
    bucket_by_name_key(7, "ns", "logs"),
    bucket_by_id_key(11, 3),
    bucket_config_key(11),
    object_current_key(11, "a/b/c.txt"),
    object_version_key(11, "a/b/c.txt", 99, 2, 5),
    multipart_session_key(11, "up-1"),
    multipart_part_key(11, "up-1", 9),
    blob_ref_key(55),
    pack_catalog_key(11, 3),
    lifecycle_expire_key(11, 1_700_000_000_000, "a/b/c.txt"),
    pack_backref_key(11, 3, 55),
  ];
  for key in key_li {
    assert_eq!(key[0], OBJ_PREFIX);
    assert!(decode_obj_key(&key).is_ok(), "{key:?}");
  }
  assert!(decode_obj_key(b"t\x01").is_err());
  assert!(decode_obj_key(&[OBJ_PREFIX, OBJ_BUCKET_CONFIG, 0]).is_err());
  let latest = object_version_key(11, "obj", 100, 0, 2);
  let older = object_version_key(11, "obj", 100, 0, 1);
  let oldest = object_version_key(11, "obj", 99, 9, 99);
  assert!(latest < older && older < oldest);
}
