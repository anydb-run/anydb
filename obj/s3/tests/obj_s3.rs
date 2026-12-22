//! Integration tests for S10 metadata keys, placement boundaries and listing.

use anydb_base::{
  OBJ_PREFIX, decode_obj_key, lifecycle_expire_key, object_current_key, object_prefix_bounds,
  object_version_key, pack_backref_key,
};
use anydb_obj_s3::{
  BucketRecord, ListReq, ObjectCurrentRecord, ObjectMetaIndex, PackRefIndex, Placement,
  placement_for,
};

#[test]
fn key_roundtrip_and_placement_boundaries() {
  let key = object_current_key(42, "photos/2025/a.jpg");
  assert_eq!(key[0], OBJ_PREFIX);
  let decoded = decode_obj_key(&key).expect("decode");
  assert!(matches!(
    decoded,
    anydb_base::ObjKey::ObjectCurrent { bucket_id: 42, key } if key == "photos/2025/a.jpg"
  ));
  assert!(decode_obj_key(&lifecycle_expire_key(42, 100, "a")).is_ok());
  assert!(decode_obj_key(&pack_backref_key(42, 7, 9)).is_ok());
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
    bucket_id: 42,
    key: "a".to_owned(),
    size_byte: 8,
    placement: Placement::Inline,
    inline_data: b"inline!!".to_vec(),
    ..ObjectCurrentRecord::default()
  };
  let raw = icode::encode(&current);
  assert_eq!(
    icode::decode::<ObjectCurrentRecord>(&raw).expect("decode"),
    current
  );
}

#[test]
fn listing_and_pack_relocation() {
  let mut index = ObjectMetaIndex::new();
  for dir in 0..20 {
    for file in 0..10 {
      let key = format!("d{dir:02}/f{file:02}");
      index.put_current(5, &key, key.as_bytes().to_vec());
    }
  }
  index.reset_stats();
  let page = index
    .list_page(&ListReq {
      bucket_id: 5,
      prefix: "",
      delimiter: Some('/'),
      start_after: None,
      limit: 10,
    })
    .expect("page");
  assert_eq!(page.common_prefix_li.len(), 10);
  assert!(page.truncated);
  assert!(index.read_key_cnt() <= 12);
  assert!(index.seek_cnt() <= 12);

  let mut refs = PackRefIndex::new();
  refs.register_blob(9, Some(1)).expect("register");
  refs.retain(9).expect("retain");
  refs.add_backref(1, 9, 7).expect("backref");
  refs.relocate_pack(1, 2).expect("relocate");
  refs.verify().expect("verify");
  assert!(refs.release(9).expect("release"));
}
