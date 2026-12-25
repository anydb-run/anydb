//! Integration tests for S10 metadata keys, placement boundaries, listing, and pack refs.

use anydb_obj_s3::{
  BucketRecord, DualViewSummary, Error, ListReq, ObjectCurrentRecord, ObjectMetaIndex,
  PackRefIndex, Placement,
  key::{
    OBJ_PREFIX, ObjKey, decode_obj_key, lifecycle_expire_key, object_current_key,
    object_prefix_bounds, object_version_key, pack_backref_key,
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
    decode_obj_key(&lifecycle_expire_key(42, 100, "a")),
    Ok(ObjKey::LifecycleExpire {
      bucket_id: 42,
      expire_ms: 100,
      key: "a".to_owned(),
    })
  );
  assert_eq!(
    decode_obj_key(&pack_backref_key(42, 7, 9)),
    Ok(ObjKey::PackBackRef {
      bucket_id: 42,
      pack_id: 7,
      blob_id: 9,
    })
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

#[test]
fn delimiter_skip_scan_touches_only_o_k_log_n_keys() {
  let mut index = ObjectMetaIndex::new();
  for dir in 0..200 {
    for file in 0..100 {
      index.put_current(7, &format!("logs/{dir:03}/f{file:03}.bin"), vec![dir as u8]);
    }
  }
  index.put_current(7, "logs/root.txt", b"r".to_vec());
  index.put_current(7, "other/x.txt", b"x".to_vec());
  index.reset_stats();
  let page = index
    .list_page(&ListReq {
      bucket_id: 7,
      prefix: "logs/",
      delimiter: Some('/'),
      start_after: None,
      limit: 5,
    })
    .expect("list");
  assert!(page.item_li.is_empty());
  assert_eq!(page.common_prefix_li.len(), 5);
  assert_eq!(page.common_prefix_li[0], "logs/000/");
  assert_eq!(page.common_prefix_li[4], "logs/004/");
  assert!(page.truncated);
  assert!(index.read_key_cnt() <= 8, "read {}", index.read_key_cnt());
  assert_eq!(page.next_cursor.as_deref(), Some("logs/004/"));
  let tail = index
    .list_page(&ListReq {
      bucket_id: 7,
      prefix: "logs/",
      delimiter: Some('/'),
      start_after: Some("logs/199/"),
      limit: 5,
    })
    .expect("tail");
  assert_eq!(tail.item_li.len(), 1);
  assert_eq!(tail.item_li[0].key, "logs/root.txt");
  assert!(!tail.truncated);
}

#[test]
fn pagination_and_invalid_delimiter() {
  let mut index = ObjectMetaIndex::new();
  for key in ["a/1", "a/2", "b/1", "c/1"] {
    index.put_current(3, key, key.as_bytes().to_vec());
  }
  let page = index
    .list_page(&ListReq {
      bucket_id: 3,
      prefix: "",
      delimiter: Some('/'),
      start_after: None,
      limit: 2,
    })
    .expect("list");
  assert_eq!(page.common_prefix_li, vec!["a/", "b/"]);
  assert!(page.truncated);
  let page2 = index
    .list_page(&ListReq {
      bucket_id: 3,
      prefix: "",
      delimiter: Some('/'),
      start_after: Some("b/"),
      limit: 4,
    })
    .expect("page2");
  assert_eq!(page2.common_prefix_li, vec!["c/"]);
  assert!(!page2.truncated);
  assert_eq!(
    index
      .list_page(&ListReq {
        bucket_id: 3,
        prefix: "",
        delimiter: Some('\0'),
        start_after: None,
        limit: 1,
      })
      .unwrap_err(),
    Error::InvalidArg("NUL delimiter")
  );
}

#[test]
fn copy_on_write_shared_blob_and_relocation() {
  let mut idx = PackRefIndex::new();
  idx.register_blob(1, Some(10)).expect("register");
  assert_eq!(idx.retain(1).expect("retain"), 1);
  assert_eq!(idx.retain(1).expect("retain copy"), 2);
  idx.add_backref(10, 1, 100).expect("backref a");
  idx.add_backref(10, 1, 101).expect("backref b");
  assert_eq!(idx.relocate_pack(10, 20).expect("relocate"), 2);
  idx.verify().expect("consistent");
  assert!(!idx.release(1).expect("release"));
  assert!(idx.release(1).expect("release last"));
  assert_eq!(idx.ref_cnt(1), 0);
  assert_eq!(idx.backref_cnt(), 2);
}

#[test]
fn pack_relocation_is_isolated_to_target_pack_among_100k_blobs() {
  let mut idx = PackRefIndex::new();
  let mut next_blob = 1_u64;
  for pack in 1..=10_000_u64 {
    for _ in 0..10 {
      idx.register_blob(next_blob, Some(pack)).expect("reg");
      if pack == 7_777 {
        idx.add_backref(pack, next_blob, 1).expect("backref");
      }
      next_blob += 1;
    }
  }
  assert_eq!(idx.relocate_pack(7_777, 99_999).expect("relocate"), 10);
  idx.verify().expect("backrefs remain consistent");
  assert_eq!(idx.relocate_pack(7_777, 88_888), Err(Error::NotFound));
}

#[test]
fn dual_view_usage_and_pack_catalog_track_dedup_compression_and_ec_in_o1() {
  let mut idx = PackRefIndex::new();
  idx.register_blob_sized(1, Some(10), 4096, 1024).unwrap();
  idx.register_blob_sized(2, Some(10), 8192, 4096).unwrap();
  idx.seal_pack(10).unwrap();

  let cat0 = idx.pack_catalog(10).unwrap();
  assert_eq!(cat0.total_byte, 5120);
  assert_eq!(cat0.live_byte, 0);
  assert!(cat0.sealed);

  // Blob 1 retained 3x (copy-on-write), blob 2 retained 1x.
  assert_eq!(idx.retain(1).unwrap(), 1);
  assert_eq!(idx.retain(1).unwrap(), 2);
  assert_eq!(idx.retain(1).unwrap(), 3);
  assert_eq!(idx.retain(2).unwrap(), 1);

  // Ground truth under 4+2 EC:
  // logical_referenced = 3*4096 + 8192 = 20480
  // unique_logical = 4096 + 8192 = 12288, dedup_saved = 8192
  // unique_stored = 1024 + 4096 = 5120
  // ec_physical = ceil(5120 * 6 / 4) = 7680
  // compression_ratio_bps = ceil(5120 * 10000 / 12288) = 4167
  // ec_amplification_bps = ceil(7680 * 10000 / 5120) = 15000
  let s1 = idx.dual_view_summary(4, 2).unwrap();
  assert_eq!(
    s1,
    DualViewSummary {
      logical_referenced_bytes: 20_480,
      unique_logical_bytes: 12_288,
      unique_stored_bytes: 5_120,
      ec_physical_bytes: 7_680,
      dedup_saved_bytes: 8_192,
      compression_ratio_bps: 4_167,
      ec_amplification_bps: 15_000,
    }
  );
  assert_eq!(idx.pack_catalog(10).unwrap().live_byte, 5_120);

  // Releasing 2 of 3 COW references reduces billing logical bytes without dropping stored bytes.
  assert!(!idx.release(1).unwrap());
  assert!(!idx.release(1).unwrap());
  let s2 = idx.dual_view_summary(4, 2).unwrap();
  assert_eq!(s2.logical_referenced_bytes, 12_288);
  assert_eq!(s2.unique_stored_bytes, 5_120);
  assert_eq!(s2.dedup_saved_bytes, 0);

  // Releasing final reference drops live_byte on pack 10 to blob 2 only (4096).
  assert!(idx.release(1).unwrap());
  let s3 = idx.dual_view_summary(4, 2).unwrap();
  assert_eq!(s3.logical_referenced_bytes, 8_192);
  assert_eq!(s3.unique_stored_bytes, 4_096);
  assert_eq!(idx.pack_catalog(10).unwrap().live_byte, 4_096);
  assert_eq!(idx.pack_catalog(10).unwrap().total_byte, 5_120);

  // Compaction/relocation transfers pack catalog accounting to target pack 20.
  idx.relocate_pack(10, 20).unwrap();
  assert!(idx.pack_catalog(10).is_none());
  let cat20 = idx.pack_catalog(20).unwrap();
  assert_eq!(cat20.total_byte, 5_120);
  assert_eq!(cat20.live_byte, 4_096);
}
