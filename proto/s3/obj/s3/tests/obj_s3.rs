//! Integration tests for S10 metadata keys, placement boundaries, listing, and pack refs.

use core::fmt::Debug;

use anydb_obj_s3::{
  BlobRef, BucketRecord, ObjectCurrentRecord, ObjectVersionRecord, PackBackRefRecord,
  PackCatalogRecord, Placement,
  key::{
    OBJ_PREFIX, ObjKey, decode_obj_key, object_current_key, object_prefix_bounds,
    object_version_key, pack_backref_key,
  },
  placement_for,
};
use anydb_spi_obj::{S3BucketAdapter, is_valid_s3_bucket_name};
use anydb_spi_tenant::EngineAdapterSpi;
use icode::{Buffer, Error};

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
    ..BucketRecord::default()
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
  let len_63 = "a".repeat(63);
  let len_64 = "a".repeat(64);
  let samples = [
    ("ab", false),
    ("abc", true),
    (len_63.as_str(), true),
    (len_64.as_str(), false),
    (".abc", false),
    ("abc.", false),
    ("-abc", false),
    ("abc-", false),
    ("a..b", false),
    ("a.-b", false),
    ("a-.b", false),
    ("127.0.0.1", false),
    ("my_bucket", false),
    ("MyBucket", false),
    ("assets-backup.01", true),
  ];
  for (sample, expected) in samples {
    assert_eq!(
      is_valid_s3_bucket_name(sample),
      expected,
      "is_valid_s3_bucket_name mismatch for `{sample}`"
    );
    assert_eq!(
      S3BucketAdapter::validate_resource_name(sample).is_ok(),
      expected,
      "S3BucketAdapter::validate_resource_name mismatch for `{sample}`"
    );
  }
}

fn assert_wire_version<T: icode::DecodeOwned + Debug + PartialEq>(raw: &[u8], expected: u8) {
  assert_eq!(raw[0], expected);
  assert_eq!(icode::decode::<T>(&[]), Err(Error::Eof));
  for bad_ver in [0_u8, 1, 2, u8::MAX] {
    if bad_ver == expected {
      continue;
    }
    let mut mutated = raw.to_vec();
    mutated[0] = bad_ver;
    assert_eq!(icode::decode::<T>(&mutated), Err(Error::Variant));
  }
}

#[test]
fn v1_bucket_record_roundtrip_and_rejects_unknown_version() {
  let rec = BucketRecord {
    bucket_id: 101,
    org_id: 22,
    namespace: "prod".to_owned(),
    bucket_name: "media-archive".to_owned(),
    incarnation: 5,
    created_ms: 1_700_000_000_000,
    updated_ms: 1_700_000_001_000,
    home_region: 3,
    jurisdiction_tag: 2,
    jurisdiction_custom: 9,
    location_hint: 4,
    default_consistency: 1,
    repl_policy_ver: 77,
    default_kek_id: 9001,
  };
  let raw = icode::encode(&rec);
  assert_eq!(icode::decode::<BucketRecord>(&raw), Ok(rec.clone()));
  assert_wire_version::<BucketRecord>(&raw, 1);
  assert_eq!(icode::decode::<BucketRecord>(&[2, 0]), Err(Error::Variant));

  let batch: Vec<BucketRecord> = (0..10)
    .map(|i| BucketRecord {
      bucket_id: 100 + i,
      ..rec.clone()
    })
    .collect();
  let batch_raw = icode::encode(&batch);
  assert_eq!(icode::decode::<Vec<BucketRecord>>(&batch_raw), Ok(batch));
}

#[test]
fn v1_blob_ref_roundtrip_and_rejects_unknown_version() {
  let bref = BlobRef {
    blob_id: 88,
    pack_id: 12,
    offset: 4096,
    len: 65536,
    packed: true,
    pool_id: 7,
  };
  let raw = icode::encode(&bref);
  assert_eq!(icode::decode::<BlobRef>(&raw), Ok(bref.clone()));
  assert_wire_version::<BlobRef>(&raw, 1);

  let batch: Vec<BlobRef> = (0..10)
    .map(|i| BlobRef {
      blob_id: i,
      ..bref.clone()
    })
    .collect();
  let batch_raw = icode::encode(&batch);
  assert_eq!(icode::decode::<Vec<BlobRef>>(&batch_raw), Ok(batch));
}

#[test]
fn v2_object_current_record_roundtrip_and_rejects_unknown_version() {
  let flags =
    ObjectCurrentRecord::OBJECT_FLAG_IS_CURRENT | ObjectCurrentRecord::OBJECT_FLAG_IS_ENCRYPTED;
  let rec = ObjectCurrentRecord {
    version_seq: 99,
    size_byte: 512 * 1024,
    etag: [0x11; 16],
    multipart_parts: 4,
    placement: Placement::Pack,
    updated_ms: 1_700_000_010_000,
    inline_data: Vec::new(),
    blob_ref: Some(BlobRef {
      blob_id: 55,
      pack_id: 3,
      offset: 128,
      len: 512 * 1024,
      packed: true,
      pool_id: 2,
    }),
    ext_flags: 0x0f,
    hlc_physical_ms: 1_700_000_010_000,
    hlc_logical: 7,
    origin_region: 6,
    flags,
    kek_id: 42,
    wrapped_dek: vec![1, 2, 3, 4],
    http_meta_raw: vec![9, 8, 7],
  };
  let raw = icode::encode(&rec);
  assert_eq!(icode::decode::<ObjectCurrentRecord>(&raw), Ok(rec));
  assert_wire_version::<ObjectCurrentRecord>(&raw, 2);
}

#[test]
fn v2_object_version_record_roundtrip_and_rejects_unknown_version() {
  let flags =
    ObjectVersionRecord::OBJECT_FLAG_IS_CURRENT | ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE;
  assert_eq!(flags, 0b11);
  let ver = ObjectVersionRecord {
    size_byte: 1024,
    etag: [0x22; 16],
    multipart_parts: 0,
    is_current: true,
    placement: Placement::Inline,
    inline_data: b"payload".to_vec(),
    blob_ref: None,
    ext_flags: 3,
    hlc_physical_ms: 1_700_000_020_000,
    hlc_logical: 11,
    origin_region: 5,
    flags,
    kek_id: 19,
    wrapped_dek: vec![0xaa, 0xbb],
    http_meta_raw: vec![0xcc],
  };
  let raw = icode::encode(&ver);
  assert_eq!(icode::decode::<ObjectVersionRecord>(&raw), Ok(ver.clone()));
  assert_wire_version::<ObjectVersionRecord>(&raw, 2);

  let projected = ObjectCurrentRecord::from_version(7, 1_700_000_020_000, ver.clone());
  assert_eq!(projected.version_seq, 7);
  assert_eq!(projected.hlc_physical_ms, ver.hlc_physical_ms);
  assert_eq!(projected.hlc_logical, ver.hlc_logical);
  assert_eq!(projected.origin_region, ver.origin_region);
  assert_eq!(projected.flags, ver.flags);
  assert_eq!(projected.kek_id, ver.kek_id);
  assert_eq!(projected.wrapped_dek, ver.wrapped_dek);
  assert_eq!(projected.http_meta_raw, ver.http_meta_raw);
}

#[test]
fn v1_optional_tail_uses_the_entire_batch() {
  let sparse = BlobRef {
    blob_id: 42,
    len: 128,
    ..BlobRef::default()
  };
  let full = BlobRef {
    pool_id: 7,
    ..sparse.clone()
  };
  assert!(icode::encode(&sparse).len() < icode::encode(&full).len());
  let mut buffer = Buffer::new();
  for rows in [
    vec![sparse.clone(), sparse.clone()],
    vec![full.clone(), sparse.clone()],
    vec![sparse.clone(), full],
    vec![sparse],
  ] {
    assert_eq!(
      icode::decode::<Vec<BlobRef>>(buffer.encode(&rows)),
      Ok(rows)
    );
  }
}

#[test]
fn v2_object_extensions_survive_mixed_batches_and_buffer_reuse() {
  let sparse = ObjectVersionRecord {
    size_byte: 512,
    ..ObjectVersionRecord::default()
  };
  let full = ObjectVersionRecord {
    origin_region: 2,
    wrapped_dek: vec![7, 8, 9],
    http_meta_raw: vec![6],
    ..sparse.clone()
  };
  let mut buffer = Buffer::new();
  for rows in [
    vec![sparse.clone(), sparse.clone()],
    vec![sparse.clone(), full.clone()],
    vec![full, sparse.clone()],
    vec![sparse],
  ] {
    assert_eq!(
      icode::decode::<Vec<ObjectVersionRecord>>(buffer.encode(&rows)),
      Ok(rows)
    );
  }
}

#[test]
fn g01_reserved_zero_fields_round_trip_for_default_records() {
  let bucket = BucketRecord::default();
  let decoded = icode::decode::<BucketRecord>(&icode::encode(&bucket)).expect("bucket");
  assert_eq!(decoded, bucket);
  assert_eq!(
    (
      decoded.home_region,
      decoded.jurisdiction_tag,
      decoded.jurisdiction_custom,
      decoded.location_hint,
      decoded.default_consistency,
      decoded.repl_policy_ver,
      decoded.default_kek_id
    ),
    (0, 0, 0, 0, 0, 0, 0)
  );

  let blob_ref = BlobRef::default();
  let decoded = icode::decode::<BlobRef>(&icode::encode(&blob_ref)).expect("blob ref");
  assert_eq!(decoded, blob_ref);
  assert_eq!(decoded.pool_id, 0);

  let current = ObjectCurrentRecord::default();
  let decoded = icode::decode::<ObjectCurrentRecord>(&icode::encode(&current)).expect("current");
  assert_eq!(decoded, current);
  assert_eq!(
    (
      decoded.ext_flags,
      decoded.hlc_physical_ms,
      decoded.hlc_logical,
      decoded.origin_region,
      decoded.flags,
      decoded.kek_id
    ),
    (0, 0, 0, 0, 0, 0)
  );
  assert!(decoded.wrapped_dek.is_empty());
  assert!(decoded.http_meta_raw.is_empty());

  let version = ObjectVersionRecord::default();
  let decoded = icode::decode::<ObjectVersionRecord>(&icode::encode(&version)).expect("version");
  assert_eq!(decoded, version);
  assert_eq!(
    (
      decoded.ext_flags,
      decoded.hlc_physical_ms,
      decoded.hlc_logical,
      decoded.origin_region,
      decoded.flags,
      decoded.kek_id
    ),
    (0, 0, 0, 0, 0, 0)
  );
  assert!(decoded.wrapped_dek.is_empty());
  assert!(decoded.http_meta_raw.is_empty());
}
