//! Strict boundary decoding for recovered region and bucket metadata.

use anydb_kv::{
  BucketMeta, KvError, LocalRegionCache, RegionMeta, RegionRecovery, recover_region_error,
};
use anydb_kv_proto::{errorpb, metapb};
use anydb_tuple::encode_memcmp;

fn encode(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

fn seed_region() -> (LocalRegionCache, RegionMeta) {
  let mut cache = LocalRegionCache::new(64);
  let meta = RegionMeta {
    id: 1,
    start_key: Vec::new(),
    end_key: b"z".to_vec(),
    epoch: metapb::RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: None,
    peer_li: Vec::new(),
    term: 0,
    store_id: 0,
    bucket: None,
    context_cache: Default::default(),
  };
  cache.insert(meta);
  let meta = cache.by_id(1).expect("seeded region");
  (cache, (*meta).clone())
}

#[test]
fn malformed_region_bound_is_rejected_without_cache_pollution() {
  let (mut cache, meta) = seed_region();
  let peer = metapb::Peer {
    id: 2,
    store_id: 3,
    role: 0,
    is_witness: false,
  };
  // First region is valid, the second carries a truncated memcmp start bound.
  // The whole response must fail before any route enters the cache.
  let valid = metapb::Region {
    id: 2,
    start_key: encode(b"a"),
    end_key: encode(b"m"),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 2,
      version: 2,
    }),
    peer_li: vec![peer],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  let malformed = metapb::Region {
    id: 3,
    start_key: vec![b'x'],
    end_key: encode(b"z"),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 2,
      version: 2,
    }),
    peer_li: vec![peer],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  let error = errorpb::Error {
    epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
      current_region_li: vec![valid, malformed],
    })),
    ..errorpb::Error::default()
  };
  let err = recover_region_error(&mut cache, &meta, &error).expect_err("malformed bound");
  assert!(matches!(err, KvError::RegionError(_)));
  assert!(cache.by_id(2).is_none(), "valid prefix region was inserted");
  assert!(cache.by_id(3).is_none(), "malformed region was inserted");
  assert!(cache.by_id(1).is_some(), "existing route was evicted");

  // Trailing bytes after a complete memcmp frame are also rejected.
  let trailing = metapb::Region {
    id: 4,
    start_key: {
      let mut raw = encode(b"a");
      raw.push(0x00);
      raw
    },
    end_key: encode(b"z"),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 2,
      version: 2,
    }),
    peer_li: vec![peer],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  let error = errorpb::Error {
    epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
      current_region_li: vec![trailing],
    })),
    ..errorpb::Error::default()
  };
  let err = recover_region_error(&mut cache, &meta, &error).expect_err("trailing bytes");
  assert!(matches!(err, KvError::RegionError(_)));
  assert!(cache.by_id(4).is_none());
  assert!(cache.by_id(1).is_some());
}

#[test]
fn malformed_bucket_bound_is_rejected_without_cache_pollution() {
  let (mut cache, meta) = seed_region();
  let error = errorpb::Error {
    bucket_version_not_match: Some(Box::new(errorpb::BucketVersionNotMatch {
      version: 7,
      key_li: vec![encode(b"m"), vec![0xff, 0x01]],
    })),
    ..errorpb::Error::default()
  };
  let err = recover_region_error(&mut cache, &meta, &error).expect_err("malformed bucket bound");
  assert!(matches!(err, KvError::RegionError(_)));
  assert!(cache.by_id(1).is_some());
  assert!(cache.by_id(1).expect("region").bucket.is_none());

  let raw_bucket = metapb::Buckets {
    region_id: 1,
    version: 7,
    key_li: vec![vec![b'x']],
    stat: None,
    period_in_ms: 0,
  };
  let err = BucketMeta::from_pd(&raw_bucket).expect_err("malformed PD bucket");
  assert!(matches!(err, KvError::RegionError(_)));
}

#[test]
fn valid_region_and_bucket_bounds_decode_unchanged() {
  let (mut cache, meta) = seed_region();
  let peer = metapb::Peer {
    id: 2,
    store_id: 3,
    role: 0,
    is_witness: false,
  };
  let region = metapb::Region {
    id: 2,
    start_key: encode(b"a"),
    end_key: encode(b"m"),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 2,
      version: 2,
    }),
    peer_li: vec![peer],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  let error = errorpb::Error {
    epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
      current_region_li: vec![region],
    })),
    ..errorpb::Error::default()
  };
  assert_eq!(
    recover_region_error(&mut cache, &meta, &error).expect("valid region bounds"),
    RegionRecovery::EpochChanged
  );
  let cached = cache.by_id(2).expect("recovered region");
  assert_eq!(cached.start_key, b"a");
  assert_eq!(cached.end_key, b"m");
  assert_eq!(cached.store_id, 3);
  let meta2 = (*cached).clone();

  let error = errorpb::Error {
    bucket_version_not_match: Some(Box::new(errorpb::BucketVersionNotMatch {
      version: 7,
      key_li: vec![encode(b"a"), encode(b"m"), encode(b"z")],
    })),
    ..errorpb::Error::default()
  };
  assert_eq!(
    recover_region_error(&mut cache, &meta2, &error).expect("valid bucket bounds"),
    RegionRecovery::BucketChanged
  );
  let cached = cache.by_id(2).expect("cached region");
  let bucket = cached.bucket.as_ref().expect("bucket updated");
  assert_eq!(bucket.version, 7);
  assert_eq!(
    bucket.key_li,
    vec![b"a".to_vec(), b"m".to_vec(), b"z".to_vec()]
  );

  let pd_bucket = metapb::Buckets {
    region_id: 1,
    version: 8,
    key_li: vec![encode(b"a"), encode(b"z")],
    stat: None,
    period_in_ms: 0,
  };
  let bucket = BucketMeta::from_pd(&pd_bucket).expect("valid PD bucket");
  assert_eq!(bucket.key_li, vec![b"a".to_vec(), b"z".to_vec()]);
}
