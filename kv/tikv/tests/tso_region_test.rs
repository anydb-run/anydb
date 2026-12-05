//! TSO micro-batching, region cache refresh and single-flight coalescing.

use std::error;

use anydb_kv::{
  BucketMeta, KvError, LocalRegionCache, MockCluster, RegionRecovery, SingleFlight, TsoBatcher,
  recover_region_error,
};
use anydb_kv_proto::{errorpb, metapb};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn concurrent_tso_requests_coalesce_and_stay_monotonic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let batcher = TsoBatcher::new(cluster.clone());
    let mut handle_li = Vec::new();
    for _ in 0..50 {
      let batcher = batcher.clone();
      handle_li.push(hio::spawn_local(async move { batcher.tso().await }));
    }
    let mut ts_li = Vec::new();
    for handle in handle_li {
      match handle.await {
        Ok(Ok(ts)) => ts_li.push(ts),
        _ => return Err(KvError::RegionError("tso task failed")),
      }
    }
    assert_eq!(cluster.tso_batch_cnt(), 1, "expected one PD TSO RPC");
    ts_li.sort_unstable();
    ts_li.dedup();
    assert_eq!(ts_li.len(), 50);
    for pair in ts_li.windows(2) {
      assert!(pair[0] < pair[1], "timestamps must be strictly increasing");
    }
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn region_cache_refreshes_after_a_split() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let left = codec.pack_key(b"a");
    let right = codec.pack_key(b"z");
    let Some(old) = cache.find(&left) else {
      return Err(KvError::RegionError("missing region before split"));
    };
    let Some(right_old) = cache.find(&right) else {
      return Err(KvError::RegionError("missing region before split"));
    };
    assert_eq!(right_old.id, old.id);

    let split = codec.pack_key(b"m");
    assert!(cluster.split_region(&split).is_some());
    cache.invalidate(old.id);
    cluster.fill_cache(&mut cache);
    let Some(left_region) = cache.find(&left) else {
      return Err(KvError::RegionError("missing left region"));
    };
    let Some(right_region) = cache.find(&right) else {
      return Err(KvError::RegionError("missing right region"));
    };
    assert_ne!(left_region.id, right_region.id);
    assert_eq!(
      cache.by_id(left_region.id).map(|meta| meta.id),
      Some(left_region.id)
    );
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn single_flight_coalesces_misses() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let flight: SingleFlight<u64> = SingleFlight::new();
    assert!(flight.wait(b"key").is_none(), "first caller leads");
    let Some(follower) = flight.wait(b"key") else {
      return Err(KvError::RegionError("missing follower"));
    };
    assert_eq!(flight.in_flight(), 1);
    flight.complete(b"key", Ok(9));
    match follower.await {
      Ok(Ok(value)) => assert_eq!(value, 9),
      _ => return Err(KvError::RegionError("value not delivered")),
    }
    assert_eq!(flight.in_flight(), 0);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn not_leader_updates_the_cache_without_pd() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"route");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let leader = metapb::Peer {
      id: 9,
      store_id: 9,
      role: 0,
      is_witness: false,
    };
    let error = errorpb::Error {
      not_leader: Some(Box::new(errorpb::NotLeader {
        region_id: meta.id,
        leader: Some(leader),
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error),
      RegionRecovery::LeaderChanged
    );
    let Some(next) = cache.find(&key) else {
      return Err(KvError::RegionError("region evicted"));
    };
    assert_eq!(next.id, meta.id);
    assert_eq!(next.store_id, 9);
    assert_eq!(next.leader.map(|peer| peer.store_id), Some(9));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn epoch_not_match_inserts_current_regions_inline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let start = codec.pack_key(b"");
    let end = codec.pack_key(b"zzz");
    let Some(meta) = cache.find(&start) else {
      return Err(KvError::RegionError("missing region"));
    };
    let mut encoded_start = Vec::new();
    anydb_tuple::encode_memcmp(&start, &mut encoded_start);
    let mut encoded_end = Vec::new();
    anydb_tuple::encode_memcmp(&end, &mut encoded_end);
    let region = metapb::Region {
      id: 55,
      start_key: encoded_start,
      end_key: encoded_end,
      region_epoch: Some(metapb::RegionEpoch {
        conf_ver: 2,
        version: 2,
      }),
      peer_li: vec![metapb::Peer {
        id: 1,
        store_id: 3,
        role: 0,
        is_witness: false,
      }],
      encryption_meta: Vec::new(),
      is_in_flashback: false,
      flashback_start_ts: 0,
    };
    let error = errorpb::Error {
      epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
        current_region_li: vec![region],
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error),
      RegionRecovery::EpochChanged
    );
    let Some(next) = cache.find(&codec.pack_key(b"a")) else {
      return Err(KvError::RegionError("inline region missing"));
    };
    assert_eq!(next.id, 55);
    assert_eq!(next.store_id, 3);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn bucket_version_not_match_updates_boundaries_and_splits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut cache = LocalRegionCache::new(16);
    cluster.fill_cache(&mut cache);
    let key = codec.pack_key(b"bucket");
    let Some(meta) = cache.find(&key) else {
      return Err(KvError::RegionError("missing region"));
    };
    let split = codec.pack_key(b"m");
    let mut encoded = Vec::new();
    anydb_tuple::encode_memcmp(&split, &mut encoded);
    let error = errorpb::Error {
      bucket_version_not_match: Some(Box::new(errorpb::BucketVersionNotMatch {
        version: 7,
        key_li: vec![encoded],
      })),
      ..Default::default()
    };
    assert_eq!(
      recover_region_error(&mut cache, &meta, &error),
      RegionRecovery::BucketChanged
    );
    let Some(next) = cache.by_id(meta.id) else {
      return Err(KvError::RegionError("region evicted"));
    };
    let Some(bucket) = next.bucket.as_ref() else {
      return Err(KvError::RegionError("bucket missing"));
    };
    assert_eq!(bucket.version, 7);
    assert_eq!(bucket.key_li, vec![split.clone()]);
    let sub_li = bucket.sub_range_li(&codec.pack_key(b"a"), &codec.pack_key(b"z"));
    assert_eq!(sub_li.len(), 2);
    assert_eq!(sub_li[1].0, split);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn bucket_meta_splits_only_inside_the_requested_range() {
  let bucket = BucketMeta {
    version: 3,
    key_li: vec![
      Vec::new(),
      b"b".to_vec(),
      b"d".to_vec(),
      b"z".to_vec(),
      Vec::new(),
    ],
  };
  let sub_li = bucket.sub_range_li(b"a", b"e");
  assert_eq!(
    sub_li,
    vec![
      (b"a".to_vec(), b"b".to_vec()),
      (b"b".to_vec(), b"d".to_vec()),
      (b"d".to_vec(), b"e".to_vec())
    ]
  );
  assert!(bucket.sub_range_li(b"e", b"e").is_empty());
}
