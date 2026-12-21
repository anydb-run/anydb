//! Client-side coprocessor cache protocol tests.

use std::{error, rc::Rc};

use anydb_kv::{CoprCache, CoprCacheCfg, CoprCachePageRange, CoprCacheValue, copr_cache_key};
use anydb_kv_proto::{
  coprocessor,
  kvrpcpb::{ExecDetailsV2, ScanDetailV2, TimeDetailV2},
  tipb::{DagRequest, ExecType, Executor},
};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cache_cfg() -> CoprCacheCfg {
  CoprCacheCfg {
    capacity_byte: 1024 * 1024,
    max_result_byte: 64 * 1024,
    max_range_cnt: 4,
    min_process_ms: 5,
  }
}

fn request(
  range_li: Vec<coprocessor::KeyRange>,
  paging_size: u64,
  start_ts: u64,
) -> coprocessor::Request {
  coprocessor::Request {
    tp: anydb_kv::REQ_TYPE_DAG,
    data: vec![1, 2, 3],
    range_li,
    is_cache_enabled: true,
    cache_if_match_version: 0,
    start_ts,
    paging_size,
    ..coprocessor::Request::default()
  }
}

fn key_range(start: &[u8], end: &[u8]) -> coprocessor::KeyRange {
  coprocessor::KeyRange {
    start: start.to_vec(),
    end: end.to_vec(),
  }
}

fn detail(process_ms: u64, processed_version: u64) -> Option<Box<ExecDetailsV2>> {
  Some(Box::new(ExecDetailsV2 {
    scan_detail_v2: Some(ScanDetailV2 {
      processed_version,
      ..ScanDetailV2::default()
    }),
    write_detail: None,
    time_detail_v2: Some(TimeDetailV2 {
      process_wall_time_ns: process_ms.saturating_mul(1_000_000),
      ..TimeDetailV2::default()
    }),
  }))
}

fn response(
  data: &[u8],
  can_be_cached: bool,
  cache_last_version: u64,
  range: Option<coprocessor::KeyRange>,
) -> coprocessor::Response {
  coprocessor::Response {
    data: data.to_vec(),
    is_cache_hit: false,
    cache_last_version,
    can_be_cached,
    exec_detail_v2: detail(10, 7),
    range,
    ..coprocessor::Response::default()
  }
}

#[test]
fn cache_key_follows_the_tipb_field_layout() -> TestResult {
  let req = request(
    vec![
      key_range(&[0xAA, 0xBB], &[0xCC]),
      key_range(&[0x11], &[0x22, 0x33]),
    ],
    0,
    10,
  );
  let key = copr_cache_key(&req)?;
  let mut expected = Vec::new();
  expected.push(103_u8);
  expected.extend_from_slice(&3_u32.to_le_bytes());
  expected.extend_from_slice(&[1, 2, 3]);
  expected.extend_from_slice(&2_u16.to_le_bytes());
  expected.extend_from_slice(&[0xAA, 0xBB]);
  expected.extend_from_slice(&1_u16.to_le_bytes());
  expected.extend_from_slice(&[0xCC]);
  expected.extend_from_slice(&1_u16.to_le_bytes());
  expected.extend_from_slice(&[0x11]);
  expected.extend_from_slice(&2_u16.to_le_bytes());
  expected.extend_from_slice(&[0x22, 0x33]);
  assert_eq!(key, expected);

  let paging_req = request(req.range_li.clone(), 64, 10);
  let paging_key = copr_cache_key(&paging_req)?;
  assert_eq!(paging_key.len(), expected.len() + 1);
  assert_eq!(paging_key.last().copied(), Some(1));
  // The exact page size is excluded from the key space.
  let wider = request(req.range_li.clone(), 128, 10);
  assert_eq!(paging_key, copr_cache_key(&wider)?);
  assert_ne!(key, paging_key);

  let mut bad_tp = req.clone();
  bad_tp.tp = 300;
  assert!(copr_cache_key(&bad_tp).is_err());

  let mut bad_range = req.clone();
  bad_range.range_li = vec![key_range(&vec![0_u8; 70_000], &[])];
  assert!(copr_cache_key(&bad_range).is_err());
  Ok(())
}

#[test]
fn second_request_hits_and_replaces_response_data_and_page_range() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let mut first = request(vec![key_range(b"a", b"z")], 64, 100);
  let probe = cache.prepare(&mut first, 11);
  assert!(probe.is_active());
  assert!(!probe.has_candidate());
  assert_eq!(first.cache_if_match_version, 0);
  let mut resp = response(b"cached", true, 9, Some(key_range(b"m", b"p")));
  let stat = cache.finish(&probe, 11, &mut resp)?;
  assert_eq!(stat.miss, 1);
  assert_eq!(stat.write_byte, 6);
  assert_eq!(cache.len(), 1);

  let mut second = request(vec![key_range(b"a", b"z")], 64, 100);
  let probe = cache.prepare(&mut second, 11);
  assert!(probe.has_candidate());
  assert_eq!(second.cache_if_match_version, 9);
  let mut resp = coprocessor::Response {
    data: b"fresh".to_vec(),
    is_cache_hit: true,
    range: Some(key_range(b"x", b"y")),
    ..coprocessor::Response::default()
  };
  let stat = cache.finish(&probe, 11, &mut resp)?;
  assert_eq!(stat.hit, 1);
  assert_eq!(stat.read_byte, 6);
  assert_eq!(stat.keys_read, 7);
  assert_eq!(resp.data, b"cached");
  let range = resp.range.expect("cached page range must be restored");
  assert_eq!(range.start, b"m");
  assert_eq!(range.end, b"p");
  Ok(())
}

#[test]
fn non_paging_hit_keeps_the_wire_range() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let mut first = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut first, 11);
  let mut resp = response(b"cached", true, 9, Some(key_range(b"m", b"p")));
  cache.finish(&probe, 11, &mut resp)?;

  let mut second = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut second, 11);
  let mut resp = coprocessor::Response {
    data: Vec::new(),
    is_cache_hit: true,
    range: Some(key_range(b"x", b"y")),
    ..coprocessor::Response::default()
  };
  cache.finish(&probe, 11, &mut resp)?;
  let range = resp.range.expect("wire range must stay untouched");
  assert_eq!(range.start, b"x");
  assert_eq!(range.end, b"y");
  Ok(())
}

#[test]
fn region_timestamp_and_version_mismatches_are_misses() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let mut first = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut first, 11);
  let mut resp = response(b"cached", true, 9, None);
  cache.finish(&probe, 11, &mut resp)?;

  // Region mismatch.
  let mut other_region = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut other_region, 12);
  assert!(!probe.has_candidate());
  assert_eq!(other_region.cache_if_match_version, 0);

  // Snapshot older than the cached timestamp.
  let mut older = request(vec![key_range(b"a", b"z")], 0, 99);
  let probe = cache.prepare(&mut older, 11);
  assert!(!probe.has_candidate());
  assert_eq!(older.cache_if_match_version, 0);

  // A newer snapshot may reuse the entry.
  let mut newer = request(vec![key_range(b"a", b"z")], 0, 101);
  let probe = cache.prepare(&mut newer, 11);
  assert!(probe.has_candidate());
  assert_eq!(newer.cache_if_match_version, 9);

  // A new region data version replaces the stale entry.
  let mut refresh = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut refresh, 11);
  let mut resp = response(b"new", true, 10, None);
  cache.finish(&probe, 11, &mut resp)?;
  let mut next = request(vec![key_range(b"a", b"z")], 0, 100);
  let probe = cache.prepare(&mut next, 11);
  assert_eq!(next.cache_if_match_version, 10);
  assert_eq!(probe.key(), Some(copr_cache_key(&next)?.as_slice()));
  Ok(())
}

#[test]
fn admission_and_store_batch_flags_are_enforced() -> TestResult {
  let mut cache = CoprCache::new(CoprCacheCfg {
    max_range_cnt: 1,
    ..cache_cfg()
  });
  let mut too_many = request(vec![key_range(b"a", b"b"), key_range(b"c", b"d")], 0, 10);
  let probe = cache.prepare(&mut too_many, 1);
  assert!(!probe.is_active());
  assert!(!too_many.is_cache_enabled);
  assert_eq!(too_many.cache_if_match_version, 0);

  let mut batched = request(vec![key_range(b"a", b"z")], 0, 10);
  batched.task_li.push(coprocessor::StoreBatchTask::default());
  let probe = cache.prepare(&mut batched, 1);
  assert!(!probe.is_active());
  assert!(!batched.is_cache_enabled);

  // Oversized, empty, fast or non-cacheable responses are not stored.
  for resp in [
    response(&vec![0_u8; 70_000], true, 1, None),
    response(&[], true, 1, None),
    response(b"x", true, 1, None),
    response(b"x", false, 1, None),
    response(b"x", true, 0, None),
  ] {
    let mut req = request(vec![key_range(b"a", b"z")], 0, 10);
    let probe = cache.prepare(&mut req, 1);
    let mut resp = resp;
    if resp.exec_detail_v2.is_some() && resp.data == b"x" {
      resp.exec_detail_v2 = detail(1, 0);
    }
    let stat = cache.finish(&probe, 1, &mut resp)?;
    if stat.miss == 1 {
      assert_eq!(cache.len(), 0);
    }
  }
  Ok(())
}

#[test]
fn paging_range_outside_request_is_not_a_hit_candidate() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let value = CoprCacheValue {
    data: Rc::from(b"cached".as_slice()),
    timestamp: 10,
    region_id: 1,
    region_data_version: 5,
    keys_read: 1,
    page_range: Some(CoprCachePageRange {
      start: b"a".to_vec(),
      end: b"z".to_vec(),
    }),
  };
  let mut first = request(vec![key_range(b"m", b"n")], 64, 10);
  let key = copr_cache_key(&first)?;
  cache.insert(&key, value);
  let probe = cache.prepare(&mut first, 1);
  assert!(!probe.has_candidate());
  assert_eq!(first.cache_if_match_version, 0);

  // A server hit without a matching candidate is rejected.
  let mut resp = coprocessor::Response {
    is_cache_hit: true,
    ..coprocessor::Response::default()
  };
  assert!(cache.finish(&probe, 1, &mut resp).is_err());
  Ok(())
}

#[test]
fn lru_eviction_is_bounded_and_reports_counters() -> TestResult {
  let entry_byte = 128;
  let cfg = CoprCacheCfg {
    capacity_byte: 1024,
    max_result_byte: 512,
    max_range_cnt: 0,
    min_process_ms: 0,
  };
  let mut cache = CoprCache::new(cfg);
  let value = |tag: u8| CoprCacheValue {
    data: Rc::from(vec![tag; entry_byte].as_slice()),
    timestamp: 1,
    region_id: 1,
    region_data_version: 1,
    keys_read: 0,
    page_range: None,
  };
  for tag in 0..4 {
    let key = [tag];
    cache.insert(&key, value(tag));
  }
  assert_eq!(cache.len(), 4);
  // Touch the first entry so the second becomes the least recently used.
  assert!(cache.lookup(&[0]).is_some());
  cache.insert(&[4], value(4));
  assert!(cache.used_byte() <= cfg.capacity_byte);
  assert!(
    cache.lookup(&[1]).is_none(),
    "least recently used entry must be evicted"
  );
  assert!(cache.lookup(&[0]).is_some());
  let stat = cache.stat();
  assert_eq!(stat.write_byte, (entry_byte as u64) * 5);
  assert!(stat.evict >= 1);
  Ok(())
}

#[test]
fn disabled_cache_clears_request_flags() -> TestResult {
  let mut cache = CoprCache::new(CoprCacheCfg::DISABLED);
  let mut req = request(vec![key_range(b"a", b"z")], 0, 10);
  let probe = cache.prepare(&mut req, 1);
  assert!(!probe.is_active());
  assert!(!req.is_cache_enabled);
  assert_eq!(req.cache_if_match_version, 0);
  let mut resp = response(b"data", true, 1, None);
  let stat = cache.finish(&probe, 1, &mut resp)?;
  assert!(stat.is_zero());
  assert!(cache.is_empty());
  Ok(())
}

#[test]
fn cache_rejects_response_without_a_matching_entry() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let mut req = request(vec![key_range(b"a", b"z")], 0, 10);
  let probe = cache.prepare(&mut req, 1);
  let mut resp = coprocessor::Response {
    is_cache_hit: true,
    ..coprocessor::Response::default()
  };
  assert!(cache.finish(&probe, 1, &mut resp).is_err());
  Ok(())
}

#[test]
fn mock_backend_skips_the_second_dag_on_a_cache_hit() -> TestResult {
  let mut cache = CoprCache::new(cache_cfg());
  let mut dag_exec_cnt = 0_u32;
  let run = |cache: &mut CoprCache,
             dag_exec_cnt: &mut u32,
             req: &mut coprocessor::Request|
   -> Result<coprocessor::Response, anydb_kv::KvError> {
    let probe = cache.prepare(req, 7);
    let mut resp = if req.is_cache_enabled && req.cache_if_match_version == 5 {
      coprocessor::Response {
        is_cache_hit: true,
        ..coprocessor::Response::default()
      }
    } else {
      *dag_exec_cnt += 1;
      response(b"rows", true, 5, Some(key_range(b"b", b"c")))
    };
    cache.finish(&probe, 7, &mut resp)?;
    Ok(resp)
  };

  let mut first = request(vec![key_range(b"a", b"z")], 64, 100);
  let first_resp = run(&mut cache, &mut dag_exec_cnt, &mut first)?;
  assert_eq!(first_resp.data, b"rows");
  assert_eq!(dag_exec_cnt, 1);
  assert!(!first_resp.is_cache_hit);

  let mut second = request(vec![key_range(b"a", b"z")], 64, 100);
  let second_resp = run(&mut cache, &mut dag_exec_cnt, &mut second)?;
  assert_eq!(dag_exec_cnt, 1, "the second DAG must not execute on a hit");
  assert!(second_resp.is_cache_hit);
  assert_eq!(second_resp.data, first_resp.data);
  let range = second_resp.range.expect("cached page range");
  assert_eq!(range.start, b"b");
  assert_eq!(range.end, b"c");
  Ok(())
}

fn dag_request_with_exec(exec_tp: ExecType) -> coprocessor::Request {
  let dag = DagRequest {
    executor_li: vec![
      Executor {
        tp: ExecType::TypeTableScan as i32,
        ..Executor::default()
      },
      Executor {
        tp: exec_tp as i32,
        ..Executor::default()
      },
    ],
    ..DagRequest::default()
  };
  coprocessor::Request {
    tp: anydb_kv::REQ_TYPE_DAG,
    data: dag.encode_to_vec(),
    range_li: vec![key_range(b"a", b"z")],
    is_cache_enabled: true,
    cache_if_match_version: 0,
    start_ts: 100,
    paging_size: 0,
    ..coprocessor::Request::default()
  }
}

fn fast_response(data: &[u8], process_ns: u64, version: u64) -> coprocessor::Response {
  coprocessor::Response {
    data: data.to_vec(),
    is_cache_hit: false,
    cache_last_version: version,
    can_be_cached: true,
    exec_detail_v2: Some(Box::new(ExecDetailsV2 {
      scan_detail_v2: Some(ScanDetailV2 {
        processed_version: 12,
        ..ScanDetailV2::default()
      }),
      write_detail: None,
      time_detail_v2: Some(TimeDetailV2 {
        process_wall_time_ns: process_ns,
        ..TimeDetailV2::default()
      }),
    })),
    ..coprocessor::Response::default()
  }
}

#[test]
fn small_partial_agg_enters_cache_below_default_min_process_ms() -> TestResult {
  for exec_tp in [ExecType::TypeAggregation, ExecType::TypeStreamAgg] {
    let mut cache = CoprCache::new(CoprCacheCfg::DEFAULT);
    let mut req = dag_request_with_exec(exec_tp);
    let probe = cache.prepare(&mut req, 21);
    assert!(probe.is_active());
    let mut resp = fast_response(b"agg-sum-42", 500_000, 9);
    let stat = cache.finish(&probe, 21, &mut resp)?;
    assert_eq!(stat.miss, 1);
    assert_eq!(stat.write_byte, 10);
    assert_eq!(cache.len(), 1);

    let mut hit_req = dag_request_with_exec(exec_tp);
    let hit_probe = cache.prepare(&mut hit_req, 21);
    assert!(hit_probe.has_candidate());
    assert_eq!(hit_req.cache_if_match_version, 9);
    let mut hit_resp = coprocessor::Response {
      is_cache_hit: true,
      ..coprocessor::Response::default()
    };
    let hit_stat = cache.finish(&hit_probe, 21, &mut hit_resp)?;
    assert_eq!(hit_stat.hit, 1);
    assert_eq!(hit_resp.data, b"agg-sum-42");
  }
  Ok(())
}

#[test]
fn large_agg_and_fast_non_agg_still_respect_min_process_ms() -> TestResult {
  let mut cache = CoprCache::new(CoprCacheCfg::DEFAULT);
  // Large partial agg (> 512 KiB) taking 2 ms (< 5 ms) must not be cached.
  let mut large_req = dag_request_with_exec(ExecType::TypeAggregation);
  let large_probe = cache.prepare(&mut large_req, 22);
  let mut large_resp = fast_response(&vec![7_u8; 512 * 1024 + 1], 2_000_000, 11);
  let stat = cache.finish(&large_probe, 22, &mut large_resp)?;
  assert_eq!(stat.miss, 1);
  assert_eq!(cache.len(), 0);

  // Oversized TopN (> 64 KiB) taking 2 ms (< 5 ms) must not be cached.
  let mut large_topn_req = dag_request_with_exec(ExecType::TypeTopN);
  let large_topn_probe = cache.prepare(&mut large_topn_req, 24);
  let mut large_topn_resp = fast_response(&vec![8_u8; 64 * 1024 + 1], 2_000_000, 13);
  let stat = cache.finish(&large_topn_probe, 24, &mut large_topn_resp)?;
  assert_eq!(stat.miss, 1);
  assert_eq!(cache.len(), 0);

  // Small non-agg table scan taking 2 ms (< 5 ms) must not be cached.
  let mut scan_req = dag_request_with_exec(ExecType::TypeSelection);
  let scan_probe = cache.prepare(&mut scan_req, 23);
  let mut scan_resp = fast_response(b"row", 2_000_000, 12);
  let stat = cache.finish(&scan_probe, 23, &mut scan_resp)?;
  assert_eq!(stat.miss, 1);
  assert_eq!(cache.len(), 0);
  Ok(())
}

#[test]
fn small_topn_enters_cache_below_default_min_process_ms() -> TestResult {
  let mut cache = CoprCache::new(CoprCacheCfg::DEFAULT);
  let mut req = dag_request_with_exec(ExecType::TypeTopN);
  let probe = cache.prepare(&mut req, 25);
  assert!(probe.is_active());
  let mut resp = fast_response(&vec![3_u8; 8 * 1024], 500_000, 14);
  let stat = cache.finish(&probe, 25, &mut resp)?;
  assert_eq!(stat.miss, 1);
  assert_eq!(stat.write_byte, 8 * 1024);
  assert_eq!(cache.len(), 1);

  let mut hit_req = dag_request_with_exec(ExecType::TypeTopN);
  let hit_probe = cache.prepare(&mut hit_req, 25);
  assert!(hit_probe.has_candidate());
  assert_eq!(hit_req.cache_if_match_version, 14);
  let mut hit_resp = coprocessor::Response {
    is_cache_hit: true,
    ..coprocessor::Response::default()
  };
  let hit_stat = cache.finish(&hit_probe, 25, &mut hit_resp)?;
  assert_eq!(hit_stat.hit, 1);
  assert_eq!(hit_resp.data.len(), 8 * 1024);
  Ok(())
}

#[test]
fn wide_partial_agg_enters_cache_below_default_min_process_ms() -> TestResult {
  for exec_tp in [ExecType::TypeAggregation, ExecType::TypeStreamAgg] {
    let mut cache = CoprCache::new(CoprCacheCfg::DEFAULT);
    let mut req = dag_request_with_exec(exec_tp);
    let probe = cache.prepare(&mut req, 26);
    assert!(probe.is_active());
    let data = vec![4_u8; 256 * 1024];
    let mut resp = fast_response(&data, 500_000, 15);
    let stat = cache.finish(&probe, 26, &mut resp)?;
    assert_eq!(stat.miss, 1);
    assert_eq!(stat.write_byte, 256 * 1024);
    assert_eq!(cache.len(), 1);

    let mut hit_req = dag_request_with_exec(exec_tp);
    let hit_probe = cache.prepare(&mut hit_req, 26);
    assert!(hit_probe.has_candidate());
    assert_eq!(hit_req.cache_if_match_version, 15);
    let mut hit_resp = coprocessor::Response {
      is_cache_hit: true,
      ..coprocessor::Response::default()
    };
    let hit_stat = cache.finish(&hit_probe, 26, &mut hit_resp)?;
    assert_eq!(hit_stat.hit, 1);
    assert_eq!(hit_resp.data.len(), 256 * 1024);
  }
  Ok(())
}

#[test]
fn small_partial_agg_strictly_respects_capacity_byte_budget() -> TestResult {
  let cfg = CoprCacheCfg {
    capacity_byte: 512,
    max_result_byte: 256,
    max_range_cnt: 0,
    min_process_ms: 5,
  };
  let mut cache = CoprCache::new(cfg);
  for region_id in 1_u64..=12 {
    let mut req = dag_request_with_exec(ExecType::TypeAggregation);
    let probe = cache.prepare(&mut req, region_id);
    let mut resp = fast_response(&[region_id as u8; 96], 200_000, region_id);
    cache.finish(&probe, region_id, &mut resp)?;
    assert!(
      cache.used_byte() <= cfg.capacity_byte,
      "cache used_byte {} exceeded capacity {}",
      cache.used_byte(),
      cfg.capacity_byte
    );
  }
  Ok(())
}

#[test]
fn compact_tier_survives_large_scan_flood_within_budget() -> TestResult {
  // 4 MiB shard budget => 1 MiB protected compact tier + 3 MiB large scan tier.
  let cfg = CoprCacheCfg {
    capacity_byte: 4 * 1024 * 1024,
    max_result_byte: 512 * 1024,
    max_range_cnt: 0,
    min_process_ms: 0,
  };
  let mut cache = CoprCache::new(cfg);

  let make_value = |data: Vec<u8>, version: u64| CoprCacheValue {
    data: Rc::from(data),
    timestamp: 100,
    region_id: 7,
    region_data_version: version,
    keys_read: 1,
    page_range: None,
  };

  // Seed compact agg entries including an exact 64 KiB boundary entry.
  let compact_cnt = 16_usize;
  let mut compact_keys = Vec::with_capacity(compact_cnt);
  for idx in 0..compact_cnt {
    let key = format!("compact-{idx:03}").into_bytes();
    let payload_len = if idx == 0 { 64 * 1024 } else { 16 * 1024 };
    cache.insert(&key, make_value(vec![idx as u8; payload_len], idx as u64 + 1));
    compact_keys.push((key, payload_len, idx as u8));
  }
  assert_eq!(cache.len(), compact_cnt);
  assert!(cache.used_byte() <= cfg.capacity_byte);

  // Flood with > 64 KiB scan responses totaling 4x the entire shard capacity.
  let large_len = 128 * 1024;
  let flood_cnt = (cfg.capacity_byte * 4) / large_len;
  for idx in 0..flood_cnt {
    let key = format!("large-{idx:05}").into_bytes();
    cache.insert(&key, make_value(vec![(idx % 251) as u8; large_len], 1000 + idx as u64));
    assert!(
      cache.used_byte() <= cfg.capacity_byte,
      "flood step {idx}: used_byte {} exceeded capacity {}",
      cache.used_byte(),
      cfg.capacity_byte
    );
  }

  // Every compact entry must remain a 100% hit.
  for (key, payload_len, tag) in &compact_keys {
    let hit = cache.lookup(key).expect("compact entry must survive large scan flood");
    assert_eq!(hit.data.len(), *payload_len);
    assert_eq!(hit.data[0], *tag);
  }
  // Oldest large scans must have been evicted while the newest remains resident.
  assert!(cache.lookup(b"large-00000").is_none());
  let last_large = format!("large-{:05}", flood_cnt - 1).into_bytes();
  assert!(cache.lookup(&last_large).is_some());
  assert!(cache.stat().evict > 0);
  assert!(cache.used_byte() <= cfg.capacity_byte);

  // Replacing a compact key with a large value (and back) never duplicates keys across tiers.
  let migrate_key = b"compact-001";
  let before_len = cache.len();
  cache.insert(migrate_key, make_value(vec![0xAA; 96 * 1024], 9001));
  assert!(cache.len() <= before_len);
  assert_eq!(cache.lookup(migrate_key).expect("migrated to large").data.len(), 96 * 1024);
  assert!(cache.used_byte() <= cfg.capacity_byte);

  let after_large_len = cache.len();
  cache.insert(migrate_key, make_value(vec![0xBB; 4 * 1024], 9002));
  assert!(cache.len() <= after_large_len);
  assert_eq!(cache.lookup(migrate_key).expect("migrated back to compact").data.len(), 4 * 1024);
  assert!(cache.used_byte() <= cfg.capacity_byte);
  Ok(())
}

#[test]
fn tiered_split_boundary_and_small_capacity_fallback() {
  let make_value = |len: usize, tag: u8| CoprCacheValue {
    data: Rc::from(vec![tag; len]),
    timestamp: 1,
    region_id: 1,
    region_data_version: 1,
    keys_read: 0,
    page_range: None,
  };

  // Exact 2 * 64 KiB boundary activates two tiers: 32 KiB compact + 96 KiB large.
  let tiered_cfg = CoprCacheCfg {
    capacity_byte: 2 * 64 * 1024,
    max_result_byte: 90 * 1024,
    max_range_cnt: 0,
    min_process_ms: 0,
  };
  let mut tiered = CoprCache::new(tiered_cfg);
  tiered.insert(b"agg", make_value(4 * 1024, 1));
  for idx in 0_u8..8 {
    tiered.insert(&[b'L', idx], make_value(80 * 1024, idx));
    assert!(tiered.used_byte() <= tiered_cfg.capacity_byte);
  }
  assert!(tiered.lookup(b"agg").is_some());
  assert!(tiered.lookup(&[b'L', 0]).is_none());
  assert!(tiered.lookup(&[b'L', 7]).is_some());

  // Below 2 * 64 KiB degrades cleanly to a single tier sharing the full capacity.
  let small_cfg = CoprCacheCfg {
    capacity_byte: 2 * 64 * 1024 - 1,
    max_result_byte: 80 * 1024,
    max_range_cnt: 0,
    min_process_ms: 0,
  };
  let mut small = CoprCache::new(small_cfg);
  // Four 24 KiB entries (96 KiB) fit in single tier (> 25% = 32 KiB).
  for idx in 0_u8..4 {
    small.insert(&[b's', idx], make_value(24 * 1024, idx));
  }
  assert_eq!(small.len(), 4);
  assert!(small.used_byte() <= small_cfg.capacity_byte);
  // A large entry may evict compact entries when degraded to single tier.
  small.insert(b"big", make_value(80 * 1024, 9));
  assert!(small.used_byte() <= small_cfg.capacity_byte);
  assert!(small.lookup(b"big").is_some());
  assert!(small.lookup(&[b's', 0]).is_none());
}
