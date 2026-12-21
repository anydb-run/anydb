//! Region route mesh L1/L2 cache and coalescing tests migrated from inline module.

use std::{
  cell::Cell,
  collections::BTreeMap,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv::{
  DEFAULT_REGION_CAPACITY, KvError, KvResult, L2Entry, L2RouteCache, LocalRegionCache,
  MESH_L1_REGION_CAPACITY, MESH_L2_SHARD_CAPACITY, RouteQuerySource, build_region_mesh_test,
};
use anydb_kv_proto::{metapb, pdpb};
use anydb_base::TimeoutBudget;
use anydb_tuple::encode_memcmp;
use hio::{sync::AbortSource, try_spawn_local};
use ihash::IHasher;
use std::hash::Hasher;

fn entry(id: u64, start: &[u8], end: &[u8], version: u64) -> L2Entry {
  let mut start_key = Vec::new();
  if !start.is_empty() {
    encode_memcmp(start, &mut start_key);
  }
  let mut end_key = Vec::new();
  if !end.is_empty() {
    encode_memcmp(end, &mut end_key);
  }
  L2Entry {
    id,
    start: start.to_vec(),
    end: end.to_vec(),
    raw: pdpb::RegionResponse {
      region: Some(metapb::Region {
        id,
        start_key,
        end_key,
        region_epoch: Some(metapb::RegionEpoch {
          conf_ver: 1,
          version,
        }),
        peer_li: Vec::new(),
        ..Default::default()
      }),
      leader: Some(metapb::Peer {
        id,
        store_id: id,
        ..Default::default()
      }),
      down_peer_li: Vec::new(),
      pending_peer_li: Vec::new(),
      bucket: None,
    },
  }
}

fn key(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

#[test]
fn l2_lookup_reuses_region_and_split_evicts_old() {
  let mut cache = L2RouteCache::new(8);
  cache.insert_entry(entry(1, b"a", b"z", 1));
  let req = pdpb::QueryRegionRequest {
    key_li: vec![key(b"m")],
    ..Default::default()
  };
  let resp = cache.lookup(&req).expect("hit");
  assert_eq!(resp.key_id_map, vec![1]);
  cache.invalidate_range(b"a", b"z");
  assert!(cache.lookup(&req).is_none());
  let split_a = entry(2, b"a", b"m", 2);
  let split_b = entry(3, b"m", b"z", 2);
  cache.insert_entry(split_a);
  cache.insert_entry(split_b);
  let left = cache
    .lookup(&pdpb::QueryRegionRequest {
      key_li: vec![key(b"b")],
      ..Default::default()
    })
    .expect("left");
  let right = cache
    .lookup(&pdpb::QueryRegionRequest {
      key_li: vec![key(b"x")],
      ..Default::default()
    })
    .expect("right");
  assert_eq!(left.key_id_map, vec![2]);
  assert_eq!(right.key_id_map, vec![3]);
  assert_eq!(cache.entry_len_for_test(), 2);
}

#[test]
fn node_route_memory_drops_over_four_times_at_64_cores() {
  let old_total = DEFAULT_REGION_CAPACITY.saturating_mul(64);
  let new_total = DEFAULT_REGION_CAPACITY
    + (MESH_L1_REGION_CAPACITY + MESH_L2_SHARD_CAPACITY).saturating_mul(64);
  assert!(
    new_total.saturating_mul(4) <= old_total,
    "new={new_total} old={old_total}"
  );
}

#[test]
fn l2_capacity_stays_bounded() {
  let mut cache = L2RouteCache::new(2);
  cache.insert_entry(entry(1, b"a", b"b", 1));
  cache.insert_entry(entry(2, b"b", b"c", 1));
  cache.insert_entry(entry(3, b"c", b"d", 1));
  assert_eq!(cache.entry_len_for_test(), 2);
}

#[derive(Clone)]
struct FakeQuery {
  calls: Rc<Cell<u32>>,
  next_id: Rc<Cell<u64>>,
}

impl RouteQuerySource for FakeQuery {
  fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<pdpb::QueryRegionResponse>> {
    let calls = Rc::clone(&self.calls);
    let next_id = Rc::clone(&self.next_id);
    async move {
      calls.set(calls.get().saturating_add(1));
      hio::yield_now().await;
      let id = next_id.get();
      next_id.set(id.saturating_add(1));
      let mut regions_by_id = BTreeMap::new();
      regions_by_id.insert(
        id,
        pdpb::RegionResponse {
          region: Some(metapb::Region {
            id,
            region_epoch: Some(metapb::RegionEpoch {
              conf_ver: 1,
              version: id,
            }),
            ..Default::default()
          }),
          leader: Some(metapb::Peer {
            id,
            store_id: 1,
            ..Default::default()
          }),
          ..Default::default()
        },
      );
      Ok(pdpb::QueryRegionResponse {
        key_id_map: vec![id; req.key_li.len()],
        prev_key_id_map: vec![id; req.prev_key_li.len()],
        regions_by_id,
        ..Default::default()
      })
    }
  }
}

#[test]
fn node_mesh_coalesces_cold_query_and_invalidates_split() -> KvResult<()> {
  let rt = hio::Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let (service, handles, shard_aborts) = build_region_mesh_test(4, 16)?;
    let calls = Rc::new(Cell::new(0_u32));
    let source = FakeQuery {
      calls: Rc::clone(&calls),
      next_id: Rc::new(Cell::new(1_u64)),
    };
    let service_abort = AbortSource::new();
    let service_task = try_spawn_local(service.run(source, service_abort.token()))
      .map_err(|_| KvError::RegionError("spawn service"))?;
    let req = pdpb::QueryRegionRequest {
      key_li: vec![key(b"m")],
      ..Default::default()
    };
    let mut task_li = Vec::new();
    for handle in &handles {
      let handle = Rc::clone(handle);
      let req = req.clone();
      task_li.push(
        try_spawn_local(async move {
          handle
            .query_region_with(req, TimeoutBudget::empty())
            .await
        })
        .map_err(|_| KvError::RegionError("spawn query"))?,
      );
    }
    for task in task_li {
      let resp = task.await.map_err(|_| KvError::RegionError("join"))??;
      assert_eq!(resp.key_id_map, vec![1]);
    }
    assert_eq!(calls.get(), 1, "cold same-key batch must reach PD once");

    let mut l1 = LocalRegionCache::new_with_mesh(8, Some(Rc::clone(&handles[0])));
    l1.invalidate_range(b"a", b"z");
    let resp = handles[0]
      .query_region_with(req.clone(), TimeoutBudget::empty())
      .await?;
    assert_eq!(resp.key_id_map, vec![2], "split invalidation must refresh");
    assert_eq!(calls.get(), 2);

    let expired = TimeoutBudget::new(
      Some(Instant::now() - Duration::from_millis(1)),
      None,
      None,
    );
    let err = handles[1]
      .query_region_with(req, expired)
      .await
      .expect_err("expired query must cancel");
    assert!(matches!(err, KvError::Timeout(_)));
    service_abort.abort();
    service_task.cancel();
    for abort in shard_aborts {
      abort.abort();
    }
    Ok(())
  })
}

#[test]
fn l2_cross_id_stale_parent_never_overwrites_newer_child() {
  let mut cache = L2RouteCache::new(8);
  cache.insert_entry(entry(11, b"b", b"c", 2));
  cache.insert_entry(entry(10, b"a", b"c", 1));
  let resp = cache
    .lookup(&pdpb::QueryRegionRequest {
      key_li: vec![key(b"b")],
      ..Default::default()
    })
    .expect("child must remain");
  assert_eq!(resp.key_id_map, vec![11]);
  assert!(
    cache
      .lookup(&pdpb::QueryRegionRequest {
        key_li: vec![key(b"a")],
        ..Default::default()
      })
      .is_none(),
    "stale parent must not resurrect [a, b)"
  );
  cache.insert_entry(entry(10, b"a", b"c", 3));
  let resp = cache
    .lookup(&pdpb::QueryRegionRequest {
      key_li: vec![key(b"b")],
      ..Default::default()
    })
    .expect("newer parent replaces children");
  assert_eq!(resp.key_id_map, vec![10]);
  assert_eq!(cache.entry_len_for_test(), 1);
}

#[test]
fn l2_lru_keeps_recently_used_low_key() {
  let mut cache = L2RouteCache::new(3);
  cache.insert_entry(entry(1, b"a", b"b", 1));
  cache.insert_entry(entry(2, b"b", b"c", 1));
  cache.insert_entry(entry(3, b"c", b"d", 1));
  assert!(
    cache
      .lookup(&pdpb::QueryRegionRequest {
        key_li: vec![key(b"a")],
        ..Default::default()
      })
      .is_some()
  );
  cache.insert_entry(entry(4, b"d", b"e", 1));
  assert_eq!(cache.entry_len_for_test(), 3);
  assert!(
    cache
      .lookup(&pdpb::QueryRegionRequest {
        key_li: vec![key(b"a")],
        ..Default::default()
      })
      .is_some(),
    "recently used low-key entry must survive eviction"
  );
  assert!(
    cache
      .lookup(&pdpb::QueryRegionRequest {
        key_li: vec![key(b"b")],
        ..Default::default()
      })
      .is_none(),
    "least recently used entry is evicted instead of pop_first"
  );
}

#[test]
fn l2_need_bucket_skips_region_without_bucket() {
  let mut cache = L2RouteCache::new(4);
  cache.insert_entry(entry(1, b"a", b"b", 1));
  let plain = pdpb::QueryRegionRequest {
    key_li: vec![key(b"a")],
    ..Default::default()
  };
  assert!(cache.lookup(&plain).is_some());
  let with_bucket = pdpb::QueryRegionRequest {
    key_li: vec![key(b"a")],
    need_bucket: true,
    ..Default::default()
  };
  assert!(cache.lookup(&with_bucket).is_none());
}


fn shard_owner(worker_cnt: usize, raw_key: &[u8]) -> usize {
  let encoded = key(raw_key);
  let mut hasher = IHasher::new();
  hasher.write(&encoded);
  usize::try_from(hasher.finish() % (worker_cnt as u64)).unwrap_or(0)
}

#[test]
fn broadcast_range_invalidates_every_shard() -> KvResult<()> {
  let rt = hio::Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let (service, handles, shard_aborts) = build_region_mesh_test(4, 16)?;
    let calls = Rc::new(Cell::new(0_u32));
    let source = FakeQuery {
      calls: Rc::clone(&calls),
      next_id: Rc::new(Cell::new(1_u64)),
    };
    let service_abort = AbortSource::new();
    let service_task = try_spawn_local(service.run(source, service_abort.token()))
      .map_err(|_| KvError::RegionError("spawn service"))?;
    let mut key_li = Vec::new();
    let mut seen = [false; 4];
    for idx in 0..4096_u32 {
      let raw = format!("all_shard_key_{idx}");
      let owner = shard_owner(4, raw.as_bytes());
      if !seen[owner] {
        seen[owner] = true;
        key_li.push(raw.into_bytes());
      }
      if seen.iter().all(|flag| *flag) {
        break;
      }
    }
    assert!(seen.iter().all(|flag| *flag), "need one key per shard");
    let mut before = Vec::new();
    for raw in &key_li {
      let resp = handles[0]
        .query_region_with(
          pdpb::QueryRegionRequest {
            key_li: vec![key(raw)],
            ..Default::default()
          },
          TimeoutBudget::empty(),
        )
        .await?;
      before.push(resp.key_id_map[0]);
    }
    let mut l1 = LocalRegionCache::new_with_mesh(8, Some(Rc::clone(&handles[0])));
    l1.invalidate_range(b"all_shard_key_", b"all_shard_key_z");
    for (idx, raw) in key_li.iter().enumerate() {
      let resp = handles[0]
        .query_region_with(
          pdpb::QueryRegionRequest {
            key_li: vec![key(raw)],
            ..Default::default()
          },
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(
        resp.key_id_map[0] > before[idx],
        "shard {} must observe range invalidation",
        shard_owner(4, raw)
      );
    }
    service_abort.abort();
    service_task.cancel();
    for abort in shard_aborts {
      abort.abort();
    }
    Ok(())
  })
}
