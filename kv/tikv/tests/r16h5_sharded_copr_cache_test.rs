//! Sharded lock-free coprocessor cache quota, routing and cross-core hit tests.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{error, thread::Builder};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprCache, CoprCacheCfg, KeyspaceCodec, REQ_TYPE_DAG, TiKvClient, copr_cache_key,
};
use anydb_kv_proto::{
  coprocessor,
  kvrpcpb::{ExecDetailsV2, ScanDetailV2, TimeDetailV2},
};
use hio::{MockRuntime, chan::mpmc};
use ihash::{HashSet, HashSetExt};
use mock::mock_pair;
use support::shared_test_transport;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn make_req(payload: &[u8], start_ts: u64, paging_size: u64) -> coprocessor::Request {
  coprocessor::Request {
    tp: REQ_TYPE_DAG,
    data: payload.to_vec(),
    range_li: vec![coprocessor::KeyRange {
      start: b"a".to_vec(),
      end: b"z".to_vec(),
    }],
    is_cache_enabled: true,
    cache_if_match_version: 0,
    start_ts,
    paging_size,
    ..coprocessor::Request::default()
  }
}

fn make_resp(data: &[u8], version: u64, process_ms: u64) -> coprocessor::Response {
  coprocessor::Response {
    data: data.to_vec(),
    is_cache_hit: false,
    cache_last_version: version,
    can_be_cached: true,
    exec_detail_v2: Some(Box::new(ExecDetailsV2 {
      scan_detail_v2: Some(ScanDetailV2 {
        processed_version: 42,
        ..ScanDetailV2::default()
      }),
      write_detail: None,
      time_detail_v2: Some(TimeDetailV2 {
        process_wall_time_ns: process_ms.saturating_mul(1_000_000),
        ..TimeDetailV2::default()
      }),
    })),
    ..coprocessor::Response::default()
  }
}

fn make_client(rt: &MockRuntime, cfg: CoprCacheCfg) -> TestResult<TiKvClient> {
  let (client_io, _server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let transport = shared_test_transport(channel, 7).with_copr_cache_cfg(cfg);
  let ks = KeyspaceCodec::new(KeyspaceId::new(1)?, "pg_test");
  Ok(transport.client_for(ks))
}

#[test]
fn per_shard_budget_divides_node_quota_across_cores() {
  // 64 cores must split 256 MiB into 4 MiB per shard instead of 16 GiB total.
  let split_64 = CoprCacheCfg::DEFAULT.per_shard(64);
  assert_eq!(split_64.capacity_byte, 4 * 1024 * 1024);
  assert_eq!(split_64.max_result_byte, 4 * 1024 * 1024);
  assert!(split_64.is_active());

  // Single core keeps the full node budget.
  assert_eq!(CoprCacheCfg::DEFAULT.per_shard(1), CoprCacheCfg::DEFAULT);
  assert_eq!(CoprCacheCfg::DEFAULT.per_shard(0), CoprCacheCfg::DEFAULT);

  // Disabled stays disabled.
  assert_eq!(CoprCacheCfg::DISABLED.per_shard(8), CoprCacheCfg::DISABLED);
}

#[test]
fn shard_routing_is_deterministic_and_spreads_across_workers() -> TestResult {
  let mut hit_set = HashSet::new();
  for region_id in 1_u64..=32 {
    let req = make_req(&region_id.to_le_bytes(), 10, 0);
    let key = copr_cache_key(&req)?;
    let shard = CoprCache::shard_of(region_id, &key, 4);
    assert!(shard < 4);
    assert_eq!(shard, CoprCache::shard_of(region_id, &key, 4));
    assert_eq!(CoprCache::shard_of(region_id, &key, 1), 0);
    hit_set.insert(shard);
  }
  assert_eq!(hit_set.len(), 4, "keys should span all 4 shards");
  Ok(())
}

#[test]
fn cross_core_mesh_hits_100_percent_without_duplicating_entries() -> TestResult {
  const WORKER_CNT: usize = 4;
  let total_cfg = CoprCacheCfg {
    capacity_byte: 4 * 64 * 1024,
    max_result_byte: 16 * 1024,
    max_range_cnt: 4,
    min_process_ms: 5,
  };
  let installer_li = TiKvClient::build_copr_cache_mesh(total_cfg, WORKER_CNT)?;
  let slot_li: Vec<_> = installer_li
    .into_iter()
    .map(|install| {
      let (tx, rx) = mpmc::one_async();
      let _ = tx.try_send(install);
      rx
    })
    .collect();
  let (warmed_tx, warmed_rx) = mpmc::bounded_async::<()>(WORKER_CNT);
  let (checked_tx, checked_rx) = mpmc::bounded_async::<()>(WORKER_CNT);
  let (stop_tx, stop_rx) = mpmc::bounded_async::<()>(WORKER_CNT);
  let (count_tx, count_rx) = mpmc::bounded_async::<(usize, usize)>(WORKER_CNT);

  let mut handle_li = Vec::with_capacity(WORKER_CNT);
  for (core, install_rx) in slot_li.into_iter().enumerate() {
    let warmed_tx = warmed_tx.clone();
    let warmed_rx = warmed_rx.clone();
    let checked_tx = checked_tx.clone();
    let checked_rx = checked_rx.clone();
    let stop_tx = stop_tx.clone();
    let stop_rx = stop_rx.clone();
    let count_tx = count_tx.clone();
    let jh = Builder::new()
      .name(format!("copr-cache-worker-{core}"))
      .spawn(move || -> Result<(), String> {
        let rt = MockRuntime::new().map_err(|err| err.to_string())?;
        let rt_ref = &rt;
        rt.block_on(async move {
          let install = install_rx
            .try_recv()
            .map_err(|err| format!("missing installer for core {core}: {err}"))?;
          install();
          let client = make_client(rt_ref, total_cfg).map_err(|err| err.to_string())?;
          if client.copr_cache_cfg() != Some(total_cfg) {
            return Err(String::from("node config mismatch"));
          }
          if client.copr_cache_shard_cfg() != Some(total_cfg.per_shard(WORKER_CNT)) {
            return Err(String::from("shard quota was not divided by worker count"));
          }
          let region_li: Vec<u64> = (1..=16).collect();
          if core == 0 {
            for &region_id in &region_li {
              let payload = format!("plan-{region_id}");
              let mut req = make_req(payload.as_bytes(), 100, 0);
              let probe = client.probe_copr_cache(&mut req, region_id).await;
              let mut resp =
                make_resp(format!("rows-{region_id}").as_bytes(), 7 + region_id, 10);
              let stat = client
                .complete_copr_cache(&probe, region_id, &mut resp)
                .await
                .map_err(|err| err.to_string())?;
              if stat.miss != 1 {
                return Err(format!("expected cold miss for region {region_id}"));
              }
            }
            for _ in 1..WORKER_CNT {
              let _ = warmed_tx.send(()).await;
            }
          } else {
            let _ = warmed_rx.recv().await;
            // Every non-writer core must hit 100% across all regions through the mesh.
            for &region_id in &region_li {
              let payload = format!("plan-{region_id}");
              let mut req = make_req(payload.as_bytes(), 100, 0);
              let probe = client.probe_copr_cache(&mut req, region_id).await;
              if req.cache_if_match_version != 7 + region_id {
                return Err(format!(
                  "core {core} missed region {region_id}: got version {}",
                  req.cache_if_match_version
                ));
              }
              let mut resp = coprocessor::Response {
                is_cache_hit: true,
                ..coprocessor::Response::default()
              };
              let stat = client
                .complete_copr_cache(&probe, region_id, &mut resp)
                .await
                .map_err(|err| err.to_string())?;
              if stat.hit != 1 || resp.data != format!("rows-{region_id}").as_bytes() {
                return Err(format!(
                  "core {core} received wrong cached body for region {region_id}"
                ));
              }
            }
            // Older snapshot must miss even when cached on a remote shard.
            let mut stale_req = make_req(b"plan-1", 50, 0);
            let stale_probe = client.probe_copr_cache(&mut stale_req, 1).await;
            if stale_probe.has_candidate() || stale_req.cache_if_match_version != 0 {
              return Err(String::from(
                "stale snapshot reused a newer remote cache entry",
              ));
            }
            // Wrong region must miss even with identical plan payload.
            let mut wrong_region = make_req(b"plan-1", 100, 0);
            let wrong_probe = client.probe_copr_cache(&mut wrong_region, 999).await;
            if wrong_probe.has_candidate() || wrong_region.cache_if_match_version != 0 {
              return Err(String::from(
                "mismatched region reused a remote cache entry",
              ));
            }
            let _ = checked_tx.send(()).await;
          }
          if core == 0 {
            for _ in 1..WORKER_CNT {
              let _ = checked_rx.recv().await;
            }
            for _ in 1..WORKER_CNT {
              let _ = stop_tx.send(()).await;
            }
          } else {
            let _ = stop_rx.recv().await;
          }
          let local_len = client.copr_cache_local_len();
          let _ = count_tx.send((core, local_len)).await;
          TiKvClient::clear_copr_cache_shard();
          Ok::<_, String>(())
        })
      })?;
    handle_li.push(jh);
  }
  for jh in handle_li {
    jh.join().map_err(|_| "worker thread panicked")??;
  }
  let mut total_resident = 0_usize;
  for _ in 0..WORKER_CNT {
    let (_core, local_len) = count_rx.try_recv()?;
    total_resident += local_len;
  }
  assert_eq!(
    total_resident, 16,
    "each cached entry must reside in exactly one owning shard"
  );
  Ok(())
}

#[test]
fn single_core_mesh_degrades_to_local_direct_access() -> TestResult {
  let total_cfg = CoprCacheCfg {
    capacity_byte: 64 * 1024,
    max_result_byte: 16 * 1024,
    max_range_cnt: 4,
    min_process_ms: 5,
  };
  let mut installer_li = TiKvClient::build_copr_cache_mesh(total_cfg, 1)?;
  assert_eq!(installer_li.len(), 1);
  let install = installer_li.pop().ok_or("missing single-core installer")?;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    install();
    let client = make_client(&rt, total_cfg)?;
    assert_eq!(client.copr_cache_shard_cfg(), Some(total_cfg));
    let mut req = make_req(b"single", 100, 0);
    let probe = client.probe_copr_cache(&mut req, 3).await;
    assert!(!probe.is_remote());
    let mut resp = make_resp(b"ok", 9, 10);
    client.complete_copr_cache(&probe, 3, &mut resp).await?;
    let mut hit_req = make_req(b"single", 100, 0);
    let hit_probe = client.probe_copr_cache(&mut hit_req, 3).await;
    assert!(!hit_probe.is_remote());
    assert_eq!(hit_req.cache_if_match_version, 9);
    TiKvClient::clear_copr_cache_shard();
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}
