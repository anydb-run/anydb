//! Dual-layout activity directory, streaming scans and blind-overwrite flushing.

use core::{cell::Cell, slice};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  ACTIVE_SHARD_CNT, DAY_MS, Error, SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_ENGINE_DAILY,
  SYS_USAGE_ENGINE_HOURLY, TiKvUsageStore, UsageKey, UsageRollup, UsageRollupCfg, UsageRow,
  UsageStore, UsageTarget, active_bucket_key, active_shard, active_shard_range, decode_active_key,
  decode_engine_key, encode_value, engine_daily_key, org_retention_range, table_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn client(cluster: &MockCluster, name: &str) -> MockTiKvClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  MockTiKvClient::new(cluster.clone(), codec)
}

fn tikv_store() -> TiKvUsageStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let sys = client(&cluster, "anydb_sys");
  let pg = client(&cluster, "anydb_pg");
  TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg)
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  (TimeoutBudget::empty(), source.token())
}

fn slice(org_id: u64, bucket: u64, cpu_us: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    9,
    OrgId::new(org_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = bucket.saturating_mul(3_600_000);
  slice
}

fn engine_row(org_id: u64, bucket: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    OrgId::new(org_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: anydb_usage::engine_hourly_key(&key, bucket),
    value: KeyBuf::from_vec(encode_value(&slice(org_id, bucket, cpu_us)).expect("value")),
  }
}

fn daily_row(org_id: u64, day: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    OrgId::new(org_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  let mut value = slice(org_id, 0, cpu_us);
  value.window_start_ms = day.saturating_mul(DAY_MS);
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_daily_key(&key, day),
    value: KeyBuf::from_vec(encode_value(&value).expect("value")),
  }
}

#[test]
fn activity_directory_spreads_sixteen_shards_and_decodes_every_key() {
  let mut seen = [false; ACTIVE_SHARD_CNT];
  for org_id in 0..4_096_u64 {
    let shard = active_shard(org_id);
    assert!(usize::from(shard) < ACTIVE_SHARD_CNT);
    seen[usize::from(shard)] = true;
    let key = active_bucket_key(org_id, 11);
    assert_eq!(decode_active_key(&key), Some((org_id, 11)));
    assert_eq!(
      &key[anydb_tuple::PREFIX_LEN..anydb_tuple::PREFIX_LEN + 1],
      &[shard]
    );
    let range = active_shard_range(shard, 10, 12);
    assert!(range.contains(key.as_slice()));
    assert!(!active_shard_range(shard, 12, 20).contains(key.as_slice()));
  }
  assert!(seen.iter().all(|flag| *flag), "every shard must be used");
}

#[test]
fn streaming_scan_never_buffers_the_whole_range() {
  const ROW_CNT: u64 = 300;
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row_li: Vec<UsageRow> = (0..ROW_CNT)
      .map(|bucket| engine_row(5, bucket, bucket + 1))
      .collect();
    store
      .write_target(UsageTarget::Engine(EngineKind::Pg), &row_li, budget, &abort)
      .await
      .expect("seed rows");
    let calls = Cell::new(0_usize);
    let mut visited = 0_usize;
    store
      .scan_stream(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
        |_row| {
          calls.set(calls.get() + 1);
          visited += 1;
          Ok(())
        },
      )
      .await
      .expect("stream");
    assert_eq!(visited, usize::try_from(ROW_CNT).expect("row count"));
    assert_eq!(calls.get(), visited);

    let stop = store
      .scan_stream(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
        |_row| Err(Error::CorruptValue),
      )
      .await;
    assert!(matches!(stop, Err(Error::CorruptValue)));
  });
}

#[test]
fn activity_marker_replay_is_an_idempotent_put() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(5, 1),
      value: KeyBuf::new(),
    };
    store
      .write_target(UsageTarget::Sys, slice::from_ref(&row), budget, &abort)
      .await
      .expect("first marker");
    store
      .write_target(UsageTarget::Sys, slice::from_ref(&row), budget, &abort)
      .await
      .expect("replayed marker");
    let row_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_ACTIVE_BUCKET),
        budget,
        &abort,
      )
      .await
      .expect("activity scan");
    assert_eq!(row_li.len(), 1);
    assert!(row_li[0].value.is_empty());
  });
}

#[test]
fn expired_sweep_visits_only_orgs_in_the_activity_window() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    store
      .write_target(
        UsageTarget::Engine(EngineKind::Pg),
        &[
          engine_row(5, 1, 10),
          engine_row(5, 100, 20),
          engine_row(6, 1, 30),
          daily_row(5, 0, 40),
        ],
        budget,
        &abort,
      )
      .await
      .expect("seed engine rows");
    let active = UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(5, 1),
      value: KeyBuf::new(),
    };
    store
      .write_target(UsageTarget::Sys, &[active], budget, &abort)
      .await
      .expect("seed activity marker");

    let removed = store
      .sweep_expired([UsageTarget::Engine(EngineKind::Pg)], 0, 10, budget, &abort)
      .await
      .expect("sweep");
    assert_eq!(removed, 1);
    let left_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("rescan");
    assert_eq!(left_li.len(), 2);
    assert!(
      left_li.iter().any(|row| {
        anydb_usage::decode_engine_key(&row.key)
          .is_some_and(|(_, key, bucket)| key.org_id == 5 && bucket == 100)
      }),
      "the future bucket of an active org must survive"
    );
    assert!(
      left_li.iter().any(|row| {
        anydb_usage::decode_engine_key(&row.key)
          .is_some_and(|(_, key, bucket)| key.org_id == 6 && bucket == 1)
      }),
      "an inactive org is never scanned"
    );
    let active_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_ACTIVE_BUCKET),
        budget,
        &abort,
      )
      .await
      .expect("activity scan");
    assert!(active_li.is_empty());
    let daily_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_DAILY),
        budget,
        &abort,
      )
      .await
      .expect("daily rescan");
    assert_eq!(
      daily_li.len(),
      1,
      "a day that is not fully expired survives"
    );
    assert!(
      decode_engine_key(&daily_li[0].key)
        .is_some_and(|(table, key, day)| table == SYS_USAGE_ENGINE_DAILY
          && key.org_id == 5
          && day == 0)
    );
    let retention = org_retention_range(SYS_USAGE_ENGINE_HOURLY, 5, 10);
    assert!(retention.contains(engine_row(5, 9, 1).key.as_slice()));
    assert!(!retention.contains(engine_row(5, 10, 1).key.as_slice()));
  });
}

#[test]
fn high_water_marks_and_detail_degradation_keep_the_org_bill() -> anydb_usage::Result<()> {
  let high = UsageRollupCfg {
    realtime_cap: 1_024,
    recent_cap: 1_024,
    internal_cap: 1_024,
    max_pending_bucket: 100,
  };
  let mut rollup = UsageRollup::with_cfg(high)?;
  assert!(!rollup.pending_high_water());
  for org_id in 1..=49 {
    rollup.ingest(slice(org_id, 0, 1));
  }
  assert!(!rollup.pending_high_water());
  rollup.ingest(slice(50, 0, 1));
  assert!(rollup.pending_high_water());

  let tight = UsageRollupCfg {
    realtime_cap: 1_024,
    recent_cap: 1_024,
    internal_cap: 1_024,
    max_pending_bucket: 2,
  };
  let mut rollup = UsageRollup::with_cfg(tight)?;
  rollup.ingest(slice(1, 0, 10));
  rollup.ingest(slice(2, 0, 20));
  rollup.ingest(slice(3, 0, 30));
  assert_eq!(rollup.hourly_cnt(), 2, "detail is bounded");
  assert!(rollup.dropped_pending_cnt() > 0);
  assert_eq!(rollup.org_total(3).expect("org total").sql_cpu_us, 30);
  assert_eq!(rollup.org_total(1).expect("org total").sql_cpu_us, 10);
  assert_eq!(rollup.active_cnt(), 3);
  Ok(())
}
