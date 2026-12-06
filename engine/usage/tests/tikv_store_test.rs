//! TiKV usage store: multi-keyspace merge, idempotent replay and pagination.

use core::slice;
use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, TimeoutBudget, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_usage::{
  Error, FlushToken, MemoryUsageStore, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_TENANT_HOURLY,
  TiKvUsageStore, UsageFilter, UsageKey, UsageRollup, UsageRow, UsageStore, UsageTarget, channel,
  channel_with_id, decode_value, encode_value, engine_hourly_key, table_range,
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

fn slice(cpu_us: u64, window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    9,
    TenantId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = window_start_ms;
  slice
}

fn engine_row(bucket: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    TenantId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, bucket),
    value: encode_value(&slice(cpu_us, bucket.saturating_mul(3_600_000))).expect("encoded value"),
  }
}

async fn hourly_cpu(store: &TiKvUsageStore<MockTiKvClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(SYS_USAGE_ENGINE_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("scan");
  row_li
    .iter()
    .find(|row| {
      anydb_usage::decode_engine_key(&row.key)
        .is_some_and(|(table, _, found)| table == SYS_USAGE_ENGINE_HOURLY && found == bucket)
    })
    .map(|row| decode_value(&row.value).expect("value").sql_cpu_us)
}

#[test]
fn flush_merges_engine_and_sys_keyspace() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (sink, mut collector) = channel_with_id(8, 9, 7);
    sink.record_slice(slice(100, 1_000));
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("flush"),
      4
    );
    let sys_row_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_TENANT_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("sys scan");
    assert_eq!(sys_row_li.len(), 1);
    assert_eq!(hourly_cpu(&store, 0).await, Some(100));
  });
}

#[test]
fn same_token_replay_never_double_bills() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = engine_row(0, 10);
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("first merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    // Replaying the exact committed token is a no-op.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("idempotent replay");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    // A later token is a new logical delta and accumulates.
    let next = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 2,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        next,
        &[row],
        budget,
        &abort,
      )
      .await
      .expect("second merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(20));
  });
}

#[test]
fn repaired_table_range_scan_and_delete() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    // The catalog range is a real half-open interval, never `begin > end`.
    assert!(!range.is_empty());
    for (idx, cpu_us) in [10_u64, 20, 30].into_iter().enumerate() {
      let token = FlushToken {
        node_id: 9,
        boot_epoch: 7,
        seq: u64::try_from(idx).expect("index") + 1,
      };
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          &[engine_row(u64::try_from(idx).expect("index"), cpu_us)],
          budget,
          &abort,
        )
        .await
        .expect("merge page row");
    }
    let row_li = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("scan");
    assert_eq!(row_li.len(), 3);
    store
      .delete_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("delete");
    let row_li = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("rescan");
    assert!(row_li.is_empty());
  });
}

#[test]
fn store_observes_timeout_and_abort() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let row = engine_row(0, 10);
    let source = AbortSource::new();
    let abort = source.token();
    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    assert!(matches!(
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          slice::from_ref(&row),
          expired,
          &abort
        )
        .await,
      Err(Error::Timeout(_))
    ));
    source.abort();
    assert!(matches!(
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          &[row],
          TimeoutBudget::empty(),
          &abort
        )
        .await,
      Err(Error::Canceled)
    ));
  });
}

#[test]
fn closed_channel_final_flush_returns_count() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    drop(sink);
    let store = MemoryUsageStore::new();
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("final flush"),
      4
    );
    assert!(collector.is_closed());
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("idle flush"),
      0
    );
  });
}

#[test]
fn internal_slice_is_observed_but_never_billed() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    let mut internal = slice(30, 1_000).with_internal(true);
    internal.tenant_id = 0;
    assert!(sink.record_slice(internal));
    let store = MemoryUsageStore::new();
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("flush"),
      0
    );
    assert!(store.is_empty());
    assert!(collector.rollup().is_empty());
    assert_eq!(
      collector
        .rollup()
        .internal_for(EngineKind::Pg, 9)
        .expect("internal counter")
        .sql_cpu_us,
      30
    );
    let text = collector.rollup().render_prometheus();
    assert!(
      text.contains("anydb_usage_internal_sql_cpu_us_total{engine=\"pg\",node_id=\"9\"} 30"),
      "{text}"
    );
    assert!(!text.contains("anydb_usage_sql_cpu_us_total{"), "{text}");
  });
}

#[test]
fn bounded_rollup_keeps_observation_window() {
  use anydb_usage::UsageRollupCfg;
  let cfg = UsageRollupCfg {
    realtime_cap: 4,
    recent_cap: 4,
    internal_cap: 2,
    max_pending_bucket: 1,
  };
  let mut rollup = UsageRollup::with_cfg(cfg);
  assert!(rollup.ingest(slice(10, 1_000)));
  assert!(rollup.ingest(slice(20, 3_600_000)));
  assert_eq!(rollup.hourly_cnt(), 1);
  assert!(rollup.dropped_pending_cnt() >= 1);
  let json = rollup.render_json(&UsageFilter::default());
  assert!(json.contains("\"sql_cpu_us\":10"), "{json}");
  assert!(json.contains("\"sql_cpu_us\":20"), "{json}");
}
