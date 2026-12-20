//! TiKV usage store: multi-keyspace blind overwrite, idempotent replay and pagination.

#[path = "tikv_store_test/confirm.rs"]
mod confirm;
#[path = "tikv_store_test/pagination.rs"]
mod pagination;
#[path = "tikv_store_test/storage.rs"]
mod storage;

pub mod support;
use core::slice;
use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, RoleId, TimeoutBudget, UsageSlice,
};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv_mock::MockCluster;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ORG_HOURLY, TiKvUsageStore, UsageKey, UsageRollup,
  UsageRow, UsageStore, UsageTarget, channel, channel_with_id, decode_total_value, decode_value,
  encode_value, engine_hourly_key, table_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};
use support::clock_client::ClockClient;

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn tikv_store() -> TiKvUsageStore<ClockClient> {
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
    OrgId::new(5),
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
    OrgId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, bucket),
    value: KeyBuf::from_vec(
      encode_value(&slice(cpu_us, bucket.saturating_mul(3_600_000))).expect("encoded value"),
    ),
  }
}

async fn org_hourly_cpu(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Sys,
      &table_range(SYS_USAGE_ORG_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("scan org rows");
  row_li.into_iter().find_map(|row| {
    let part = anydb_usage::decode_org_key(&row.key)?;
    (part.bucket == bucket)
      .then(|| decode_total_value(&row.value).ok())
      .flatten()
      .map(|total| total.sql_cpu_us)
  })
}

async fn hourly_cpu(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(SYS_USAGE_ENGINE_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("scan engine rows");
  row_li.into_iter().find_map(|row| {
    let (_, _, found) = anydb_usage::decode_engine_key(&row.key)?;
    (found == bucket)
      .then(|| decode_value(&row.value).ok())
      .flatten()
      .map(|value| value.sql_cpu_us)
  })
}

#[test]
fn flush_writes_engine_and_sys_keyspace_cumulatively() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (sink, mut collector) = channel_with_id(8, 9, 1);
    let (budget, abort) = budget_and_abort();
    sink.record_slice(slice(10, 1_000));
    sink.record_slice(slice(20, 2_000));
    assert_eq!(
      collector.flush(&store, budget, &abort).await.expect("first"),
      5
    );
    assert_eq!(hourly_cpu(&store, 0).await, Some(30));
    assert_eq!(org_hourly_cpu(&store, 0).await, Some(30));

    sink.record_slice(slice(15, 3_000));
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("second"),
      4
    );
    assert_eq!(hourly_cpu(&store, 0).await, Some(45));
    assert_eq!(org_hourly_cpu(&store, 0).await, Some(45));
  });
}

#[test]
fn blind_overwrite_replay_is_idempotent() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = engine_row(0, 10);
    store
      .write_target(
        UsageTarget::Engine(EngineKind::Pg),
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("first write");
    store
      .write_target(
        UsageTarget::Engine(EngineKind::Pg),
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("replayed write");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    let updated = engine_row(0, 25);
    store
      .write_target(
        UsageTarget::Engine(EngineKind::Pg),
        &[updated],
        budget,
        &abort,
      )
      .await
      .expect("overwrite");
    assert_eq!(hourly_cpu(&store, 0).await, Some(25));
  });
}

#[test]
fn repaired_table_range_scan_and_delete() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row_li = [engine_row(0, 10), engine_row(1, 20)];
    store
      .write_target(UsageTarget::Engine(EngineKind::Pg), &row_li, budget, &abort)
      .await
      .expect("seed");
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    assert_eq!(
      store
        .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
        .await
        .expect("scan")
        .len(),
      2
    );
    store
      .delete_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("delete");
    assert!(
      store
        .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
        .await
        .expect("rescan")
        .is_empty()
    );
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
    assert!(matches!(
      store
        .write_target(
          UsageTarget::Engine(EngineKind::Pg),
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
        .write_target(
          UsageTarget::Engine(EngineKind::Pg),
          slice::from_ref(&row),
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
    let store = tikv_store();
    let (sink, mut collector) = channel(4);
    let (budget, abort) = budget_and_abort();
    sink.record_slice(slice(10, 1_000));
    drop(sink);
    let cnt = collector
      .flush(&store, budget, &abort)
      .await
      .expect("final flush");
    assert_eq!(cnt, 5);
    assert!(collector.is_closed());
  });
}

#[test]
fn internal_slice_is_observed_but_never_billed() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (sink, mut collector) = channel(4);
    let (budget, abort) = budget_and_abort();
    let mut internal = slice(99, 1_000).with_internal(true);
    internal.org_id = 0;
    sink.record_slice(internal);
    assert_eq!(collector.flush(&store, budget, &abort).await.expect("ok"), 0);
    assert_eq!(
      collector
        .rollup()
        .internal_for(EngineKind::Pg, 9)
        .expect("internal")
        .sql_cpu_us,
      99
    );
  });
}

#[test]
fn bounded_rollup_keeps_observation_window() -> anydb_usage::Result<()> {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(42, 1_000));
  assert_eq!(rollup.hourly_cnt(), 1);
  rollup.commit_target(UsageTarget::Engine(EngineKind::Pg));
  assert_eq!(rollup.hourly_cnt(), 0);
  Ok(())
}

#[test]
fn excluded_begin_bound_skips_the_first_key() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let first = engine_row(0, 10);
    let second = engine_row(1, 20);
    store
      .write_target(
        UsageTarget::Engine(EngineKind::Pg),
        &[first.clone(), second],
        budget,
        &abort,
      )
      .await
      .expect("seed");
    let range = KeyRange::with_bound(
      KeyBound::Excluded(first.key.to_vec()),
      KeyBound::Unbounded,
    );
    let rows = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("scan");
    assert_eq!(rows.len(), 1);
  });
}
