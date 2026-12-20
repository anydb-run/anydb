//! Tests for `r18u4`: stable minute-scale batch window, detached background
//! flush/sweep helpers, and pure bounded `UsageView` observation windows.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_usage::{
  BILLING_HIGH_WATER_CAP, HOUR_MS, TiKvUsageStore, UsageBgFlusher, UsageBgSweeper,
  UsageCollector, UsageFilter, UsageStore, UsageTarget, UsageView, channel_pair, table_range,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

fn make_slice(org_id: u64, db_id: u64, cpu_ns: u64, window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    7,
    OrgId::new(org_id),
    DatabaseId::new(db_id),
    RoleId::new(1),
  );
  slice.user_id = 1;
  slice.cpu_ns = cpu_ns;
  slice.sql_cpu_us = cpu_ns / 1_000;
  slice.window_start_ms = window_start_ms;
  slice
}

fn new_store() -> (
  MockCluster,
  TiKvUsageStore<MockTiKvClient>,
  TimeoutBudget,
  AbortSource,
) {
  let cluster = MockCluster::new();
  cluster.set_physical_ms(100 * HOUR_MS + 10_000);
  cluster.add_keyspace("anydb_sys");
  cluster.add_keyspace("anydb_pg");
  let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_sys").expect("sys"));
  let pg = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_pg").expect("pg"));
  let store = TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg);
  let budget = TimeoutBudget::new(
    Some(Instant::now() + Duration::from_secs(5)),
    None,
    None,
  );
  let abort = AbortSource::new();
  (cluster, store, budget, abort)
}

#[test]
fn fifty_thousand_tenants_keep_minute_batch_window() {
  const {
    assert!(BILLING_HIGH_WATER_CAP > 50_000);
  }
  let (_tx, rx) = channel_pair(16);
  let mut collector: UsageCollector = rx.into_billing_collector(1);
  for org_id in 1..=50_000_u64 {
    collector.ingest(make_slice(org_id, 1, 1_000, 100 * HOUR_MS));
  }
  let start = Instant::now();
  let interval = Duration::from_secs(60);
  assert_eq!(collector.flush_in(start, interval), Some(interval));
  assert_eq!(
    collector.flush_in(start + Duration::from_secs(30), interval),
    Some(Duration::from_secs(30))
  );
  assert_eq!(
    collector.flush_in(start + interval, interval),
    Some(Duration::ZERO)
  );
}

#[test]
fn detached_flush_preserves_concurrent_deltas_and_retries_on_abort() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(async {
    let (_cluster, store, budget, abort) = new_store();
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_billing_collector(1);
    collector.ingest(make_slice(10, 1, 500, 100 * HOUR_MS));

    // Aborted detached job restores dirty keys without dropping data.
    let canceled = AbortSource::new();
    canceled.abort();
    let job = collector.prepare_flush(Instant::now()).expect("flush job");
    let done = job.execute(&store, budget, &canceled.token()).await;
    assert!(collector.apply_flush_done(done).is_err());
    assert!(collector.flush_in(Instant::now(), Duration::from_secs(60)).is_some());

    // Subsequent flush persists the restored entry plus a concurrent delta.
    let job = collector.prepare_flush(Instant::now()).expect("retry job");
    collector.ingest(make_slice(10, 1, 700, 100 * HOUR_MS));
    let done = job.execute(&store, budget, &abort.token()).await;
    assert!(collector.apply_flush_done(done).expect("apply retry") > 0);
    // Concurrent delta must stay pending for the next window.
    assert!(collector.flush_in(Instant::now(), Duration::from_secs(60)).is_some());

    let job2 = collector.prepare_flush(Instant::now()).expect("second job");
    let done2 = job2.execute(&store, budget, &abort.token()).await;
    assert!(collector.apply_flush_done(done2).expect("apply second") > 0);
    assert_eq!(collector.flush_in(Instant::now(), Duration::from_secs(60)), None);

    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(anydb_usage::SYS_USAGE_CPU_HOURLY),
        budget,
        &abort.token(),
      )
      .await
      .expect("scan cpu");
    assert_eq!(rows.len(), 1);
    let total_ns = u128::from_be_bytes(rows[0].value.as_slice().try_into().expect("u128"));
    assert_eq!(total_ns, 1_200);
  });
}

#[test]
fn bg_flusher_and_sweeper_complete_without_blocking() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(async {
    let (_cluster, store, budget, abort) = new_store();
    let store = Rc::new(store);
    let mut flusher =
      UsageBgFlusher::spawn(Rc::clone(&store), Duration::from_secs(5), abort.token());
    let sweeper = UsageBgSweeper::spawn(
      Rc::clone(&store),
      [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
      Duration::from_secs(5),
      abort.token(),
    );
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_billing_collector(1);
    collector.ingest(make_slice(42, 1, 900, 100 * HOUR_MS));
    let job = collector.prepare_flush(Instant::now()).expect("job");
    assert!(flusher.try_submit(job).is_ok());
    assert!(flusher.inflight());
    let done = flusher.recv_if_inflight().await.expect("flush done");
    assert!(collector.apply_flush_done(done).expect("apply") > 0);
    assert!(!flusher.inflight());

    assert!(sweeper.try_submit(99));
    let finish = flusher.finish(Duration::from_secs(1)).await;
    assert!(finish.is_none());
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(anydb_usage::SYS_USAGE_CPU_HOURLY),
        budget,
        &abort.token(),
      )
      .await
      .expect("scan");
    assert_eq!(rows.len(), 1);
  });
}

#[test]
fn pure_usage_view_observes_and_prunes_without_pending_maps() {
  let view = UsageView::new();
  let mut slice = make_slice(1, 2, 42_000, 10 * HOUR_MS);
  slice.read_op_cnt = 5;
  assert!(view.observe(slice));

  let mut internal = make_slice(0, 2, 9_000, 10 * HOUR_MS).with_internal(true);
  internal.read_op_cnt = 2;
  assert!(!view.observe(internal));

  let json = view.render_json(&UsageFilter::default());
  assert!(json.contains("\"org_id\":1"));
  assert!(json.contains("\"sql_cpu_us\":42"));
  assert!(!json.contains("\"sql_cpu_us\":9"));

  let metrics = view.render_prometheus();
  assert!(metrics.contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",node_id=\"7\"} 42"));
  assert!(metrics.contains("anydb_usage_internal_sql_cpu_us_total{engine=\"pg\",node_id=\"7\"} 9"));

  view.prune_before(11, 1);
  assert_eq!(
    view.render_json(&UsageFilter::default()),
    "{\"hourly\":[],\"daily\":[]}"
  );
  assert!(view.internal_for(EngineKind::Pg, 7).is_some());
}
