//! Prometheus rendering and admin routing.

mod support;

use std::error;

use anydb::AnyDbConfig;
use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, UsageSlice};
use anydb_srv::admin::{
  CoreStatReport, MetricsSnapshot, route, route_with_health, route_with_usage,
  route_with_usage_view,
};
use anydb_usage::{UsageRollup, UsageView};
use hio::MockRuntime;

fn snapshot() -> MetricsSnapshot {
  MetricsSnapshot {
    node_id: 7,
    infra_core_cnt: 1,
    worker_core_cnt: 3,
    idle_conn: 11,
    active_conn: 2,
    tso_us: 42,
    tikv_slow_score: 0.5,
    cdc_lag_ms: 9,
    usage_flush_cnt: 5,
    billing_request_cnt: 6,
    paging_split_cnt: 3,
    skip_bucket_cnt: 2,
    lock_resolve_cnt: 1,
    region_retry_cnt: 4,
    replication_lag_ms: 8,
    default_org_timeout_ms: Some(500),
    uptime_s: 77,
  }
}

#[test]
fn metrics_export_the_expected_family() {
  let text = snapshot().render();
  for needle in [
    "anydb_up 1",
    "anydb_core_cnt{role=\"infra\"} 1",
    "anydb_core_cnt{role=\"worker\"} 3",
    "anydb_conn{state=\"idle\"} 11",
    "anydb_conn{state=\"active\"} 2",
    "anydb_tso_rtt_us 42",
    "anydb_tikv_slow_score 0.5000",
    "anydb_billing_request_total 6",
    "anydb_billing_flush_total 5",
    "anydb_paging_split_total 3",
    "anydb_skip_bucket_total 2",
    "anydb_lock_resolve_total 1",
    "anydb_region_retry_total 4",
    "anydb_replication_lag_ms 8",
    "anydb_default_org_timeout_ms 500",
    "anydb_uptime_seconds 77",
  ] {
    assert!(text.contains(needle), "missing `{needle}` in:\n{text}");
  }
}

#[test]
fn unlimited_org_template_is_not_exported() {
  let snap = MetricsSnapshot::default();
  assert!(!snap.render().contains("default_org_timeout"));
}

#[test]
fn health_and_liveness_are_plain_ok() {
  let snap = snapshot();
  assert_eq!(route("/healthz", &snap).status, 200);
  assert_eq!(route("/livez", &snap).body, "ok\n");
  assert_eq!(route("/metrics?ts=1", &snap).status, 200);
  assert_eq!(route("/nope", &snap).status, 404);
}

#[test]
fn live_query_increments_the_exported_counter() -> Result<(), Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (instance, _cluster) = support::new_instance(AnyDbConfig::default()).await?;
    let metrics = instance.engine().metric.clone();
    let mut session = instance.session()?;
    session
      .execute("SELECT 1 AS one")
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    session
      .execute("SELECT 2 AS two")
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert_eq!(metrics.request_cnt(), 2);
    let mut snap = MetricsSnapshot::default();
    snap.apply_runtime(&metrics);
    assert!(snap.billing_request_cnt >= 2);
    assert!(snap.usage_flush_cnt >= 2);
    assert_eq!(snap.active_conn, 0);
    assert!(snap.idle_conn >= 1);
    let text = route("/metrics", &snap).body;
    assert!(text.contains("anydb_billing_request_total 2"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn usage_endpoint_renders_filtered_json_and_metrics() {
  let mut rollup = UsageRollup::new();
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    7,
    OrgId::new(1),
    DatabaseId::new(2),
    RoleId::new(3),
  );
  slice.sql_cpu_us = 42;
  slice.tikv_cpu_us = 7;
  slice.read_op_cnt = 5;
  slice.window_start_ms = 1_000;
  rollup.ingest(slice);
  let mut internal = UsageSlice::new(
    EngineKind::Pg,
    7,
    OrgId::new(0),
    DatabaseId::new(2),
    RoleId::new(3),
  )
  .with_internal(true);
  internal.sql_cpu_us = 9;
  internal.window_start_ms = 1_000;
  rollup.ingest(internal);

  let response = route_with_usage(
    "/v1/usage?org_id=1&engine=pg&db_id=2",
    &snapshot(),
    true,
    Some(&rollup),
  );
  assert_eq!(response.status, 200);
  assert_eq!(response.content_type, "application/json; charset=utf-8");
  assert!(response.body.contains("\"engine\":\"pg\""));
  assert!(response.body.contains("\"org_id\":1"));
  assert!(response.body.contains("\"sql_cpu_us\":42"));
  assert!(response.body.contains("\"tikv_cpu_us\":7"));

  let filtered = route_with_usage("/v1/usage?org_id=9", &snapshot(), true, Some(&rollup));
  assert_eq!(filtered.body, "{\"hourly\":[],\"daily\":[]}");

  let metrics = route_with_usage("/metrics", &snapshot(), true, Some(&rollup));
  assert!(metrics.body.contains("anydb_usage_sql_cpu_us_total"));
  assert!(metrics.body.contains("anydb_usage_read_op_total"));
  // Non-billable internal work is exported as its own family and never leaks
  // into the billable org report.
  assert!(
    metrics
      .body
      .contains("anydb_usage_internal_sql_cpu_us_total{engine=\"pg\",node_id=\"7\"} 9")
  );
  assert!(metrics.body.contains("anydb_usage_internal_read_op_total"));
  assert!(!response.body.contains("\"sql_cpu_us\":9"));

  let empty = route("/v1/usage", &snapshot());
  assert_eq!(empty.status, 200);
  assert_eq!(empty.body, "{\"hourly\":[],\"daily\":[]}");

  let invalid = route_with_usage(
    "/v1/usage?org_id=not-a-number",
    &snapshot(),
    true,
    Some(&rollup),
  );
  assert_eq!(invalid.status, 400);
  assert_eq!(
    invalid.body,
    "{\"error\":\"usage query parameter `org_id` is not a valid integer\"}"
  );
  assert!(!invalid.body.contains("not-a-number"));
}

#[test]
fn query_colons_and_absolute_targets_do_not_reroute() {
  let usage = route_with_usage("/v1/usage?cb=http://x/metrics", &snapshot(), true, None);
  assert_eq!(usage.status, 200);
  assert_eq!(usage.body, "{\"hourly\":[],\"daily\":[]}");
  let metrics = route("/metrics?host=127.0.0.1:9187", &snapshot());
  assert_eq!(metrics.status, 200);
  assert!(metrics.body.contains("anydb_up 1"));
}

#[test]
fn response_reports_route_status_and_content_type() {
  let rendered = route("/healthz", &snapshot());
  assert_eq!(rendered.status, 200);
  assert_eq!(rendered.content_type, "text/plain; charset=utf-8");
  assert_eq!(rendered.body, "ok\n");
  let missing = route("/nope", &snapshot());
  assert_eq!(missing.status, 404);
  assert_eq!(missing.body, "not found\n");
}

#[test]
fn core_report_aggregates_counter_li_and_draining_healthz() {
  let mut snap = snapshot();
  let report_li = [
    CoreStatReport {
      core_idx: 1,
      ready: true,
      active_conn: 3,
      idle_conn: 5,
      billing_request_cnt: 10,
      usage_flush_cnt: 2,
      tso_us: 30,
      tikv_slow_score: 0.2,
      cdc_lag_ms: 4,
      paging_split_cnt: 1,
      skip_bucket_cnt: 2,
      lock_resolve_cnt: 1,
      region_retry_cnt: 3,
      replication_lag_ms: 6,
      uptime_s: 50,
    },
    CoreStatReport {
      core_idx: 2,
      ready: false,
      active_conn: 4,
      idle_conn: 7,
      billing_request_cnt: 15,
      usage_flush_cnt: 3,
      tso_us: 80,
      tikv_slow_score: 0.9,
      cdc_lag_ms: 12,
      paging_split_cnt: 4,
      skip_bucket_cnt: 5,
      lock_resolve_cnt: 2,
      region_retry_cnt: 1,
      replication_lag_ms: 11,
      uptime_s: 65,
    },
  ];
  snap.apply_core_report_li(&report_li);
  assert_eq!(snap.active_conn, 7);
  assert_eq!(snap.idle_conn, 12);
  assert_eq!(snap.billing_request_cnt, 25);
  assert_eq!(snap.usage_flush_cnt, 5);
  assert_eq!(snap.paging_split_cnt, 5);
  assert_eq!(snap.skip_bucket_cnt, 7);
  assert_eq!(snap.lock_resolve_cnt, 3);
  assert_eq!(snap.region_retry_cnt, 4);
  assert_eq!(snap.tso_us, 80);
  assert!((snap.tikv_slow_score - 0.9).abs() < f64::EPSILON);
  assert_eq!(snap.cdc_lag_ms, 12);
  assert_eq!(snap.replication_lag_ms, 11);
  assert_eq!(snap.uptime_s, 65);

  let ok = route_with_health("/healthz", &snap, true);
  assert_eq!(ok.status, 200);
  assert_eq!(ok.body, "ok\n");

  let draining = route_with_health("/healthz", &snap, false);
  assert_eq!(draining.status, 503);
  assert_eq!(draining.body, "draining\n");
}

#[test]
fn usage_view_route_serves_bounded_snapshot() {
  let view = UsageView::new();
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    3,
    OrgId::new(11),
    DatabaseId::new(4),
    RoleId::new(2),
  );
  slice.sql_cpu_us = 88;
  slice.window_start_ms = 2_000;
  assert!(view.observe(slice));

  let resp = route_with_usage_view("/v1/usage?org_id=11", &snapshot(), true, Some(&view));
  assert_eq!(resp.status, 200);
  assert!(resp.body.contains("\"org_id\":11"));
  assert!(resp.body.contains("\"sql_cpu_us\":88"));

  let metrics = route_with_usage_view("/metrics", &snapshot(), true, Some(&view));
  assert!(
    metrics
      .body
      .contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",node_id=\"3\"} 88")
  );
}
