//! Prometheus rendering and admin routing.

mod support;

use core::cell::RefCell;
use std::{error, rc::Rc};

use anydb_pg_engine::AnyDbConfig;
use anydb_srv::{
  admin::{
    CoreStatReport, MetricsSnapshot, ObjPoolUsageSnapshot, http::AdminState, route,
    route_with_full_metrics_state, route_with_health,
  },
  server::stat::{ObjPoolStatsReport, publish_obj_pool_stats},
};
use hio::MockRuntime;

fn snapshot() -> MetricsSnapshot {
  MetricsSnapshot {
    node_id: 7,
    infra_core_cnt: 1,
    worker_core_cnt: 3,
    idle_conn: 11,
    active_conn: 2,
    usage_flush_cnt: 5,
    billing_request_cnt: 6,
    worker_outbox_full_discovery_total: 4,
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
    "anydb_billing_request_total 6",
    "anydb_billing_flush_total 5",
    "anydb_worker_outbox_full_discovery_total 4",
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
  rt.block_on(Box::pin(async {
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
    let rt_metrics = anydb_runtime_meta::RuntimeMetric::new();
    drop(rt_metrics.enter_active());
    rt_metrics.record_request();
    rt_metrics.record_request();
    let mut snap = MetricsSnapshot::default();
    snap.apply_runtime(&rt_metrics);
    assert!(snap.billing_request_cnt >= 2);
    assert_eq!(snap.active_conn, 0);
    assert!(snap.idle_conn >= 1);
    let text = route("/metrics", &snap).body;
    assert!(text.contains("anydb_billing_request_total 2"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn query_colons_and_absolute_targets_do_not_reroute() {
  let usage = route("/v1/usage?cb=http://x/metrics", &snapshot());
  assert_eq!(usage.status, 404);
  assert_eq!(usage.body, "not found\n");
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
      outbox_full_discovery_cnt: 3,
      uptime_s: 50,
      point_stage: None,
    },
    CoreStatReport {
      core_idx: 2,
      ready: false,
      active_conn: 4,
      idle_conn: 7,
      billing_request_cnt: 15,
      usage_flush_cnt: 3,
      outbox_full_discovery_cnt: 5,
      uptime_s: 65,
      point_stage: None,
    },
  ];
  snap.apply_core_report_li(&report_li);
  assert_eq!(snap.active_conn, 7);
  assert_eq!(snap.idle_conn, 12);
  assert_eq!(snap.billing_request_cnt, 25);
  assert_eq!(snap.usage_flush_cnt, 5);
  assert_eq!(snap.worker_outbox_full_discovery_total, 8);
  assert_eq!(snap.uptime_s, 65);
  let text = route("/metrics", &snap).body;
  assert!(
    text.contains("anydb_worker_outbox_full_discovery_total 8"),
    "{text}"
  );

  let ok = route_with_health("/healthz", &snap, true);
  assert_eq!(ok.status, 200);
  assert_eq!(ok.body, "ok\n");

  let draining = route_with_health("/healthz", &snap, false);
  assert_eq!(draining.status, 503);
  assert_eq!(draining.body, "draining\n");
}

#[test]
fn obj_pool_usage_exports_metrics_and_isolates_foreign_nodes() {
  let pool_stats = ObjPoolUsageSnapshot {
    live_obj_cnt: 42,
    logical_bytes: 1_048_576,
    stored_bytes: 524_288,
    physical_shard_bytes: 786_432,
    pack_total_bytes: 4_194_304,
    pack_live_bytes: 3_145_728,
    dedup_logical_bytes: 2_097_152,
    dedup_unique_bytes: 1_048_576,
  };
  let rendered =
    route_with_full_metrics_state("/metrics", &snapshot(), true, true, None, Some(pool_stats));
  assert_eq!(rendered.status, 200);
  for needle in [
    "anydb_obj_pool_live_obj_cnt 42",
    "anydb_obj_pool_logical_bytes 1048576",
    "anydb_obj_pool_stored_bytes 524288",
    "anydb_obj_pool_physical_shard_bytes 786432",
    "anydb_obj_pool_pack_total_bytes 4194304",
    "anydb_obj_pool_pack_live_bytes 3145728",
    "anydb_obj_pool_dedup_logical_bytes 2097152",
    "anydb_obj_pool_dedup_unique_bytes 1048576",
  ] {
    assert!(
      rendered.body.contains(needle),
      "missing `{needle}` in:\n{}",
      rendered.body
    );
  }

  let state = AdminState::new(
    Rc::new(RefCell::new(MetricsSnapshot {
      node_id: 70_101,
      infra_core_cnt: 1,
      worker_core_cnt: 1,
      ..MetricsSnapshot::default()
    })),
    None,
    None,
    None,
  );
  publish_obj_pool_stats(ObjPoolStatsReport {
    node_id: 70_199,
    stats: ObjPoolUsageSnapshot {
      live_obj_cnt: 9_999,
      ..ObjPoolUsageSnapshot::default()
    },
  });
  assert!(
    !state
      .render_metrics_response()
      .body
      .contains("anydb_obj_pool_live_obj_cnt"),
    "foreign node object-pool telemetry must be ignored"
  );

  publish_obj_pool_stats(ObjPoolStatsReport {
    node_id: 70_101,
    stats: pool_stats,
  });
  let body = state.render_metrics_response().body;
  assert!(body.contains("anydb_obj_pool_live_obj_cnt 42"), "{body}");
  assert!(
    body.contains("anydb_obj_pool_physical_shard_bytes 786432"),
    "{body}"
  );

  publish_obj_pool_stats(ObjPoolStatsReport {
    node_id: 0,
    stats: ObjPoolUsageSnapshot {
      live_obj_cnt: 77,
      ..pool_stats
    },
  });
  let fallback = state.render_metrics_response().body;
  assert!(
    fallback.contains("anydb_obj_pool_live_obj_cnt 77"),
    "{fallback}"
  );
}
