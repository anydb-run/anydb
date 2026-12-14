//! `/v1/usage` filter parsing plus JSON and Prometheus rendering.

pub mod support;
use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, TimeoutBudget, UsageSlice};
use anydb_engine_spi::UsageSinkSpi;
use anydb_usage::{BucketKind, Error, UsageFilter, UsageRollup, channel};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::MemoryUsageStore;

fn slice(
  engine: EngineKind,
  tenant_id: u64,
  db_id: u64,
  role_id: u64,
  cpu_us: u64,
  window_start_ms: u64,
) -> UsageSlice {
  let mut slice = UsageSlice::new(
    engine,
    2,
    TenantId::new(tenant_id),
    DatabaseId::new(db_id),
    RoleId::new(role_id),
  );
  slice.sql_cpu_us = cpu_us;
  slice.tikv_cpu_us = cpu_us / 2;
  slice.read_op_cnt = 3;
  slice.write_op_cnt = 4;
  slice.processed_byte_cnt = 5;
  slice.write_byte_cnt = 6;
  slice.net_byte_cnt = 7;
  slice.logical_byte_delta = -8;
  slice.window_start_ms = window_start_ms;
  slice
}

fn rollup() -> UsageRollup {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000));
  rollup.ingest(slice(EngineKind::MariaDb, 1, 10, 1, 200, 2_000));
  rollup.ingest(slice(EngineKind::Pg, 2, 20, 2, 300, 3_000));
  rollup
}

fn budget_and_abort() -> (TimeoutBudget, AbortSource) {
  (TimeoutBudget::empty(), AbortSource::new())
}

#[test]
fn query_filter_parses_each_documented_parameter() {
  let filter =
    UsageFilter::parse_query("?tenant_id=7&engine=postgres&db_id=3&role_id=9&kind=daily")
      .expect("valid query");
  assert_eq!(filter.tenant_id, Some(7));
  assert_eq!(filter.engine, Some(EngineKind::Pg));
  assert_eq!(filter.db_id, Some(3));
  assert_eq!(filter.role_id, Some(9));
  assert_eq!(filter.kind, Some(BucketKind::Daily));
  assert!(UsageFilter::parse_query("engine=mysql").is_ok());
  assert!(UsageFilter::parse_query("engine=unknown").is_err());
  assert!(UsageFilter::parse_query("tenant_id=x").is_err());
  assert!(UsageFilter::parse_query("kind=weekly").is_err());
  // Unknown parameters are ignored whether or not they carry a value.
  assert!(UsageFilter::parse_query("pretty&note").is_ok());
  assert!(UsageFilter::parse_query("future=1").is_ok());
  // A known parameter without a value is a structured error.
  assert!(matches!(
    UsageFilter::parse_query("tenant_id"),
    Err(Error::MissingQueryValue("tenant_id"))
  ));
  assert!(matches!(
    UsageFilter::parse_query("kind="),
    Err(Error::UnknownBucket)
  ));
  assert!(matches!(
    UsageFilter::parse_query("kind"),
    Err(Error::MissingQueryValue("kind"))
  ));
  assert!(matches!(
    UsageFilter::parse_query("bucket"),
    Err(Error::MissingQueryValue("bucket"))
  ));
  assert_eq!(
    UsageFilter::parse_query("bucket=hourly")
      .expect("bucket alias")
      .kind,
    Some(BucketKind::Hourly)
  );
}

#[test]
fn canonical_integers_reject_noncanonical_forms() {
  for raw in [
    "tenant_id=007",
    "tenant_id=+7",
    "tenant_id=-1",
    "tenant_id= 7",
    "tenant_id=18446744073709551616",
  ] {
    assert!(
      matches!(
        UsageFilter::parse_query(raw),
        Err(Error::InvalidQueryInt("tenant_id"))
      ),
      "{raw}"
    );
  }
  assert_eq!(
    UsageFilter::parse_query("tenant_id=0")
      .expect("zero is canonical")
      .tenant_id,
    Some(0)
  );
}

#[test]
fn json_reports_every_counter_and_honor_filter() {
  let filter = UsageFilter::parse_query("tenant_id=1").expect("filter");
  let text = rollup().render_json(&filter);
  assert!(text.starts_with("{\"hourly\":["));
  assert!(text.contains("\"engine\":\"pg\""));
  assert!(text.contains("\"engine\":\"mariadb\""));
  assert!(text.contains("\"tenant_id\":1"));
  assert!(!text.contains("\"tenant_id\":2"));
  assert!(text.contains("\"bucket_hour\":0"));
  assert!(text.contains("\"bucket_day\":0"));
  assert!(text.contains("\"sql_cpu_us\":100"));
  assert!(text.contains("\"tikv_cpu_us\":50"));
  assert!(text.contains("\"read_op_cnt\":3"));
  assert!(text.contains("\"write_op_cnt\":4"));
  assert!(text.contains("\"processed_byte_cnt\":5"));
  assert!(text.contains("\"write_byte_cnt\":6"));
  assert!(text.contains("\"net_byte_cnt\":7"));
  assert!(text.contains("\"logical_byte_delta\":-8"));
  assert!(text.ends_with("]}"));
}

#[test]
fn json_can_restrict_the_bucket_kind() {
  let filter = UsageFilter::parse_query("kind=hourly").expect("filter");
  let text = rollup().render_json(&filter);
  assert!(text.starts_with("{\"hourly\":[{\"engine\""));
  assert!(text.ends_with("],\"daily\":[]}"));
}

#[test]
fn prometheus_aggregates_to_engine_and_node_without_tenant_labels() {
  let text = rollup().render_prometheus();
  assert!(text.contains("# TYPE anydb_usage_sql_cpu_us_total counter"));
  assert!(text.contains("# HELP anydb_usage_processed_byte_total"));
  assert!(text.contains("# TYPE anydb_usage_logical_byte_delta gauge"));
  assert!(
    text.contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",node_id=\"2\"} 400"),
    "{text}"
  );
  assert!(
    text.contains("anydb_usage_sql_cpu_us_total{engine=\"mariadb\",node_id=\"2\"} 200"),
    "{text}"
  );
  assert!(!text.contains("tenant_id="), "{text}");
  assert!(!text.contains("db_id="), "{text}");
  assert!(!text.contains("role_id="), "{text}");
  assert!(text.contains("anydb_usage_read_op_total{"));
  assert!(text.contains("anydb_usage_write_byte_total{"));
  assert!(text.contains("anydb_usage_logical_byte_delta{"));
}

#[test]
fn prometheus_counter_survives_a_flush() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000));
    let store = MemoryUsageStore::new();
    let (budget, abort) = budget_and_abort();
    let token = abort.token();
    assert_eq!(
      collector
        .flush(&store, budget, &token)
        .await
        .expect("flush"),
      5
    );
    let text = collector.rollup().render_prometheus();
    assert!(
      text.contains("anydb_usage_sql_cpu_us_total{engine=\"pg\",node_id=\"2\"} 100"),
      "{text}"
    );
    // `render_json` still reads the rolling window after the flush.
    let json = collector.rollup().render_json(&UsageFilter::default());
    assert!(json.contains("\"sql_cpu_us\":100"), "{json}");
  });
}
