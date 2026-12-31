//! PF1_03 point-lookup stage histogram precision, reset, separation and export.

use std::error;

use anydb_pg_engine::{AnyDbConfig, QueryOutcome};
use anydb_pg_proto::point_stat::{
  PointKind, PointStage, PointStageHistogram, bucket_index, bucket_upper_us, point_stage_total,
  record_point_stage, reset_point_stage, snapshot_point_stage,
};
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_sql(res: anydb_pg_proto::PgResult<QueryOutcome>) -> TestResult {
  res
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn logarithmic_buckets_keep_microsecond_precision() {
  for &value in &[0_u64, 1, 2, 10, 100, 1_000, 10_000, 100_000, 1_000_000] {
    let bucket = bucket_index(value);
    let upper = bucket_upper_us(bucket);
    if value == 0 {
      assert_eq!(bucket, 0);
      assert_eq!(upper, 0);
      continue;
    }
    assert!(upper >= value, "value {value} mapped below itself: {upper}");
    let tolerance = value / 4 + 2;
    assert!(
      upper <= value.saturating_add(tolerance),
      "value {value} lost precision: bucket {bucket} upper {upper}"
    );
  }
}

#[test]
fn histogram_reports_quantiles_samples_and_resets_cleanly() {
  let hist = PointStageHistogram::new();
  for _ in 0..100 {
    hist.record(PointKind::Eq, PointStage::WireRead, 100);
  }
  let snap = hist.snapshot();
  assert_eq!(snap.sample_cnt(PointKind::Eq, PointStage::WireRead), 100);
  assert_eq!(snap.sample_cnt(PointKind::In, PointStage::WireRead), 0);
  let p50 = snap.quantile_us(PointKind::Eq, PointStage::WireRead, 50);
  let p95 = snap.quantile_us(PointKind::Eq, PointStage::WireRead, 95);
  let p99 = snap.quantile_us(PointKind::Eq, PointStage::WireRead, 99);
  assert!((100..=125).contains(&p50), "p50={p50}");
  assert_eq!(p50, p95);
  assert_eq!(p95, p99);
  assert_eq!(hist.total(), 100);

  hist.reset();
  assert_eq!(hist.total(), 0);
  let empty = hist.snapshot();
  assert_eq!(empty.sample_cnt(PointKind::Eq, PointStage::WireRead), 0);
  assert_eq!(
    empty.quantile_us(PointKind::Eq, PointStage::WireRead, 99),
    0
  );
}

#[test]
fn thread_local_histogram_separates_eq_and_in_shapes() {
  reset_point_stage();
  record_point_stage(PointKind::Eq, PointStage::KvRouteRpc, 55);
  record_point_stage(PointKind::In, PointStage::KvRouteRpc, 550);
  let snap = snapshot_point_stage();
  assert_eq!(snap.sample_cnt(PointKind::Eq, PointStage::KvRouteRpc), 1);
  assert_eq!(snap.sample_cnt(PointKind::In, PointStage::KvRouteRpc), 1);
  assert_eq!(snap.sample_cnt(PointKind::Eq, PointStage::PlanProbe), 0);
  assert_eq!(point_stage_total(), 2);
  let eq_p50 = snap.quantile_us(PointKind::Eq, PointStage::KvRouteRpc, 50);
  let in_p50 = snap.quantile_us(PointKind::In, PointStage::KvRouteRpc, 50);
  assert!(eq_p50 > 0 && in_p50 > eq_p50, "eq={eq_p50} in={in_p50}");

  reset_point_stage();
  assert_eq!(point_stage_total(), 0);
  assert_eq!(
    snapshot_point_stage().sample_cnt(PointKind::In, PointStage::KvRouteRpc),
    0
  );
}

#[test]
fn fast_point_and_batch_in_record_separate_stages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    run_sql(
      session
        .execute("CREATE TABLE pf1_03_hist (id int4 PRIMARY KEY, v text)")
        .await,
    )?;
    run_sql(
      session
        .execute("INSERT INTO pf1_03_hist VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await,
    )?;

    reset_point_stage();
    run_sql(
      session
        .execute("SELECT id, v FROM pf1_03_hist WHERE id = 2")
        .await,
    )?;
    let eq = snapshot_point_stage();
    assert!(eq.sample_cnt(PointKind::Eq, PointStage::PlanProbe) > 0);
    assert!(eq.sample_cnt(PointKind::Eq, PointStage::KvRouteRpc) > 0);
    assert!(eq.sample_cnt(PointKind::Eq, PointStage::RowEncode) > 0);
    assert_eq!(eq.sample_cnt(PointKind::In, PointStage::PlanProbe), 0);

    reset_point_stage();
    run_sql(
      session
        .execute("SELECT id, v FROM pf1_03_hist WHERE id IN (1, 3)")
        .await,
    )?;
    let batch = snapshot_point_stage();
    assert!(batch.sample_cnt(PointKind::In, PointStage::PlanProbe) > 0);
    assert!(batch.sample_cnt(PointKind::In, PointStage::KvRouteRpc) > 0);
    assert!(batch.sample_cnt(PointKind::In, PointStage::RowEncode) > 0);
    assert_eq!(batch.sample_cnt(PointKind::Eq, PointStage::PlanProbe), 0);
    for percentile in [50_u8, 95, 99] {
      let value = batch.quantile_us(PointKind::In, PointStage::KvRouteRpc, percentile);
      assert!(value <= 1_000_000, "unexpected p{percentile}: {value}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
