//! r9k18c: mock coprocessor decodes vectors through the shared tuple codec.

use std::{error, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_copr::vector_literal;
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprRun, CoprValue, DagPlan, KvClient, KvError,
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb::{self, ExprType};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn run<'a>(plan: &'a DagPlan) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"",
    end: b"",
    start_ts: 1,
    opt: CoprOpt::new(),
    out_field_li: plan.out_field_li(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

async fn drain<B: KvClient + 'static>(
  copr: &CoprClient<B>,
  run: CoprRun<'_>,
) -> Result<CoprBatch, KvError> {
  let mut stream = copr.open_stream(run);
  let mut out: Option<CoprBatch> = None;
  while let Some(page) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    match out.as_mut() {
      Some(acc) => acc.merge(page)?,
      None => out = Some(page),
    }
  }
  Ok(out.unwrap_or_default())
}

fn project(expr: tipb::Expr) -> Result<CoprValue, Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  let mut out = CoprValue::Null;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(b"r1".to_vec(), vec![CoprValue::Int(1)])],
    );
    let client = MockTiKvClient::new(cluster, codec);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new()).with_projection(vec![expr]);
    let batch = drain(&copr, run(&plan)).await?;
    out = batch
      .row_li_iter()
      .next()
      .and_then(|row| row.col_li.first().cloned())
      .unwrap_or(CoprValue::Null);
    Ok::<(), KvError>(())
  })?;
  Ok(out)
}

#[test]
fn r9k18c_mock_vector_literal_round_trips() -> TestResult {
  let expr = vector_literal(&[1.5_f32, -2.5_f32])?;
  assert_eq!(
    project(expr)?,
    CoprValue::Vector(vec![1.5_f32, -2.5_f32])
  );
  let mut array_expr = vector_literal(&[2.0_f32])?;
  array_expr.tp = ExprType::String as i32;
  if let Some(field) = array_expr.field_type.as_mut() {
    field.array = true;
  }
  assert_eq!(project(array_expr)?, CoprValue::Vector(vec![2.0_f32]));
  Ok(())
}

#[test]
fn r9k18c_mock_vector_literal_rejects_malformed_encodings() -> TestResult {
  let mut nan = 1_u32.to_le_bytes().to_vec();
  nan.extend_from_slice(&f32::NAN.to_le_bytes());
  let mut truncated = 2_u32.to_le_bytes().to_vec();
  truncated.extend_from_slice(&1.0_f32.to_le_bytes());
  let mut trailing = 1_u32.to_le_bytes().to_vec();
  trailing.extend_from_slice(&1.0_f32.to_le_bytes());
  trailing.extend_from_slice(&2.0_f32.to_le_bytes());

  for bad in [nan, truncated, trailing, vec![1_u8, 0]] {
    let mut expr = vector_literal(&[1.0_f32])?;
    expr.val = bad.clone();
    assert_eq!(project(expr)?, CoprValue::Null, "wire {bad:?}");

    let mut array_expr = vector_literal(&[1.0_f32])?;
    array_expr.tp = ExprType::String as i32;
    array_expr.val = bad.clone();
    if let Some(field) = array_expr.field_type.as_mut() {
      field.array = true;
    }
    assert_eq!(
      project(array_expr)?,
      CoprValue::Null,
      "array wire {bad:?}"
    );
  }
  Ok(())
}
