//! Issue 07f2: text-`json` aggregate rendering.

use std::error::Error;

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, NoSysViewProvider, PhysExec, ScalarExpr, ValuesExec,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::PgDialect;
use hio::MockRuntime;

type TestResult<T> = Result<T, Box<dyn Error>>;

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(
  exec: &mut PhysExec,
  ctx: &mut ExecContext<PgDialect, NoSysViewProvider>,
) -> TestResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

async fn aggregate(spec: AggSpec, input: Box<PhysExec>, out_ty: SqlType) -> TestResult<OwnedDatum> {
  let mut exec = PhysExec::Aggregate(AggregateExec::new(
    input,
    Vec::new(),
    Vec::new(),
    vec![spec],
    vec![out_ty],
  ));
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  let row_li = collect(&mut exec, &mut ctx).await?;
  Ok(
    row_li
      .first()
      .and_then(|row| row.first())
      .cloned()
      .unwrap_or(OwnedDatum::Null),
  )
}

#[test]
fn json_agg_renders_text_values_as_json() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Text],
      vec![
        vec![OwnedDatum::Text("a".into())],
        vec![OwnedDatum::Text("b".into())],
      ],
    );
    let out = aggregate(
      AggSpec::new(AggFunc::JsonAgg, Some(ScalarExpr::col(0))),
      input,
      SqlType::Json,
    )
    .await?;
    assert_eq!(out, OwnedDatum::Text(r#"["a","b"]"#.into()));
    Ok(())
  })
}

#[test]
fn json_object_agg_keeps_pair_order() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Text("a".into()), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Text("b".into()), OwnedDatum::Int8(2)],
      ],
    );
    let mut spec = AggSpec::new(AggFunc::JsonObjectAgg, Some(ScalarExpr::col(0)));
    spec.delim = Some(ScalarExpr::col(1));
    let out = aggregate(spec, input, SqlType::Json).await?;
    assert_eq!(out, OwnedDatum::Text(r#"{"a":1,"b":2}"#.into()));
    Ok(())
  })
}
