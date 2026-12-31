//! r4d2a: exact dedup keys and numeric comparisons beyond the f64 mantissa.
//!
//! Grouping, distinct and correlated dedup compare encoded keys byte-wise, so
//! `2^53 + 1` and `2^53 + 2` must not share the shared-f64 key of the old
//! unified domain; mixed numeric and float comparisons must not round the
//! decimal onto the mantissa grid either.

use core::cmp::Ordering;
use std::error::Error;

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataChunk, DistinctExec, ExecContext, ExecutorMeta, PhysExec,
  SortKeySpec, SortedExec, ValuesExec, cmp_datum,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn int_exec(row_li: Vec<Vec<OwnedDatum>>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8],
    row_li,
  )))
}

async fn collect(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataChunk>, Box<dyn Error>> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.push(chunk);
  }
  Ok(out)
}

fn wide_pair() -> Vec<Vec<OwnedDatum>> {
  // `2^53 + 1` and `2^53 + 2` share one f64 bucket; a third row repeats the
  // first value to prove duplicates still collapse.
  vec![
    vec![OwnedDatum::Int8(9_007_199_254_740_993)],
    vec![OwnedDatum::Int8(9_007_199_254_740_994)],
    vec![OwnedDatum::Int8(9_007_199_254_740_993)],
  ]
}

fn row_int_li(chunk: &DataChunk) -> Vec<Vec<i64>> {
  chunk
    .row_iter()
    .map(|row| {
      row
        .iter()
        .map(|value| match value {
          OwnedDatum::Int8(value) => *value,
          other => panic!("expected int8, got {other:?}"),
        })
        .collect()
    })
    .collect()
}

#[test]
fn distinct_keeps_both_wide_integers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut exec = PhysExec::Distinct(Box::new(DistinctExec::new(
      int_exec(wide_pair()),
      vec![SqlType::Int8],
      vec![0],
    )));
    assert_eq!(exec.name(), "Distinct");
    let chunk_li = collect(&mut exec).await?;
    let rows: Vec<Vec<i64>> = chunk_li.iter().flat_map(row_int_li).collect();
    assert_eq!(
      rows,
      vec![vec![9_007_199_254_740_993], vec![9_007_199_254_740_994]]
    );
    Ok(())
  }))
}

#[test]
fn group_by_keeps_both_wide_integers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      int_exec(wide_pair()),
      vec![0],
      Vec::new(),
      vec![AggSpec::count_star()],
      vec![SqlType::Int8, SqlType::Int8],
    )));
    assert_eq!(exec.name(), "Aggregate");
    let chunk_li = collect(&mut exec).await?;
    let mut rows: Vec<Vec<i64>> = chunk_li.iter().flat_map(row_int_li).collect();
    rows.sort_unstable();
    assert_eq!(
      rows,
      vec![
        vec![9_007_199_254_740_993, 2],
        vec![9_007_199_254_740_994, 1],
      ]
    );
    Ok(())
  }))
}

#[test]
fn sort_secondary_desc_key_orders_ties() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(30)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(20)],
    ];
    let key_li = vec![
      SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      },
      SortKeySpec {
        col: 1,
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
      },
    ];
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        int_exec_two_col(rows),
        vec![SqlType::Int8, SqlType::Int8],
        key_li,
      )
      .with_dialect::<PgDialect>(),
    ));
    assert_eq!(exec.name(), "Sort");
    let chunk_li = collect(&mut exec).await?;
    let rows: Vec<Vec<i64>> = chunk_li.iter().flat_map(row_int_li).collect();
    // Equal leading keys must still let the descending secondary key decide;
    // an early return would keep the insertion order [10, 30].
    assert_eq!(rows, vec![vec![1, 30], vec![1, 10], vec![2, 20],]);
    Ok(())
  }))
}

fn int_exec_two_col(row_li: Vec<Vec<OwnedDatum>>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Int8],
    row_li,
  )))
}

#[test]
fn numeric_float_comparison_stays_exact() {
  let wide = "9007199254740993"
    .parse::<anydb_base::SqlDecimal>()
    .expect("decimal");
  let below = || {
    "9007199254740992"
      .parse::<anydb_base::SqlDecimal>()
      .expect("decimal")
  };
  // `9007199254740992.0` is the nearest f64 to both decimals, but only the
  // lower decimal equals it.
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Numeric(wide),
      &OwnedDatum::Float8(9_007_199_254_740_992.0),
    ),
    Ordering::Greater
  );
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Float8(9_007_199_254_740_992.0),
      &OwnedDatum::Numeric(below()),
    ),
    Ordering::Equal
  );
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Numeric(below()),
      &OwnedDatum::Float8(9_007_199_254_740_992.0),
    ),
    Ordering::Equal
  );
  // Small decimals keep the everyday behavior, including ordering against
  // negative floats and NaN placement.
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Numeric(SqlDecimal::small(-2, 0)),
      &OwnedDatum::Float8(-1.5),
    ),
    Ordering::Less
  );
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Numeric(SqlDecimal::NaN),
      &OwnedDatum::Float8(f64::NAN),
    ),
    Ordering::Equal
  );
}
