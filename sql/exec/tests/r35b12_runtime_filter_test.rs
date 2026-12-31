//! Runtime filter budget and collation tests through `HashJoinExec`.

use std::error;

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, HashJoinExec, JoinKind, MAX_BLOOM_KEY_CNT, PhysExec, ScalarExpr,
  ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct JoinArgs {
  build_ty: Vec<SqlType>,
  probe_ty: Vec<SqlType>,
  build_row_li: Vec<DataRow>,
  probe_row_li: Vec<DataRow>,
  build_key_li: Vec<ScalarExpr>,
  probe_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  out_ty: Vec<SqlType>,
  work_mem: usize,
  collation_is_binary: bool,
}

fn ctx() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn run_join(args: JoinArgs) -> Result<Vec<DataRow>, Error> {
  let JoinArgs {
    build_ty,
    probe_ty,
    build_row_li,
    probe_row_li,
    build_key_li,
    probe_key_li,
    kind,
    out_ty,
    work_mem,
    collation_is_binary,
  } = args;
  let exec = HashJoinExec::new(
    values(build_ty, build_row_li),
    values(probe_ty, probe_row_li),
    build_key_li,
    probe_key_li,
    kind,
    out_ty,
  )
  .with_work_mem(work_mem)
  .with_collation_is_binary(collation_is_binary);
  let mut exec = PhysExec::HashJoin(Box::new(exec));
  let mut ctx = ctx();
  let mut row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    row_li.extend(chunk.row_iter());
  }
  Ok(row_li)
}

fn sort_rows(row_li: &mut [DataRow]) {
  row_li.sort_by_key(|row| format!("{row:?}"));
}

fn date_build_row_li(row_cnt: usize) -> Vec<DataRow> {
  (0..row_cnt)
    .map(|value| vec![OwnedDatum::Date(value as i32)])
    .collect()
}

fn date_probe_row_li(row_cnt: usize) -> Vec<DataRow> {
  vec![
    vec![OwnedDatum::Date(0)],
    vec![OwnedDatum::Date((row_cnt - 1) as i32)],
    vec![OwnedDatum::Date(row_cnt as i32)],
    vec![OwnedDatum::Null],
  ]
}

fn date_inner_expected(row_cnt: usize) -> Vec<DataRow> {
  let last = (row_cnt - 1) as i32;
  vec![
    vec![OwnedDatum::Date(0), OwnedDatum::Date(0)],
    vec![OwnedDatum::Date(last), OwnedDatum::Date(last)],
  ]
}

fn assert_sorted_eq(mut actual: Vec<DataRow>, mut expected: Vec<DataRow>, label: &str) {
  sort_rows(&mut actual);
  sort_rows(&mut expected);
  assert_eq!(actual, expected, "{label}");
}

#[test]
fn bf8_columnar_budget_backoff_via_hash_join() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = MAX_BLOOM_KEY_CNT + 1;
    let build_row_li = date_build_row_li(row_cnt);
    let probe_row_li = date_probe_row_li(row_cnt);
    let expected = date_inner_expected(row_cnt);
    for (work_mem, tag) in [
      (5 * 1024 * 1024, "bf8-col-tight"),
      (16 * 1024 * 1024, "bf8-col-wide"),
    ] {
      let rows = run_join(JoinArgs {
        build_ty: vec![SqlType::Date],
        probe_ty: vec![SqlType::Date],
        build_row_li: build_row_li.clone(),
        probe_row_li: probe_row_li.clone(),
        build_key_li: vec![ScalarExpr::Col(0)],
        probe_key_li: vec![ScalarExpr::Col(0)],
        kind: JoinKind::Inner,
        out_ty: vec![SqlType::Date, SqlType::Date],
        work_mem,
        collation_is_binary: true,
      })
      .await?;
      assert_eq!(rows.len(), expected.len());
      assert_sorted_eq(rows, expected.clone(), tag);
    }

    let anti_build = vec![vec![OwnedDatum::Date(1)], vec![OwnedDatum::Null]];
    let anti_probe = vec![
      vec![OwnedDatum::Date(1)],
      vec![OwnedDatum::Date(2)],
      vec![OwnedDatum::Date(3)],
      vec![OwnedDatum::Null],
    ];
    let anti_expected = vec![
      vec![OwnedDatum::Date(2)],
      vec![OwnedDatum::Date(3)],
      vec![OwnedDatum::Null],
    ];
    let rows = run_join(JoinArgs {
      build_ty: vec![SqlType::Date],
      probe_ty: vec![SqlType::Date],
      build_row_li: anti_build,
      probe_row_li: anti_probe,
      build_key_li: vec![ScalarExpr::Col(0)],
      probe_key_li: vec![ScalarExpr::Col(0)],
      kind: JoinKind::Anti,
      out_ty: vec![SqlType::Date],
      work_mem: 5 * 1024 * 1024,
      collation_is_binary: true,
    })
    .await?;
    assert_eq!(rows.len(), anti_expected.len());
    assert!(!rows.contains(&vec![OwnedDatum::Date(1)]));
    assert_sorted_eq(rows, anti_expected, "bf8-col-anti");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn bf8_expr_budget_backoff_via_hash_join() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = MAX_BLOOM_KEY_CNT + 1;
    let build_row_li = date_build_row_li(row_cnt);
    let probe_row_li = date_probe_row_li(row_cnt);
    let expected = date_inner_expected(row_cnt);
    for (work_mem, tag) in [
      (5 * 1024 * 1024, "bf8-expr-tight"),
      (32 * 1024 * 1024, "bf8-expr-wide"),
    ] {
      let rows = run_join(JoinArgs {
        build_ty: vec![SqlType::Date],
        probe_ty: vec![SqlType::Date],
        build_row_li: build_row_li.clone(),
        probe_row_li: probe_row_li.clone(),
        build_key_li: vec![ScalarExpr::col_offset(ScalarExpr::Col(1), 1)],
        probe_key_li: vec![ScalarExpr::Col(0)],
        kind: JoinKind::Inner,
        out_ty: vec![SqlType::Date, SqlType::Date],
        work_mem,
        collation_is_binary: true,
      })
      .await?;
      assert_eq!(rows.len(), expected.len());
      assert!(rows.iter().all(|row| row.len() == 2 && row[0] == row[1]));
      assert_sorted_eq(rows, expected.clone(), tag);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn non_binary_collation_via_hash_join() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let text_build = vec![
      vec![OwnedDatum::Text("alpha".into())],
      vec![OwnedDatum::Text("beta".into())],
      vec![OwnedDatum::Null],
    ];
    let text_probe = vec![
      vec![OwnedDatum::Text("beta".into())],
      vec![OwnedDatum::Text("gamma".into())],
      vec![OwnedDatum::Null],
    ];
    let text_expected = vec![vec![
      OwnedDatum::Text("beta".into()),
      OwnedDatum::Text("beta".into()),
    ]];
    for (tag, build_key_li) in [
      ("text-col", vec![ScalarExpr::Col(0)]),
      (
        "text-expr",
        vec![ScalarExpr::col_offset(ScalarExpr::Col(1), 1)],
      ),
    ] {
      let rows = run_join(JoinArgs {
        build_ty: vec![SqlType::Text],
        probe_ty: vec![SqlType::Text],
        build_row_li: text_build.clone(),
        probe_row_li: text_probe.clone(),
        build_key_li,
        probe_key_li: vec![ScalarExpr::Col(0)],
        kind: JoinKind::Inner,
        out_ty: vec![SqlType::Text, SqlType::Text],
        work_mem: 16 * 1024 * 1024,
        collation_is_binary: false,
      })
      .await?;
      assert_eq!(rows.len(), text_expected.len());
      assert_sorted_eq(rows, text_expected.clone(), tag);
    }

    let int_build = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(10)],
    ];
    let int_probe = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(30)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Null, OwnedDatum::Int8(10)],
    ];
    let int_expected = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(20),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(20),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(10),
      ],
    ];
    let rows = run_join(JoinArgs {
      build_ty: vec![SqlType::Int8, SqlType::Int8],
      probe_ty: vec![SqlType::Int8, SqlType::Int8],
      build_row_li: int_build,
      probe_row_li: int_probe,
      build_key_li: vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      probe_key_li: vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      kind: JoinKind::Inner,
      out_ty: vec![SqlType::Int8; 4],
      work_mem: 16 * 1024 * 1024,
      collation_is_binary: false,
    })
    .await?;
    assert_eq!(rows.len(), int_expected.len());
    assert_sorted_eq(rows, int_expected, "int-multi-col");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
