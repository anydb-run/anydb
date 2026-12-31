#![recursion_limit = "256"]

use std::{
  env, error, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, SQLSTATE_OUT_OF_MEMORY, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, HioSpillDevice, PhysExec, SetOpExec, SortKeySpec, SpillManager,
  ValuesExec, WindowExec, WindowFuncSpec, WindowSpec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-r18m3b-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn spill(&self, work_mem: usize) -> SpillManager<HioSpillDevice> {
    SpillManager::new(HioSpillDevice::new(&self.0), work_mem)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn value_exec(schema: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(schema, row_li)))
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    for row in 0..chunk.row_len() {
      if let Some(data) = chunk.row(row) {
        out.push(data);
      }
    }
  }
  Ok(out)
}

fn sort_key_text(row: &[OwnedDatum]) -> String {
  row
    .iter()
    .map(|v| format!("{v:?}"))
    .collect::<Vec<_>>()
    .join("|")
}

fn assert_rows_eq_unordered(mut got: Vec<DataRow>, mut expected: Vec<DataRow>) {
  got.sort_by_key(|row| sort_key_text(row));
  expected.sort_by_key(|row| sort_key_text(row));
  assert_eq!(got, expected);
}

#[test]
fn window_partition_spill_matches_in_memory() -> TestResult {
  let dir = TempDir::new("win-spill")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Text];
    let mut row_li = Vec::new();
    for p in 0..40_i64 {
      for k in (0..12_i64).rev() {
        row_li.push(vec![
          OwnedDatum::Int8(p),
          OwnedDatum::Int8(k),
          OwnedDatum::Text(format!("p{p}-k{k}-payload").into()),
        ]);
      }
    }
    let spec_li = vec![
      WindowSpec {
        partition_col_li: vec![0],
        order_key_li: vec![SortKeySpec {
          col: 1,
          dir: SortDir::Asc,
          null_order: NullOrder::First,
        }],
        func: WindowFuncSpec::RowNumber,
        frame: None,
        filter: None,
      },
      WindowSpec {
        partition_col_li: vec![0],
        order_key_li: vec![SortKeySpec {
          col: 1,
          dir: SortDir::Asc,
          null_order: NullOrder::First,
        }],
        func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
        frame: None,
        filter: None,
      },
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
    ];

    let mut mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(16 * 1024 * 1024);
    let mut mem_exec = PhysExec::Window(Box::new(WindowExec::new(
      value_exec(schema.clone(), row_li.clone()),
      spec_li.clone(),
      3,
      out_ty.clone(),
    )));
    let expected = collect(&mut mem_exec, &mut mem_ctx).await?;
    assert_eq!(expected.len(), 480);

    let tracker =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(16 * 1024);
    let mut spill_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(4 * 1024)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker.clone());
    let mut spill_exec = PhysExec::Window(Box::new(
      WindowExec::new(value_exec(schema, row_li), spec_li, 3, out_ty)
        .with_work_mem(4 * 1024)
        .with_spill(dir.spill(4 * 1024)),
    ));
    let got = collect(&mut spill_exec, &mut spill_ctx).await?;
    assert_rows_eq_unordered(got, expected);
    assert_eq!(tracker.used(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_single_oversized_partition_reports_53200() -> TestResult {
  let dir = TempDir::new("win-single-oom")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Text];
    let row_li: Vec<DataRow> = (0..120_i64)
      .map(|i| {
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Text(format!("same-part-{i}-{}", "x".repeat(24)).into()),
        ]
      })
      .collect();
    let spec = WindowSpec {
      partition_col_li: vec![0],
      order_key_li: vec![SortKeySpec {
        col: 1,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::RowNumber,
      frame: None,
      filter: None,
    };
    let tracker = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(1_024);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1_024)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(tracker.clone());
    let mut exec = PhysExec::Window(Box::new(
      WindowExec::new(
        value_exec(schema, row_li),
        vec![spec],
        2,
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      )
      .with_work_mem(1_024)
      .with_spill(dir.spill(1_024)),
    ));
    let err = collect(&mut exec, &mut ctx).await.unwrap_err();
    assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
    assert_eq!(tracker.used(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn setop_spill_matches_in_memory_all_modes() -> TestResult {
  let dir = TempDir::new("setop-spill")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Text];
    let mut left_li = Vec::new();
    let mut right_li = Vec::new();
    for i in 0..220_i64 {
      left_li.push(vec![
        OwnedDatum::Int8(i),
        OwnedDatum::Text(format!("v-{i}-pad").into()),
      ]);
      if i % 3 == 0 {
        // Duplicate rows in left to exercise DISTINCT vs ALL multiplicities.
        left_li.push(vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text(format!("v-{i}-pad").into()),
        ]);
      }
      if i % 2 == 0 {
        right_li.push(vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text(format!("v-{i}-pad").into()),
        ]);
      }
      if i % 6 == 0 {
        right_li.push(vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text(format!("v-{i}-pad").into()),
        ]);
      }
    }
    let case_li = [
      (SetOpKind::Union, false),
      (SetOpKind::Intersect, false),
      (SetOpKind::Intersect, true),
      (SetOpKind::Except, false),
      (SetOpKind::Except, true),
    ];
    for (kind, all) in case_li {
      let mut mem_ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
          .with_work_mem(16 * 1024 * 1024);
      let mut mem_exec = PhysExec::SetOp(Box::new(SetOpExec::new(
        value_exec(schema.clone(), left_li.clone()),
        value_exec(schema.clone(), right_li.clone()),
        kind,
        all,
        schema.clone(),
      )));
      let expected = collect(&mut mem_exec, &mut mem_ctx).await?;

      let tracker =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(32 * 1024);
      let mut spill_ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
          .with_work_mem(1_024)
          .with_spill_dir(dir.0.clone())
          .with_query_tracker(tracker.clone());
      let mut spill_exec = PhysExec::SetOp(Box::new(
        SetOpExec::new(
          value_exec(schema.clone(), left_li.clone()),
          value_exec(schema.clone(), right_li.clone()),
          kind,
          all,
          schema.clone(),
        )
        .with_work_mem(1_024)
        .with_spill(dir.spill(1_024)),
      ));
      let got = collect(&mut spill_exec, &mut spill_ctx).await?;
      assert_rows_eq_unordered(got, expected);
      assert_eq!(tracker.used(), 0);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
