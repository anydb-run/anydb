#![recursion_limit = "256"]

//! Blocking operators share one effective budget: operator `work_mem`, the
//! executor `work_mem` and the configured spill threshold all apply.

use core::mem::size_of;
use std::{
  env, error, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, HioSpillDevice, LateralJoinCfg, LateralJoinExec, OuterRowCell,
  PhysExec, SetOpExec, SortKeySpec, SpillManager, ValuesExec, WindowExec, WindowFuncSpec,
  WindowSpec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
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
    let path = env::temp_dir().join(format!("anydb-r25p4b-{tag}-{}-{nanos}", process::id()));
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

async fn drain(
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

fn row_number_spec() -> WindowSpec {
  WindowSpec {
    partition_col_li: Vec::new(),
    order_key_li: vec![SortKeySpec {
      col: 0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    }],
    func: WindowFuncSpec::RowNumber,
    frame: None,
    filter: None,
  }
}

#[test]
fn window_uses_smaller_spill_budget_and_accounts_value_buffer() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows: Vec<DataRow> = (0..10_i64)
      .map(|value| vec![OwnedDatum::Int8(value)])
      .collect();
    let mut mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut mem_exec = PhysExec::Window(Box::new(WindowExec::new(
      value_exec(vec![SqlType::Int8], rows.clone()),
      vec![row_number_spec()],
      1,
      vec![SqlType::Int8, SqlType::Int8],
    )));
    assert_eq!(drain(&mut mem_exec, &mut mem_ctx).await?.len(), 10);

    // The spill threshold alone rejects the extra value buffer even though a
    // large operator and executor `work_mem` would otherwise succeed.
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1024 * 1024)
        .with_spill_work_mem(800);
    let mut exec = PhysExec::Window(Box::new(
      WindowExec::new(
        value_exec(vec![SqlType::Int8], rows),
        vec![row_number_spec()],
        1,
        vec![SqlType::Int8, SqlType::Int8],
      )
      .with_work_mem(1024 * 1024),
    ));
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("value buffer exceeds budget");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn setop_accounts_output_copy_and_smaller_spill_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_byte = size_of::<OwnedDatum>() + 24;
    let left = vec![vec![OwnedDatum::Int8(1)]];
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(row_byte + 100)
        .with_spill_work_mem(1024 * 1024);
    let mut exec = PhysExec::SetOp(Box::new(SetOpExec::new(
      value_exec(vec![SqlType::Int8], left.clone()),
      value_exec(vec![SqlType::Int8], Vec::new()),
      SetOpKind::Union,
      false,
      vec![SqlType::Int8],
    )));
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("output clone exceeds budget");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");

    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1024 * 1024)
        .with_spill_work_mem(1);
    let mut exec = PhysExec::SetOp(Box::new(
      SetOpExec::new(
        value_exec(vec![SqlType::Int8], left.clone()),
        value_exec(vec![SqlType::Int8], Vec::new()),
        SetOpKind::Union,
        false,
        vec![SqlType::Int8],
      )
      .with_work_mem(1024 * 1024),
    ));
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("smaller spill budget applies");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distinct_spill_path_uses_smaller_effective_budget() -> TestResult {
  let dir = TempDir::new("distinct")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows = vec![
      vec![OwnedDatum::Int8(1)],
      vec![OwnedDatum::Int8(2)],
      vec![OwnedDatum::Int8(1)],
    ];
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1024 * 1024)
        .with_spill_work_mem(1);
    let mut exec = PhysExec::Distinct(Box::new(
      anydb_exec::DistinctExec::new(
        value_exec(vec![SqlType::Int8], rows),
        vec![SqlType::Int8],
        vec![0],
      )
      .with_work_mem(1024 * 1024)
      .with_spill(dir.spill(1)),
    ));
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("spill path honors small budget");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn lateral_charges_combined_rows_and_applies_smaller_spill_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let left = vec![vec![OwnedDatum::Text("x".repeat(300).into())]];
    let right = vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(2)]];
    let build = || {
      PhysExec::LateralJoin(Box::new(LateralJoinExec::new(
        value_exec(vec![SqlType::Text], left.clone()),
        value_exec(vec![SqlType::Int8], right.clone()),
        None,
        OuterRowCell::default(),
        LateralJoinCfg {
          kind: anydb_exec::JoinKind::Inner,
          out_ty: vec![SqlType::Text, SqlType::Int8],
          right_width: 1,
        },
      )))
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(500);
    let mut exec = build();
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("combined rows exceed budget");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");

    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1024 * 1024)
        .with_spill_work_mem(500);
    let mut exec = build();
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("smaller spill budget bounds combined rows");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");

    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(800);
    let mut exec = build();
    assert_eq!(drain(&mut exec, &mut ctx).await?.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_bucket_peak_reserves_eval_working_memory() -> TestResult {
  let dir = TempDir::new("window-bucket-peak")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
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
    // Columnar `WindowBatch` eliminates `Vec<DataRow>` materialization so 10 rows
    // fit under 2_000B, while 20 rows in one bucket still exceed 2_000B when
    // bucket storage and evaluation scratch share one budget.
    let small_rows: Vec<DataRow> = (0..10_i64)
      .map(|value| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(value)])
      .collect();
    let mut small_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(2_000)
        .with_spill_dir(dir.0.clone());
    let mut small_exec = PhysExec::Window(Box::new(
      WindowExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], small_rows),
        vec![spec.clone()],
        2,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      )
      .with_work_mem(2_000)
      .with_spill(dir.spill(2_000)),
    ));
    assert_eq!(drain(&mut small_exec, &mut small_ctx).await?.len(), 10);

    let rows: Vec<DataRow> = (0..20_i64)
      .map(|value| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(value)])
      .collect();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(2_000)
        .with_spill_dir(dir.0.clone());
    let mut exec = PhysExec::Window(Box::new(
      WindowExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], rows),
        vec![spec],
        2,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      )
      .with_work_mem(2_000)
      .with_spill(dir.spill(2_000)),
    ));
    let err = drain(&mut exec, &mut ctx)
      .await
      .expect_err("bucket rows and evaluation scratch share one budget");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
