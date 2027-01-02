//! Regression tests for GV6_23 (window RANGE NaN/±Inf), GV6_24 (sliding
//! min/max cache), GV6_26 (SortedExec top-N memory & spill), and GV6_94
//! (HashJoin vectorized Predicate::Not three-valued logic).

use std::{
  env, error, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, FrameBound, FrameSpec, HashJoinExec, HioSpillDevice, JoinKind,
  PhysExec, Predicate, ScalarExpr, SortKeySpec, SortedExec, SpillManager, ValuesExec, WindowExec,
  WindowFuncSpec, WindowSpec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-gv6-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn values(ty: Vec<SqlType>, rows: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, rows)))
}

async fn drain(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn gv6_23_window_range_offset_handles_nan_and_infinity_peers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Float8];
    let rows = vec![
      vec![OwnedDatum::Float8(f64::NEG_INFINITY)],
      vec![OwnedDatum::Float8(1.0)],
      vec![OwnedDatum::Float8(1.5)],
      vec![OwnedDatum::Float8(f64::INFINITY)],
      vec![OwnedDatum::Float8(f64::NAN)],
      vec![OwnedDatum::Float8(f64::NAN)],
    ];
    let spec_li = vec![WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Count, 0),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::Following(1)),
        exclusion: FrameExclusion::NoOthers,
      }),
    }];
    let mut exec = PhysExec::Window(Box::new(WindowExec::new(
      values(schema, rows),
      spec_li,
      1,
      vec![SqlType::Float8, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let got = drain(&mut exec, &mut ctx).await?;
    let cnt_li: Vec<OwnedDatum> = got.into_iter().map(|row| row[1].clone()).collect();
    assert_eq!(
      cnt_li,
      vec![
        OwnedDatum::Int8(1), // -Inf matches its own peer group only
        OwnedDatum::Int8(2), // 1.0 covers [0.0, 2.0] -> {1.0, 1.5}
        OwnedDatum::Int8(2), // 1.5 covers [0.5, 2.5] -> {1.0, 1.5}
        OwnedDatum::Int8(1), // +Inf matches its own peer group only
        OwnedDatum::Int8(2), // NaN matches the two NaN peers
        OwnedDatum::Int8(2),
      ]
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv6_23_window_range_float4_desc_nulls_first_and_large_finite_bounds() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Float4];
    let rows = vec![
      vec![OwnedDatum::Float4(f32::NEG_INFINITY)],
      vec![OwnedDatum::Float4(f32::MIN)],
      vec![OwnedDatum::Float4(1.0)],
      vec![OwnedDatum::Float4(1.5)],
      vec![OwnedDatum::Float4(f32::MAX)],
      vec![OwnedDatum::Float4(f32::INFINITY)],
      vec![OwnedDatum::Float4(f32::NAN)],
      vec![OwnedDatum::Float4(f32::NAN)],
      vec![OwnedDatum::Null],
    ];
    let spec_li = vec![WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Count, 0),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::Following(1)),
        exclusion: FrameExclusion::NoOthers,
      }),
    }];
    let mut exec = PhysExec::Window(Box::new(WindowExec::new(
      values(schema, rows),
      spec_li,
      1,
      vec![SqlType::Float4, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let got = drain(&mut exec, &mut ctx).await?;
    let pairs: Vec<(OwnedDatum, OwnedDatum)> = got
      .into_iter()
      .map(|row| (row[0].clone(), row[1].clone()))
      .collect();
    assert_eq!(pairs.len(), 9);
    // Row 0: NULL (NullOrder::First in DESC) -> COUNT(col) ignores NULL = 0
    assert_eq!(pairs[0], (OwnedDatum::Null, OwnedDatum::Int8(0)));
    // Rows 1..=2: NaN peers -> only the 2 NaNs
    assert!(matches!(pairs[1].0, OwnedDatum::Float4(v) if v.is_nan()));
    assert_eq!(pairs[1].1, OwnedDatum::Int8(2));
    assert!(matches!(pairs[2].0, OwnedDatum::Float4(v) if v.is_nan()));
    assert_eq!(pairs[2].1, OwnedDatum::Int8(2));
    // Row 3: +Inf -> only +Inf
    assert_eq!(
      pairs[3],
      (OwnedDatum::Float4(f32::INFINITY), OwnedDatum::Int8(1))
    );
    // Row 4: f32::MAX -> must not swallow +Inf or NaN
    assert_eq!(
      pairs[4],
      (OwnedDatum::Float4(f32::MAX), OwnedDatum::Int8(1))
    );
    // Rows 5..=6: 1.5 and 1.0 within +/-1.0 of each other
    assert_eq!(pairs[5], (OwnedDatum::Float4(1.5), OwnedDatum::Int8(2)));
    assert_eq!(pairs[6], (OwnedDatum::Float4(1.0), OwnedDatum::Int8(2)));
    // Row 7: f32::MIN -> must not swallow -Inf
    assert_eq!(
      pairs[7],
      (OwnedDatum::Float4(f32::MIN), OwnedDatum::Int8(1))
    );
    // Row 8: -Inf -> only -Inf
    assert_eq!(
      pairs[8],
      (OwnedDatum::Float4(f32::NEG_INFINITY), OwnedDatum::Int8(1))
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv6_24_sliding_min_max_window_caches_deque_values_correctly() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Int8];
    let rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(50)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int8(30)],
      vec![OwnedDatum::Int8(5), OwnedDatum::Int8(20)],
    ];
    let frame = Some(FrameSpec {
      unit: FrameUnit::Rows,
      start: FrameBound::Preceding(1),
      end: Some(FrameBound::Following(1)),
      exclusion: FrameExclusion::NoOthers,
    });
    let order_key_li = vec![SortKeySpec {
      col: 0,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
    }];
    let spec_li = vec![
      WindowSpec {
        partition_col_li: Vec::new(),
        order_key_li: order_key_li.clone(),
        func: WindowFuncSpec::Aggregate(AggFunc::Min, 1),
        filter: None,
        frame,
      },
      WindowSpec {
        partition_col_li: Vec::new(),
        order_key_li,
        func: WindowFuncSpec::Aggregate(AggFunc::Max, 1),
        filter: None,
        frame,
      },
    ];
    let mut exec = PhysExec::Window(Box::new(WindowExec::new(
      values(schema, rows),
      spec_li,
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let got = drain(&mut exec, &mut ctx).await?;
    let pairs: Vec<(OwnedDatum, OwnedDatum)> = got
      .into_iter()
      .map(|row| (row[2].clone(), row[3].clone()))
      .collect();
    assert_eq!(
      pairs,
      vec![
        (OwnedDatum::Int8(50), OwnedDatum::Int8(50)),
        (OwnedDatum::Int8(10), OwnedDatum::Int8(50)),
        (OwnedDatum::Int8(10), OwnedDatum::Int8(30)),
        (OwnedDatum::Int8(10), OwnedDatum::Int8(30)),
        (OwnedDatum::Int8(20), OwnedDatum::Int8(30)),
      ]
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv6_26_top_n_sort_tracks_memory_and_spills_under_tight_budget() -> TestResult {
  let dir = TempDir::new("topn")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows: Vec<DataRow> = (0..120_i64)
      .rev()
      .map(|i| {
        vec![
          OwnedDatum::Int8(i),
          OwnedDatum::Text("x".repeat(512).into()),
        ]
      })
      .collect();
    let ty = vec![SqlType::Int8, SqlType::Text];

    let tracker =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(4 * 1024 * 1024);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1024 * 1024)
        .with_query_tracker(tracker.clone());
    let mut mem_exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        values(ty.clone(), rows.clone()),
        ty.clone(),
        vec![SortKeySpec::asc(0)],
      )
      .with_limit(5)
      .with_work_mem(1024 * 1024),
    ));
    let mem_rows = drain(&mut mem_exec, &mut ctx).await?;
    assert_eq!(mem_rows.len(), 5);
    let mem_keys: Vec<OwnedDatum> = mem_rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(
      mem_keys,
      vec![
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(4),
      ]
    );
    assert!(tracker.peak() > 0);
    assert_eq!(tracker.used(), 0);

    // Tiny work_mem forces top-N to spill runs instead of overflowing memory.
    let spill = SpillManager::new(HioSpillDevice::new(&dir.0), 1);
    let spill_tracker =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::fresh_query_tracker(128 * 1024);
    let mut spill_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(1)
        .with_spill_dir(dir.0.clone())
        .with_query_tracker(spill_tracker.clone());
    let mut spill_exec = PhysExec::Sort(Box::new(
      SortedExec::new(values(ty.clone(), rows), ty, vec![SortKeySpec::asc(0)])
        .with_limit(5)
        .with_work_mem(1)
        .with_spill(spill),
    ));
    let spill_rows = drain(&mut spill_exec, &mut spill_ctx).await?;
    let spill_keys: Vec<OwnedDatum> = spill_rows.into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(spill_keys, mem_keys);
    assert_eq!(spill_tracker.used(), 0);
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn gv6_94_hash_join_not_predicate_preserves_three_valued_nulls() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let ty = vec![SqlType::Int8, SqlType::Int8];
    let build = values(
      ty.clone(),
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)]],
    );
    let probe = values(
      ty,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Null],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Null],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(30)],
      ],
    );
    let mut join = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        build,
        probe,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8],
      )
      .with_residual(Predicate::Not(Box::new(Predicate::Eq(
        ScalarExpr::Col(1),
        ScalarExpr::Col(3),
      )))),
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let got = drain(&mut join, &mut ctx).await?;
    let kept: Vec<OwnedDatum> = got.into_iter().map(|row| row[1].clone()).collect();
    assert_eq!(kept, vec![OwnedDatum::Int8(20), OwnedDatum::Int8(30)]);
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
