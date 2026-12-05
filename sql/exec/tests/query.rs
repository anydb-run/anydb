//! Aggregation, grouping sets, windows and recursive CTEs.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, FrameBound, FrameSpec, PartialAvg, PartialStateCol,
  PartialVar, PhysExec, RecursiveExec, ScalarExpr, SortKeySpec, ValuesExec, WindowExec,
  WindowFuncSpec, WindowSpec, rollup_set_li,
};
use anydb_plan::AggFunc;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn values(ty: Vec<SqlType>, rows: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, rows)))
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

async fn collect(
  exec: &mut PhysExec,
  ctx: &mut ExecContext,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

#[test]
fn two_stage_avg_and_variance_null_semantics() {
  let mut avg = PartialAvg {
    count: 2,
    sum: 10.0,
  };
  avg.merge(PartialAvg {
    count: 2,
    sum: 20.0,
  });
  assert_eq!(avg.finalize(), Some(7.5));
  assert_eq!(PartialAvg::default().finalize(), None);

  let one = PartialVar {
    count: 1,
    sum: 4.0,
    sum_sq: 16.0,
  };
  assert_eq!(one.var_samp(), None);
  let two = PartialVar {
    count: 2,
    sum: 7.0,
    sum_sq: 25.0,
  };
  assert_eq!(two.var_samp(), Some(0.5));
}

#[test]
fn grouping_sets_produce_rollup_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(10)],
        vec![int(1), int(20)],
        vec![int(2), int(5)],
      ],
    );
    let exec = AggregateExec::new(
      input,
      vec![0],
      rollup_set_li(1),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Aggregate(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    let total = row_li
      .iter()
      .find(|row| row[0] == OwnedDatum::Null)
      .ok_or("missing rollup row")?;
    assert_eq!(total[1], OwnedDatum::Float8(35.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_groups_frame_excludes_current_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(2), int(30)],
        vec![int(1), int(10)],
        vec![int(1), int(20)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Groups,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::CurrentRow,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    // Sorted order: (1,10), (1,20), (2,30); peers of the first group are
    // excluded one row at a time.
    assert_eq!(row_li[0][2], OwnedDatum::Float8(20.0));
    assert_eq!(row_li[1][2], OwnedDatum::Float8(10.0));
    assert_eq!(row_li[2][2], OwnedDatum::Float8(30.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn recursive_cte_dedups_union_and_guards_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seed = values(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveExec::new(
      seed,
      Box::new(|delta| {
        let mut out = Vec::new();
        for row in delta {
          if let Some(OwnedDatum::Int8(value)) = row.first()
            && *value < 8
          {
            out.push(vec![int(value * 2)]);
          }
        }
        Ok(out)
      }),
      true,
      10,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Recursive(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 4);

    let seed = values(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveExec::new(
      seed,
      Box::new(|_| Ok(vec![vec![int(1)]])),
      false,
      3,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Recursive(exec);
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1);

    let past = Instant::now() - Duration::from_millis(1);
    let mut timed = ExecContext::new(TimeoutBudget::new(Some(past), None, None));
    let seed = values(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveExec::new(
      seed,
      Box::new(|_| Ok(vec![vec![int(2)]])),
      true,
      3,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Recursive(exec);
    let error = exec.next_chunk(&mut timed).await.expect_err("timeout");
    assert_eq!(error.sqlstate(), "57014");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_keeps_every_partition_in_the_output_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(10)],
        vec![int(2), int(20)],
        vec![int(1), int(30)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: vec![0],
      order_key_li: vec![SortKeySpec::asc(1)],
      func: WindowFuncSpec::RowNumber,
      frame: None,
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0], vec![int(1), int(10), int(1)]);
    assert_eq!(row_li[1], vec![int(1), int(30), int(2)]);
    assert_eq!(row_li[2], vec![int(2), int(20), int(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_empty_frame_and_exclusion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8],
      vec![vec![int(0)], vec![int(1)], vec![int(2)]],
    );
    let empty = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Preceding(5),
        end: Some(FrameBound::Preceding(5)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![empty], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert!(row_li.iter().all(|row| row[1] == OwnedDatum::Null));

    let input = values(
      vec![SqlType::Int8],
      vec![vec![int(0)], vec![int(1)], vec![int(2)]],
    );
    let exclude = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::CurrentRow,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![exclude],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(exec);
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    assert_eq!(row_li[1][1], OwnedDatum::Float8(0.0));
    assert_eq!(row_li[2][1], OwnedDatum::Float8(1.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aggregate_count_string_and_array_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), OwnedDatum::Text("a".into())],
        vec![OwnedDatum::Null, OwnedDatum::Null],
        vec![int(2), OwnedDatum::Text("b".into())],
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(0))),
        AggSpec::count_star(),
        AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(1))),
        AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(0))),
      ],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text, SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(2));
    assert_eq!(row_li[0][1], OwnedDatum::Int8(3));
    assert_eq!(row_li[0][2], OwnedDatum::Text("a,b".into()));
    assert_eq!(row_li[0][3], OwnedDatum::Text("{1,NULL,2}".into()));

    let null_input = values(vec![SqlType::Text], vec![vec![OwnedDatum::Null]]);
    let exec = AggregateExec::new(
      null_input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(exec);
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn two_stage_partial_avg_and_variance_merge_locally() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    assert_eq!(
      PartialVar::from_variance(2, 7.0, 0.5, true).var_samp(),
      Some(0.5)
    );
    assert_eq!(
      PartialVar::from_variance(1, 4.0, 0.0, true).var_samp(),
      None
    );

    let input = values(
      vec![SqlType::Int8, SqlType::Float8, SqlType::Float8],
      vec![vec![
        int(2),
        OwnedDatum::Float8(7.0),
        OwnedDatum::Float8(0.5),
      ]],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::new(AggFunc::Avg, None).with_partial_state(PartialStateCol {
          count: 0,
          sum: 1,
          variance: None,
        }),
        AggSpec::new(AggFunc::VarSamp, None).with_partial_state(PartialStateCol {
          count: 0,
          sum: 1,
          variance: Some(2),
        }),
      ],
      vec![SqlType::Float8, SqlType::Float8],
    );
    let mut exec = PhysExec::Aggregate(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Float8(3.5));
    assert_eq!(row_li[0][1], OwnedDatum::Float8(0.5));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_sliding_frame_starting_ahead_is_accumulated_correctly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8],
      (0..5).map(|value| vec![int(value)]).collect(),
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(2),
        end: Some(FrameBound::Following(3)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Float8(5.0));
    assert_eq!(row_li[1][1], OwnedDatum::Float8(7.0));
    assert_eq!(row_li[2][1], OwnedDatum::Float8(4.0));
    assert_eq!(row_li[3][1], OwnedDatum::Null);
    assert_eq!(row_li[4][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn string_agg_keeps_separator_after_an_empty_first_item() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Text],
      vec![
        vec![OwnedDatum::Text("".into())],
        vec![OwnedDatum::Text("a".into())],
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Text(",a".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_range_desc_and_nulls_first_use_the_order_domain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8],
      [5, 4, 3, 2, 1]
        .into_iter()
        .map(|value| vec![int(value)])
        .collect(),
    );
    let descending = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::Default,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(2),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![descending],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let value_of = |key: i64| {
      row_li
        .iter()
        .find(|row| row[0] == int(key))
        .map(|row| row[1].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    assert_eq!(value_of(5), OwnedDatum::Float8(5.0));
    assert_eq!(value_of(4), OwnedDatum::Float8(9.0));
    assert_eq!(value_of(3), OwnedDatum::Float8(12.0));
    assert_eq!(value_of(2), OwnedDatum::Float8(9.0));
    assert_eq!(value_of(1), OwnedDatum::Float8(6.0));

    let input = values(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Null],
        vec![int(1)],
        vec![int(2)],
        vec![int(3)],
      ],
    );
    let nulls_first = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![nulls_first],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(exec);
    let row_li = collect(&mut exec, &mut ctx).await?;
    let two = row_li
      .iter()
      .find(|row| row[0] == int(2))
      .map(|row| row[1].clone())
      .unwrap_or(OwnedDatum::Null);
    assert_eq!(two, OwnedDatum::Float8(3.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_huge_following_offset_does_not_panic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(vec![SqlType::Int8], vec![vec![int(1)]]);
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(i64::MAX),
        end: Some(FrameBound::Following(i64::MAX)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_sliding_min_max_skips_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8],
      vec![vec![int(10)], vec![OwnedDatum::Null], vec![int(5)]],
    );
    let max_spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Max, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let min_spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Min, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![max_spec, min_spec],
      1,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(
      row_li,
      vec![
        vec![int(10), int(10), int(10)],
        vec![OwnedDatum::Null, int(10), int(10)],
        vec![int(5), int(10), int(5)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_jsonb_object_agg_skips_null_keys_and_slides() -> TestResult {
  use anydb_base::JsonbDoc;

  let rt = MockRuntime::new()?;
  let res: TestResult = rt.block_on(async {
    let input = values(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Null, int(99)],
        vec![OwnedDatum::Text("a".into()), int(1)],
        vec![OwnedDatum::Text("b".into()), int(2)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::AggregatePairExpr(
        AggFunc::JsonbObjectAgg,
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
      ),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::CurrentRow,
        end: Some(FrameBound::Following(1)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Text, SqlType::Int8, SqlType::Jsonb],
    );
    let mut exec = PhysExec::Window(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let json_at = |row_idx: usize| -> String {
      let OwnedDatum::Jsonb(raw) = &row_li[row_idx][2] else {
        panic!("expected jsonb");
      };
      JsonbDoc::from_raw_bytes(raw.clone())
        .expect("jsonb")
        .to_json_string()
    };
    assert_eq!(json_at(0), r#"{"a":1}"#);
    assert_eq!(json_at(1), r#"{"a":1,"b":2}"#);
    assert_eq!(json_at(2), r#"{"b":2}"#);
    Ok(())
  });
  res
}

#[test]
fn advisory_lock_wait_retries_and_wakes_in_async_operators() -> TestResult {
  use std::{
    cell::Cell,
    future::{Future, pending},
    rc::Rc,
  };

  use anydb_exec::{
    Error as ExecError, FilterExec, Predicate, ProjectExec, Result as ExecResult, SysEvalHost,
    SysViewHostSpi,
  };
  use anydb_expr::{ExprNode, FuncId};
  use anydb_plan::{ExprTy, PlanIr};
  use anydb_sql_dialect::{PgDialect, SysViewLookup, SysViewProviderSpi};
  use hio::{
    Either, select,
    sync::{AbortSource, Notify},
    time::sleep,
  };

  #[derive(Clone)]
  struct MockAdvisoryHost {
    locked: Rc<Cell<bool>>,
    notify: Rc<Notify>,
  }

  impl SysViewProviderSpi for MockAdvisoryHost {
    type Value = String;
    type Scan = ();
    type Row = Vec<String>;

    fn is_billing_view(_oid: u32) -> bool {
      false
    }
    fn is_system_relation(_schema: &str, _name: &str) -> bool {
      false
    }
    fn scan_relation(_lookup: &SysViewLookup) -> Option<Self::Scan> {
      None
    }
    fn eval_builtin(_name: &str, _arg_li: &[Self::Value]) -> Option<Self::Value> {
      None
    }
    fn resolve_regclass(_text: &str) -> Option<u32> {
      None
    }
    fn get_setting(_name: &str) -> Option<String> {
      None
    }
  }

  impl SysViewHostSpi for MockAdvisoryHost {
    fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
      if name == "pg_advisory_lock" {
        if self.locked.get() {
          return Err(ExecError::AdvisoryLockWait);
        }
        self.locked.set(true);
        return Ok(OwnedDatum::Null);
      }
      if name == "pg_try_advisory_lock" {
        return Ok(OwnedDatum::Bool(!self.locked.get()));
      }
      Ok(OwnedDatum::Null)
    }

    fn regclass_oid(&self, _text: &str) -> ExecResult<u32> {
      Ok(0)
    }

    fn setting(&self, _name: &str) -> Option<String> {
      None
    }

    fn scan_row_li(&self, _oid: u32, _attrelid: Option<u32>) -> ExecResult<Vec<DataRow>> {
      Ok(Vec::new())
    }

    fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
      let notify = Rc::clone(&self.notify);
      async move {
        notify.notified().await;
        Ok(())
      }
    }
  }

  let rt = MockRuntime::new()?;
  let res: TestResult = rt.block_on(async {
    let locked = Rc::new(Cell::new(true));
    let notify = Rc::new(Notify::new());
    let host = Rc::new(SysEvalHost::new(MockAdvisoryHost {
      locked: Rc::clone(&locked),
      notify: Rc::clone(&notify),
    }));

    let mut plan = PlanIr::new();
    let arg_id = plan
      .push_expr(
        ExprNode::Int8(42),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("arg");
    let start = u32::try_from(plan.expr_arg_li.len()).expect("start");
    plan.expr_arg_li.push(arg_id);
    let end = u32::try_from(plan.expr_arg_li.len()).expect("end");
    let arg_range = start..end;
    let call_id = plan
      .push_expr(
        ExprNode::FuncCall {
          id: FuncId::ExtFunc,
          arg_li: arg_range,
        },
        ExprTy {
          sql_type: SqlType::Void,
          nullable: true,
        },
      )
      .expect("call");
    plan
      .set_func_name(call_id, "pg_advisory_lock")
      .expect("func name");
    let plan_rc = Rc::new(plan);
    let expr = ScalarExpr::Bound {
      plan: Rc::clone(&plan_rc),
      expr: call_id,
      slot: Default::default(),
    };

    // 1. ProjectExec retries cooperatively until unlocked.
    let mut proj = PhysExec::Project(ProjectExec::new(
      values(vec![SqlType::Int8], vec![vec![int(1)]]),
      vec![expr.clone()],
      vec![SqlType::Void],
    ));
    let mut ctx = ExecContext::<PgDialect, MockAdvisoryHost>::new_in(TimeoutBudget::empty())
      .with_sys_host(Rc::clone(&host));
    let chunk = match select(proj.next_chunk(&mut ctx), async {
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res?.expect("project chunk"),
      Either::Right(()) => unreachable!(),
    };
    assert_eq!(chunk.row_len(), 1);
    assert!(locked.get());

    // 2. ValuesExec retries cooperatively when lock is initially held.
    let mut vals = PhysExec::Values(ValuesExec::from_expr_li(
      vec![SqlType::Void],
      vec![vec![expr.clone()]],
    ));
    let chunk = match select(vals.next_chunk(&mut ctx), async {
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res?.expect("values chunk"),
      Either::Right(()) => unreachable!(),
    };
    assert_eq!(chunk.row_len(), 1);
    assert!(locked.get());

    // 3. FilterExec respects deadline and AbortToken cancellation while waiting.
    let mut filter = PhysExec::Filter(FilterExec::new(
      values(vec![SqlType::Int8], vec![vec![int(1)]]),
      Predicate::IsNull(expr.clone()),
      vec![SqlType::Int8],
    ));
    let deadline = Instant::now() + Duration::from_millis(15);
    let mut timeout_ctx = ExecContext::<PgDialect, MockAdvisoryHost>::new_in(TimeoutBudget::new(
      Some(deadline),
      None,
      None,
    ))
    .with_sys_host(Rc::clone(&host));
    let err = filter
      .next_chunk(&mut timeout_ctx)
      .await
      .expect_err("must timeout");
    assert_eq!(err.sqlstate(), "57014");

    // 4. AbortToken cancels a waiting FilterExec immediately.
    let abort_src = AbortSource::new();
    let mut abort_filter = PhysExec::Filter(FilterExec::new(
      values(vec![SqlType::Int8], vec![vec![int(1)]]),
      Predicate::IsNull(expr),
      vec![SqlType::Int8],
    ));
    let mut abort_ctx = ExecContext::<PgDialect, MockAdvisoryHost>::new_in(TimeoutBudget::empty())
      .with_sys_host(Rc::clone(&host))
      .with_abort(abort_src.token());
    let err = match select(abort_filter.next_chunk(&mut abort_ctx), async {
      sleep(Duration::from_millis(5)).await;
      abort_src.abort();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res.expect_err("must cancel"),
      Either::Right(()) => unreachable!(),
    };
    assert_eq!(err.sqlstate(), "57014");
    Ok(())
  });
  res
}
