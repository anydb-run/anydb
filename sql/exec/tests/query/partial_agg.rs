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

  let one = PartialVar::from_variance(1, 4.0, 0.0, true);
  assert_eq!(one.var_samp(), None);
  let two = PartialVar::from_variance(2, 7.0, 0.5, true);
  assert_eq!(two.var_samp(), Some(0.5));
}

#[test]
fn partial_variance_stays_exact_with_large_offset() {
  let mut var = PartialVar::default();
  for number in [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0] {
    var.push(number);
  }
  assert_eq!(var.var_samp(), Some(1.0));
  assert!((var.var_pop().unwrap_or(f64::NAN) - 2.0 / 3.0).abs() < 1e-12);

  let mut merged = PartialVar::default();
  let mut left = PartialVar::default();
  left.push(1e9 + 1.0);
  left.push(1e9 + 2.0);
  let mut right = PartialVar::default();
  right.push(1e9 + 3.0);
  merged.merge(left);
  merged.merge(right);
  assert_eq!(merged.var_samp(), Some(1.0));
}

async fn run_partial(
  func: AggFunc,
  ty: SqlType,
  row_li: Vec<DataRow>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let input = value_exec(vec![SqlType::Int8, ty], row_li);
  let spec = AggSpec::new(func, None).with_partial_state(PartialStateCol {
    count: 0,
    sum: 1,
    variance: None,
  });
  let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    input,
    Vec::new(),
    Vec::new(),
    vec![spec],
    vec![ty],
  )));
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  collect(&mut exec, &mut ctx).await
}

#[test]
fn partial_min_max_support_non_numeric_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let case_li = [
      (
        SqlType::Text,
        vec![
          vec![int(1), OwnedDatum::Text("b".into())],
          vec![int(1), OwnedDatum::Text("a".into())],
        ],
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("b".into()),
      ),
      (
        SqlType::Date,
        vec![
          vec![int(1), OwnedDatum::Date(20)],
          vec![int(1), OwnedDatum::Date(10)],
        ],
        OwnedDatum::Date(10),
        OwnedDatum::Date(20),
      ),
      (
        SqlType::Uuid,
        vec![
          vec![
            int(1),
            OwnedDatum::Uuid("00000000-0000-0000-0000-000000000002".parse()?),
          ],
          vec![
            int(1),
            OwnedDatum::Uuid("00000000-0000-0000-0000-000000000001".parse()?),
          ],
        ],
        OwnedDatum::Uuid("00000000-0000-0000-0000-000000000001".parse()?),
        OwnedDatum::Uuid("00000000-0000-0000-0000-000000000002".parse()?),
      ),
    ];
    for (ty, row_li, min, max) in case_li {
      assert_eq!(
        run_partial(AggFunc::Min, ty, row_li.clone()).await?,
        vec![vec![min]]
      );
      assert_eq!(
        run_partial(AggFunc::Max, ty, row_li).await?,
        vec![vec![max]]
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_avg_rejects_a_non_numeric_sum_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), OwnedDatum::Text("x".into())]],
    );
    let spec = AggSpec::new(AggFunc::Avg, None).with_partial_state(PartialStateCol {
      count: 0,
      sum: 1,
      variance: None,
    });
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![spec],
      vec![SqlType::Float8],
    )));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let err = collect(&mut exec, &mut ctx)
      .await
      .expect_err("a non-numeric avg sum column must fail");
    assert!(matches!(
      err.downcast_ref::<Error>(),
      Some(Error::Invalid(_))
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_state_supports_every_two_stage_family() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    struct Case {
      func: AggFunc,
      row_li: Vec<DataRow>,
      expected: OwnedDatum,
    }
    let case_li = vec![
      Case {
        func: AggFunc::Count,
        row_li: vec![vec![int(2)], vec![int(3)]],
        expected: int(5),
      },
      Case {
        func: AggFunc::Sum,
        row_li: vec![vec![int(3)], vec![int(4)]],
        expected: int(7),
      },
      Case {
        func: AggFunc::Min,
        row_li: vec![vec![int(4)], vec![int(9)]],
        expected: int(4),
      },
      Case {
        func: AggFunc::Max,
        row_li: vec![vec![int(4)], vec![int(9)]],
        expected: int(9),
      },
      Case {
        func: AggFunc::BitAnd,
        row_li: vec![vec![int(7)], vec![int(3)]],
        expected: int(3),
      },
      Case {
        func: AggFunc::BitOr,
        row_li: vec![vec![int(4)], vec![int(1)]],
        expected: int(5),
      },
    ];
    for case in case_li {
      let input = value_exec(vec![SqlType::Int8], case.row_li);
      let spec = AggSpec::new(case.func, None).with_partial_state(PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      });
      let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
        input,
        Vec::new(),
        Vec::new(),
        vec![spec],
        vec![SqlType::Int8],
      )));
      let mut ctx = ExecContext::new(TimeoutBudget::empty());
      let row_li = collect(&mut exec, &mut ctx).await?;
      assert_eq!(row_li, vec![vec![case.expected]], "{:?}", case.func);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
