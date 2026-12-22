#[test]
fn two_stage_variance_null_semantics() {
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
  run_partial_merge(func, ty, ty, row_li).await
}

async fn run_partial_merge(
  func: AggFunc,
  input_ty: SqlType,
  out_ty: SqlType,
  row_li: Vec<DataRow>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let input = value_exec(vec![SqlType::Int8, input_ty], row_li);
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
    vec![out_ty],
  )));
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
      Case {
        func: AggFunc::BitXor,
        row_li: vec![vec![int(6)], vec![int(3)]],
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
      let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
      let row_li = collect(&mut exec, &mut ctx).await?;
      assert_eq!(row_li, vec![vec![case.expected]], "{:?}", case.func);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_numeric_sum_avg_and_int_sum_merge_exactly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let decimal = |text: &str| -> SqlDecimal { text.parse().expect("numeric literal") };
    let sum_row_li = vec![
      vec![
        int(1),
        OwnedDatum::Numeric(decimal("12345678901234567890.25")),
      ],
      vec![int(1), OwnedDatum::Numeric(decimal("0.75"))],
    ];
    let sum =
      run_partial_merge(AggFunc::Sum, SqlType::Numeric, SqlType::Numeric, sum_row_li).await?;
    match &sum[0][0] {
      OwnedDatum::Numeric(total) => assert_eq!(total.to_string(), "12345678901234567891.00"),
      other => panic!("expected numeric sum, got {other:?}"),
    }

    // The partial decimal sum narrows to `int8` without an `f64` round trip.
    let narrowed = run_partial_merge(
      AggFunc::Sum,
      SqlType::Numeric,
      SqlType::Int8,
      vec![
        vec![int(1), OwnedDatum::Numeric(decimal("9007199254740993"))],
        vec![int(1), OwnedDatum::Numeric(decimal("2"))],
      ],
    )
    .await?;
    assert_eq!(narrowed, vec![vec![int(9_007_199_254_740_995)]]);

    let overflow = run_partial_merge(
      AggFunc::Sum,
      SqlType::Numeric,
      SqlType::Int8,
      vec![
        vec![int(1), OwnedDatum::Numeric(decimal("9223372036854775807"))],
        vec![int(1), OwnedDatum::Numeric(decimal("1"))],
      ],
    )
    .await;
    let overflow = match overflow {
      Ok(rows) => return Err(format!("expected bigint overflow, got {rows:?}").into()),
      Err(error) => error,
    };
    assert!(matches!(
      overflow.downcast_ref::<Error>(),
      Some(Error::Invalid(_))
    ));

    let avg_row_li = vec![
      vec![int(2), OwnedDatum::Numeric(decimal("10.00"))],
      vec![int(3), OwnedDatum::Numeric(decimal("20.00"))],
    ];
    let avg =
      run_partial_merge(AggFunc::Avg, SqlType::Numeric, SqlType::Numeric, avg_row_li).await?;
    match &avg[0][0] {
      OwnedDatum::Numeric(value) => assert_eq!(value.to_string(), "6.0000000000000000"),
      other => panic!("expected numeric avg, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_empty_and_all_null_merge_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let decimal = |text: &str| -> SqlDecimal { text.parse().expect("numeric literal") };
    for func in [AggFunc::Sum, AggFunc::Avg] {
      let empty = run_partial_merge(func, SqlType::Numeric, SqlType::Numeric, Vec::new()).await?;
      assert_eq!(empty, vec![vec![OwnedDatum::Null]], "{func:?}");
      let all_null = run_partial_merge(
        func,
        SqlType::Numeric,
        SqlType::Numeric,
        vec![
          vec![int(0), OwnedDatum::Null],
          vec![int(0), OwnedDatum::Null],
        ],
      )
      .await?;
      assert_eq!(all_null, vec![vec![OwnedDatum::Null]], "{func:?}");
    }
    for func in [AggFunc::Min, AggFunc::Max] {
      let all_null = run_partial(func, SqlType::Int8, vec![vec![int(0), OwnedDatum::Null]]).await?;
      assert_eq!(all_null, vec![vec![OwnedDatum::Null]], "{func:?}");
    }
    let count_empty =
      run_partial_merge(AggFunc::Count, SqlType::Uint8, SqlType::Int8, Vec::new()).await?;
    assert_eq!(count_empty, vec![vec![int(0)]]);
    let count_zero = run_partial_merge(
      AggFunc::Count,
      SqlType::Uint8,
      SqlType::Int8,
      vec![
        vec![int(0), OwnedDatum::Null],
        vec![int(0), OwnedDatum::Null],
      ],
    )
    .await?;
    assert_eq!(count_zero, vec![vec![int(0)]]);

    // An empty region contributes no rows to `avg`; a populated region
    // after it still finalizes with the exact scale.
    let avg = run_partial_merge(
      AggFunc::Avg,
      SqlType::Numeric,
      SqlType::Numeric,
      vec![
        vec![OwnedDatum::Uint8(0), OwnedDatum::Null],
        vec![OwnedDatum::Uint8(2), OwnedDatum::Numeric(decimal("10.00"))],
      ],
    )
    .await?;
    match &avg[0][0] {
      OwnedDatum::Numeric(value) => assert_eq!(value.to_string(), "5.0000000000000000"),
      other => panic!("expected numeric avg, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_grouped_merge_repeats_and_null_group_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let decimal = |text: &str| -> SqlDecimal { text.parse().expect("numeric literal") };
    let input = value_exec(
      vec![SqlType::Uint8, SqlType::Numeric, SqlType::Text],
      vec![
        vec![
          OwnedDatum::Uint8(2),
          OwnedDatum::Numeric(decimal("5.00")),
          OwnedDatum::Text("a".into()),
        ],
        vec![
          OwnedDatum::Uint8(3),
          OwnedDatum::Numeric(decimal("7.00")),
          OwnedDatum::Text("a".into()),
        ],
        vec![
          OwnedDatum::Uint8(1),
          OwnedDatum::Numeric(decimal("3.00")),
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Uint8(3),
          OwnedDatum::Numeric(decimal("4.00")),
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Uint8(0),
          OwnedDatum::Null,
          OwnedDatum::Text("b".into()),
        ],
      ],
    );
    let count = AggSpec::new(AggFunc::Count, None).with_partial_state(PartialStateCol {
      count: 0,
      sum: 0,
      variance: None,
    });
    let sum = AggSpec::new(AggFunc::Sum, None).with_partial_state(PartialStateCol {
      count: 0,
      sum: 1,
      variance: None,
    });
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      vec![2],
      Vec::new(),
      vec![count, sum],
      vec![SqlType::Text, SqlType::Int8, SqlType::Numeric],
    )));
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Text("a".into()),
          int(5),
          OwnedDatum::Numeric(decimal("12.00")),
        ],
        vec![
          OwnedDatum::Null,
          int(4),
          OwnedDatum::Numeric(decimal("7.00")),
        ],
        vec![OwnedDatum::Text("b".into()), int(0), OwnedDatum::Null,],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

struct PartialLeaf {
  scan_id: PlanId,
  rows: Vec<DataRow>,
}

impl LeafBuilder<ScopedMemKvStore> for PartialLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Uint8, SqlType::Numeric],
      self.rows.clone(),
    )))))
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    (scan_id == self.scan_id).then(|| PartialAggLayout {
      out_ty: vec![SqlType::Uint8, SqlType::Numeric],
      agg_state_li: vec![PartialStateCol {
        count: 0,
        sum: 1,
        variance: None,
      }],
      group_col_li: Vec::new(),
      group_expr_li: Vec::new(),
      streamed: false,
    })
  }
}

type PartialPlan = (PlanIr, PlanId);

fn partial_avg_plan(having_threshold: Option<&str>) -> Result<PartialPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  plan.col_ref_li.push(ColId::new(1));
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: 0..1,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let int8_ty = ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  };
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  };
  let num_ty = ExprTy {
    sql_type: SqlType::Numeric,
    nullable: true,
  };
  let col = plan.push_expr(ExprNode::Column(0), int8_ty)?;
  let zero = plan.push_expr(ExprNode::Int8(0), int8_ty)?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: PlanBinaryOp::Gt,
      left: col,
      right: zero,
    },
    bool_ty,
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let item = plan.push_agg_item(AggItem {
    func: AggFunc::Avg,
    arg: Some(col),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let having = match having_threshold {
    Some(text) => {
      let slot = plan.push_slot(Slot::Aggregate(0))?;
      let agg_value = plan.push_expr(ExprNode::Param(slot), num_ty)?;
      let lit_slot = plan.push_slot(Slot::Literal(BoundValue::Numeric(text.to_owned())))?;
      let lit = plan.push_expr(ExprNode::Param(lit_slot), num_ty)?;
      Some(plan.push_expr(
        ExprNode::Binary {
          op: PlanBinaryOp::Gt,
          left: agg_value,
          right: lit,
        },
        bool_ty,
      )?)
    }
    None => None,
  };
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: filter,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having,
    grouping_set_li: Vec::new(),
  })))?;
  plan.root = agg;
  Ok((plan, scan))
}

#[test]
fn compiled_partial_aggregate_skips_pushed_filter_and_keeps_having() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let decimal = |text: &str| -> SqlDecimal { text.parse().expect("numeric literal") };
    let rows = vec![
      vec![OwnedDatum::Uint8(2), OwnedDatum::Numeric(decimal("10.00"))],
      vec![OwnedDatum::Uint8(3), OwnedDatum::Numeric(decimal("20.00"))],
    ];
    for (threshold, expected) in [
      (
        Some("4"),
        vec![vec![OwnedDatum::Numeric(decimal("6.0000000000000000"))]],
      ),
      (Some("7"), Vec::new()),
    ] {
      let (plan, scan_id) = partial_avg_plan(threshold)?;
      let leaf = Rc::new(RefCell::new(PartialLeaf {
        scan_id,
        rows: rows.clone(),
      }));
      let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
      let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
      let out = collect(&mut exec, &mut ctx).await?;
      assert_eq!(out, expected, "threshold={threshold:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
