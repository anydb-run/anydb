#[test]
fn hash_agg_single_key_int_text_composite_and_distinct_set() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Single-key Text GROUP BY (with NULL group key) + DistinctSet (Int + Text + NULL ArrayAgg).
    let text_rows = vec![
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    let mut distinct_cnt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    distinct_cnt.distinct = true;
    let mut distinct_arr = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(1)));
    distinct_arr.distinct = true;
    let mut text_agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Text, SqlType::Int8], text_rows),
      vec![0],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        distinct_cnt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
        distinct_arr,
      ],
      vec![
        SqlType::Text,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8Array,
      ],
    )));
    let out = collect(&mut text_agg).await?;
    assert_eq!(out.len(), 2);
    let g1 = out
      .iter()
      .find(|r| r[0] == OwnedDatum::Text("g1".into()))
      .expect("g1 group");
    assert_eq!(g1[1], OwnedDatum::Int8(4));
    assert_eq!(g1[2], OwnedDatum::Int8(1));
    assert_eq!(g1[3], OwnedDatum::Int8(20));
    assert_eq!(
      g1[4],
      OwnedDatum::Array(
        SqlArray::from_owned_slice(SqlType::Int8, &[OwnedDatum::Int8(10), OwnedDatum::Null])
          .expect("distinct array_agg")
      )
    );

    // 2. Single-key Int GROUP BY + Composite GROUP BY.
    let int_rows = vec![
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(2),
      ],
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Text("y".into()),
        OwnedDatum::Int8(7),
      ],
    ];
    let mut dist_txt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    dist_txt.distinct = true;
    let mut int_agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(
        vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
        int_rows.clone(),
      ),
      vec![0],
      Vec::new(),
      vec![
        dist_txt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
      ],
      vec![SqlType::Int4, SqlType::Int8, SqlType::Int8],
    )));
    let int_out = collect(&mut int_agg).await?;
    assert_eq!(int_out.len(), 2);
    let k1 = int_out
      .iter()
      .find(|r| r[0] == OwnedDatum::Int4(1))
      .expect("k1");
    assert_eq!(k1[1], OwnedDatum::Int8(1));
    assert_eq!(k1[2], OwnedDatum::Int8(5));

    let mut comp_agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int4, SqlType::Text, SqlType::Int8], int_rows),
      vec![0, 1],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2)))],
      vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
    )));
    let comp_out = collect(&mut comp_agg).await?;
    assert_eq!(comp_out.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn datum_text_formats_float_and_scalar() {
  let case_li = [
    (OwnedDatum::Float4(0.1_f32), "0.1"),
    (OwnedDatum::Float8(f64::INFINITY), "Infinity"),
    (OwnedDatum::Float8(f64::NEG_INFINITY), "-Infinity"),
    (OwnedDatum::Float8(f64::NAN), "NaN"),
    (OwnedDatum::Bool(true), "t"),
    (OwnedDatum::Bool(false), "f"),
    (OwnedDatum::Null, "NULL"),
  ];
  for (value, expected) in case_li {
    assert_eq!(datum_text(&value), expected, "{value:?}");
  }
}

#[test]
fn cmp_datum_orders_oid_and_non_finite_numeric_against_int8() {
  let int8 = OwnedDatum::Int8(7);
  let oid = OwnedDatum::Oid(7);
  assert_eq!(cmp_datum(&oid, &int8), Ordering::Equal);
  assert_eq!(cmp_datum(&int8, &oid), Ordering::Equal);
  assert_eq!(cmp_datum(&oid, &OwnedDatum::Uint4(8)), Ordering::Less);
  assert_eq!(cmp_datum(&oid, &OwnedDatum::Float8(7.5)), Ordering::Less);
  let exact = OwnedDatum::Numeric(SqlDecimal::finite("7.00".parse().expect("decimal")));
  assert_eq!(cmp_datum(&oid, &exact), Ordering::Equal);
  assert_eq!(cmp_datum(&exact, &oid), Ordering::Equal);

  for (special, order) in [
    (SqlDecimal::NaN, Ordering::Greater),
    (SqlDecimal::Infinity, Ordering::Greater),
    (SqlDecimal::NegInfinity, Ordering::Less),
  ] {
    let numeric = OwnedDatum::Numeric(special);
    assert_eq!(cmp_datum(&numeric, &int8), order);
    assert_eq!(cmp_datum(&int8, &numeric), order.reverse());
  }
}

#[test]
fn distinct_spills_to_partitions_under_tight_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..200)
      .map(|value| vec![OwnedDatum::Int8(value % 7)])
      .collect();
    let input = value_exec(vec![SqlType::Int8], row_li);
    let exec = DistinctExec::new(input, vec![SqlType::Int8], vec![0])
      .with_work_mem(256)
      .with_spill(hio_spill(256));
    let mut exec = PhysExec::Distinct(Box::new(exec));
    let mut row_li = collect(&mut exec).await?;
    row_li.sort_by(|left, right| cmp_datum(&left[0], &right[0]));
    assert_eq!(
      row_li,
      (0..7)
        .map(|value| vec![OwnedDatum::Int8(value)])
        .collect::<Vec<_>>()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distinct_reset_discards_a_partially_read_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let delta = Rc::new(RefCell::new(
      (0..64)
        .map(|value| vec![OwnedDatum::Int8(1_000 + value)])
        .collect::<Vec<_>>(),
    ));
    let input = Box::new(PhysExec::Delta(DeltaExec::new(
      Rc::clone(&delta),
      vec![SqlType::Int8],
    )));
    let exec = DistinctExec::new(input, vec![SqlType::Int8], vec![0])
      .with_work_mem(1_024)
      .with_spill(hio_spill(1_024));
    let mut exec = PhysExec::Distinct(Box::new(exec));
    let mut ctx = ctx();
    let first = exec
      .next_chunk(&mut ctx)
      .await?
      .expect("first spilled chunk");
    assert!(!first.is_empty());
    // Leave the remaining spilled runs unread and switch to a disjoint input.
    exec.reset()?;
    *delta.borrow_mut() = (0..8).map(|value| vec![OwnedDatum::Int8(value)]).collect();
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    row_li.sort_by(|left, right| cmp_datum(&left[0], &right[0]));
    assert_eq!(
      row_li,
      (0..8)
        .map(|value| vec![OwnedDatum::Int8(value)])
        .collect::<Vec<_>>()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spilled_group_keeps_one_row_per_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = 3_000i64;
    let row_li: Vec<DataRow> = (0..row_cnt)
      .map(|_| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(1)])
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      ],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1024)
    .with_spill(hio_spill(1024));
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let out = collect(&mut exec).await?;
    // A single grouping key arriving in many input chunks must still produce
    // one merged row, not one row per spilled run.
    assert_eq!(out.len(), 1);
    assert_eq!(
      out[0],
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(row_cnt),
        OwnedDatum::Int8(row_cnt),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_without_a_spill_device_reports_the_memory_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..2_000i64)
      .map(|value| vec![OwnedDatum::Int8(value), OwnedDatum::Int8(1)])
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![AggSpec::count_star()],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1024);
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let err = collect(&mut exec).await.expect_err("missing spill device");
    assert!(matches!(err, Error::WorkMemExceeded));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_streams_disk_spill_partitions_within_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = 3_000i64;
    let row_li: Vec<DataRow> = (0..row_cnt)
      .map(|value| vec![OwnedDatum::Int8(value), OwnedDatum::Int8(1)])
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1_024);
    let exec = exec.with_spill(hio_spill(1_024));
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let out = collect(&mut exec).await?;
    assert_eq!(out.len(), usize::try_from(row_cnt).unwrap_or(usize::MAX));
    assert!(out.iter().all(|row| row[1] == OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spilled_partition_without_a_device_reports_the_memory_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Unique keys spill after the first fold; without a device or a statement
    // spill directory the operator must report the memory limit.
    let row_li: Vec<DataRow> = (0..64i64)
      .map(|value| vec![OwnedDatum::Int8(value), OwnedDatum::Int8(1)])
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1);
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let err = collect(&mut exec)
      .await
      .expect_err("a reopened partition must not grow without a device");
    assert!(matches!(err, Error::WorkMemExceeded));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_sub_spills_a_skewed_partition_under_tight_memory() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..200)
      .map(|value| vec![OwnedDatum::Int8(value), OwnedDatum::Int8(1)])
      .collect();
    let input = value_exec(vec![SqlType::Int8, SqlType::Int8], row_li);
    let exec = AggregateExec::new(
      input,
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1));
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let out = collect(&mut exec).await?;
    assert_eq!(out.len(), 200);
    assert!(out.iter().all(|row| row[1] == OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn percentile_empty_group_skips_a_column_fraction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut spec = AggSpec::new(AggFunc::PercentileCont, Some(ScalarExpr::Col(0)));
    spec.delim = Some(ScalarExpr::Col(1));
    spec.within_group_dir = Some(SortDir::Asc);
    let input = value_exec(vec![SqlType::Int8, SqlType::Float8], Vec::new());
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![spec],
      vec![SqlType::Float8],
    )));
    let out = collect(&mut exec).await?;
    assert_eq!(out, vec![vec![OwnedDatum::Null]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn percentile_filtered_group_checks_an_independent_fraction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_li = vec![vec![OwnedDatum::Int8(1), OwnedDatum::Float8(0.5)]];
    let mut bad = AggSpec::new(AggFunc::PercentileCont, Some(ScalarExpr::Col(0)));
    bad.delim = Some(ScalarExpr::value(OwnedDatum::Float8(1.5)));
    bad.filter = Some(Predicate::Always(false));
    bad.within_group_dir = Some(SortDir::Asc);
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Float8], row_li.clone()),
      Vec::new(),
      Vec::new(),
      vec![bad],
      vec![SqlType::Float8],
    )));
    let err = collect(&mut exec)
      .await
      .expect_err("an out-of-range fraction must fail");
    assert!(matches!(err, Error::Invalid(_)));

    // A correlated column fraction cannot be evaluated without a group row.
    let mut corr = AggSpec::new(AggFunc::PercentileCont, Some(ScalarExpr::Col(0)));
    corr.delim = Some(ScalarExpr::Col(1));
    corr.filter = Some(Predicate::Always(false));
    corr.within_group_dir = Some(SortDir::Asc);
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Float8], row_li),
      Vec::new(),
      Vec::new(),
      vec![corr],
      vec![SqlType::Float8],
    )));
    assert_eq!(collect(&mut exec).await?, vec![vec![OwnedDatum::Null]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_agg_large_cardinality_spills_with_bounded_memory() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = 200usize;
    let rows: Vec<DataRow> = (0..row_cnt)
      .map(|value| {
        vec![
          OwnedDatum::Text(format!("g{value}").into()),
          OwnedDatum::Int8(value as i64),
        ]
      })
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Text, SqlType::Int8], rows),
      vec![0],
      Vec::new(),
      vec![AggSpec::count_star()],
      vec![SqlType::Text, SqlType::Int8],
    )
    .with_work_mem(256)
    .with_spill(hio_spill(256));
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let out = collect(&mut exec).await?;
    // Every distinct key must survive the spill/merge path exactly once.
    assert_eq!(out.len(), row_cnt);
    assert!(out.iter().all(|row| row[1] == OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn global_aggregate_skips_group_hashing_across_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![
        int(&[1]),
        int(&[2]),
        vec![OwnedDatum::Null],
        int(&[3]),
        int(&[4]),
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(0))),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0))),
        AggSpec::new(AggFunc::Avg, Some(ScalarExpr::Col(0))),
      ],
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Numeric,
        SqlType::Numeric,
      ],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(5));
    assert_eq!(row_li[0][1], OwnedDatum::Int8(4));
    assert_eq!(
      cmp_datum(&row_li[0][2], &OwnedDatum::Int8(10)),
      Ordering::Equal
    );
    assert_eq!(
      cmp_datum(&row_li[0][3], &OwnedDatum::Float8(2.5)),
      Ordering::Equal
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sum_numeric_keeps_the_argument_scale() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let quantity_li = ["17.00", "0.00", "-3.50"];
    let rows = quantity_li
      .iter()
      .map(|text| {
        let value: SqlDecimal = text.parse().expect("numeric literal");
        vec![OwnedDatum::Numeric(value)]
      })
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Numeric], rows),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    match &row_li[0][0] {
      OwnedDatum::Numeric(total) => assert_eq!(total.to_string(), "13.50"),
      other => panic!("expected numeric sum, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distinct_streams_large_input_in_first_seen_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut input_row_li = Vec::new();
    let mut expected = Vec::new();
    let mut seen_key_li: Vec<i64> = Vec::new();
    for index in 0..2_500i64 {
      let key = index % 2_300;
      input_row_li.push(vec![OwnedDatum::Int8(key), OwnedDatum::Int8(index)]);
      if !seen_key_li.contains(&key) {
        seen_key_li.push(key);
        expected.push(vec![OwnedDatum::Int8(key), OwnedDatum::Int8(index)]);
      }
    }
    let input = value_exec(vec![SqlType::Int8, SqlType::Int8], input_row_li);
    let exec = DistinctExec::new(input, vec![SqlType::Int8, SqlType::Int8], vec![0])
      .with_work_mem(64 * 1024 * 1024);
    let mut exec = PhysExec::Distinct(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distinct_spill_preserves_null_and_first_row() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut input_row_li = Vec::new();
    let mut expected = Vec::new();
    let mut key_li: Vec<(OwnedDatum, OwnedDatum)> = Vec::new();
    for index in 0..3_000i64 {
      let key = if index % 17 == 0 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Int8(index % 11)
      };
      let tag = match index % 5 {
        0 => OwnedDatum::Null,
        1 => OwnedDatum::Text("alpha".into()),
        2 => OwnedDatum::Text("beta".into()),
        3 => OwnedDatum::Text("alpha".into()),
        _ => OwnedDatum::Text("gamma".into()),
      };
      let row = vec![key, tag, OwnedDatum::Int8(index)];
      let duplicate = key_li.iter().any(|(left_key, left_tag)| {
        cmp_datum(left_key, &row[0]) == Ordering::Equal
          && cmp_datum(left_tag, &row[1]) == Ordering::Equal
      });
      if !duplicate {
        key_li.push((row[0].clone(), row[1].clone()));
        expected.push(row.clone());
      }
      input_row_li.push(row);
    }
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      input_row_li,
    );
    let exec = DistinctExec::new(
      input,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![0, 1],
    )
    .with_work_mem(512)
    .with_spill(hio_spill(512));
    let mut exec = PhysExec::Distinct(Box::new(exec));
    let mut row_li = collect(&mut exec).await?;
    row_li.sort_by(|left, right| {
      cmp_datum(&left[0], &right[0]).then_with(|| cmp_datum(&left[1], &right[1]))
    });
    expected.sort_by(|left, right| {
      cmp_datum(&left[0], &right[0]).then_with(|| cmp_datum(&left[1], &right[1]))
    });
    assert_eq!(row_li, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_agg_respects_smaller_context_spill_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..400i64)
      .map(|value| vec![OwnedDatum::Int8(value), OwnedDatum::Int8(1)])
      .collect();
    let exec = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(64 * 1024 * 1024)
    .with_spill(hio_spill(256));
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut run_ctx = ctx()
      .with_work_mem(64 * 1024 * 1024)
      .with_spill_work_mem(256);
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut run_ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out.len(), 400);
    assert!(out.iter().all(|row| row[1] == OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn single_group_unbounded_aggregates_report_memory_limit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..64)
      .map(|_| vec![OwnedDatum::Text("payload-payload-payload-payload".into())])
      .collect();
    for (func, out_ty) in [
      (AggFunc::ArrayAgg, SqlType::TextArray),
      (AggFunc::StringAgg, SqlType::Text),
    ] {
      let mut spec = AggSpec::new(func, Some(ScalarExpr::Col(0)));
      if func == AggFunc::StringAgg {
        spec.delim = Some(ScalarExpr::Const(OwnedDatum::Text(",".into())));
      }
      let exec = AggregateExec::new(
        value_exec(vec![SqlType::Text], row_li.clone()),
        Vec::new(),
        Vec::new(),
        vec![spec],
        vec![out_ty],
      )
      .with_work_mem(512)
      .with_spill(hio_spill(512));
      let mut exec = PhysExec::Aggregate(Box::new(exec));
      let err = collect(&mut exec)
        .await
        .expect_err("an unbounded single group must not exceed work_mem");
      assert!(matches!(err, Error::WorkMemExceeded));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
