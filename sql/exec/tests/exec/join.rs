#[test]
fn hash_join_supports_every_kind_and_not_in_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let build = vec![int(&[2]), int(&[3]), int(&[4])];
    let probe = vec![int(&[1]), int(&[2]), int(&[3])];
    for (kind, width, expected) in [
      (JoinKind::Inner, 2, 2),
      (JoinKind::Left, 2, 3),
      (JoinKind::Right, 2, 3),
      (JoinKind::Full, 2, 4),
      (JoinKind::Semi, 1, 2),
      (JoinKind::Anti, 1, 1),
      (JoinKind::AntiNullAware, 1, 1),
    ] {
      let exec = HashJoinExec::new(
        value_exec(vec![SqlType::Int8], build.clone()),
        value_exec(vec![SqlType::Int8], probe.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      );
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), expected, "join kind {kind:?}");
    }
    let null_build = vec![int(&[2]), vec![OwnedDatum::Null]];
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], null_build),
      value_exec(vec![SqlType::Int8], probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert!(collect(&mut exec).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn external_sort_is_ordered() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![int(&[9]), int(&[1]), int(&[5]), int(&[3])],
    );
    let mut sorted = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut sorted).await?;
    assert_eq!(row_li, vec![int(&[1]), int(&[3]), int(&[5]), int(&[9])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_empty_build_pads_left_and_keeps_anti_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let probe = vec![vec![OwnedDatum::Null], int(&[1])];
    for (kind, width) in [
      (JoinKind::Left, 2),
      (JoinKind::Anti, 1),
      (JoinKind::AntiNullAware, 1),
    ] {
      let exec = HashJoinExec::new(
        value_exec(vec![SqlType::Int8], Vec::new()),
        value_exec(vec![SqlType::Int8], probe.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      );
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), 2, "join kind {kind:?}");
      if kind == JoinKind::Left {
        assert_eq!(row_li[0], vec![OwnedDatum::Null, OwnedDatum::Null]);
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_is_per_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cell = |value: i64| OwnedDatum::Int8(value);
    let build = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(1), OwnedDatum::Null]],
    );
    let probe = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(2), cell(3)], vec![cell(1), cell(5)]],
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    // `(2, 3) NOT IN ((1, NULL))` is TRUE, while `(1, 5)` is UNKNOWN.
    assert_eq!(row_li, vec![vec![cell(2), cell(3)]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn top_n_offset_keeps_a_bounded_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      [5, 1, 3, 4, 2]
        .into_iter()
        .map(|value| vec![OwnedDatum::Int8(value)])
        .collect(),
    );
    let sort = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_limit(3),
    ));
    let mut exec = PhysExec::Limit(LimitExec::new(Box::new(sort), vec![SqlType::Int8], 2, 1));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![OwnedDatum::Int8(2)], vec![OwnedDatum::Int8(3)]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_handles_null_probe_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cell = |value: i64| OwnedDatum::Int8(value);
    let build = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(1), cell(2)]],
    );
    let probe = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![OwnedDatum::Null, cell(5)],
        vec![OwnedDatum::Null, cell(2)],
      ],
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    // `(NULL, 5)` is definitely unequal on the second column; `(NULL, 2)` is
    // UNKNOWN because the first pair is NULL and the second is equal.
    assert_eq!(row_li, vec![vec![OwnedDatum::Null, cell(5)]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_hash_join_streams_partitions_under_tight_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cell = |value: i64| OwnedDatum::Int8(value);
    let build = value_exec(
      vec![SqlType::Int8],
      (0..64).map(|value| vec![cell(value)]).collect(),
    );
    let probe = value_exec(
      vec![SqlType::Int8],
      (0..64).map(|value| vec![cell(value)]).collect(),
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 64);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_anti_null_aware_keeps_per_column_semantics() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cell = |value: i64| OwnedDatum::Int8(value);
    let build = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(1), OwnedDatum::Null]],
    );
    let probe = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(2), cell(3)], vec![cell(1), cell(5)]],
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?, vec![vec![cell(2), cell(3)]]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_anti_null_aware_checks_null_probe_against_all_build_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cell = |value: i64| OwnedDatum::Int8(value);
    let build = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![cell(1), cell(5)]],
    );
    let probe = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![OwnedDatum::Null, cell(5)],
        vec![OwnedDatum::Null, cell(6)],
      ],
    );
    let exec = HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(
      collect(&mut exec).await?,
      vec![vec![OwnedDatum::Null, cell(6)]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_hash_join_keeps_every_build_row_beyond_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row = |value: i64| vec![OwnedDatum::Int8(value)];
    let mut build_row_li: Vec<DataRow> = (0..150).map(row).collect();
    build_row_li.extend((0..150).map(row));
    let probe_row_li: Vec<DataRow> = (0..150).map(row).collect();
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    // Every probe key matches both spilled build copies even though the build
    // partition is rescanned in many one-row blocks under `work_mem = 1`.
    assert_eq!(collect(&mut exec).await?.len(), 300);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_hash_join_full_join_emits_spilled_unmatched_build() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row = |value: i64| vec![OwnedDatum::Int8(value)];
    let build_row_li: Vec<DataRow> = (0..90).map(row).collect();
    let probe_row_li: Vec<DataRow> = (90..180).map(row).collect();
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Full,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    let unmatched_build = row_li
      .iter()
      .filter(|row| row[0] == OwnedDatum::Null && row[1] != OwnedDatum::Null)
      .count();
    let unmatched_probe = row_li
      .iter()
      .filter(|row| row[0] != OwnedDatum::Null && row[1] == OwnedDatum::Null)
      .count();
    assert_eq!((unmatched_build, unmatched_probe), (90, 90));
    assert_eq!(row_li.len(), 180);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_hash_join_semi_and_anti_keep_one_copy() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row = |value: i64| vec![OwnedDatum::Int8(value)];
    let build_row_li: Vec<DataRow> = vec![row(1), row(1), row(2), row(3)];
    let probe_row_li: Vec<DataRow> = vec![row(1), row(2), row(4)];
    for (kind, expected) in [
      (JoinKind::Semi, vec![row(1), row(2)]),
      (JoinKind::Anti, vec![row(4)]),
    ] {
      let exec = HashJoinExec::new(
        value_exec(vec![SqlType::Int8], build_row_li.clone()),
        value_exec(vec![SqlType::Int8], probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1))
      .with_probe_spill(hio_spill(1));
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      assert_eq!(collect(&mut exec).await?, expected, "join kind {kind:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sorted_reset_drops_previous_spill_runs() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(vec![SqlType::Int8], vec![int(&[3]), int(&[1]), int(&[2])]);
    let sort = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let mut exec = sort;
    let first = collect(&mut exec).await?;
    assert_eq!(first, vec![int(&[1]), int(&[2]), int(&[3])]);
    exec.reset()?;
    let second = collect(&mut exec).await?;
    // A reset must not merge the previous evaluation's runs into the new one.
    assert_eq!(second, first);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_keeps_exact_snowflake_identifier_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Values above 2^53 collapse into one `f64`; the exact integer hash must
    // still keep each build key in its own bucket.
    let base = (1_i64 << 60) + 1;
    let build = vec![
      int(&[base]),
      int(&[base + 2]),
      int(&[base + 4]),
      int(&[base + 6]),
    ];
    let probe = vec![
      int(&[base]),
      int(&[base + 1]),
      int(&[base + 2]),
      int(&[base + 7]),
    ];
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build),
      value_exec(vec![SqlType::Int8], probe.clone()),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    for row in &row_li {
      assert_eq!(row[0], row[1]);
    }

    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], vec![int(&[base]), int(&[base + 2])]),
      value_exec(vec![SqlType::Int8], probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 4);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sort_uses_compact_keys_for_a_high_column_slot() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("b".into()),
        OwnedDatum::Text("c".into()),
        OwnedDatum::Int8(30),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Text("d".into()),
        OwnedDatum::Text("e".into()),
        OwnedDatum::Text("f".into()),
        OwnedDatum::Null,
      ],
      vec![
        OwnedDatum::Int8(3),
        OwnedDatum::Text("g".into()),
        OwnedDatum::Text("h".into()),
        OwnedDatum::Text("i".into()),
        OwnedDatum::Int8(10),
      ],
    ];
    let input = value_exec(
      vec![
        SqlType::Int8,
        SqlType::Text,
        SqlType::Text,
        SqlType::Text,
        SqlType::Int8,
      ],
      rows,
    );
    let mut sorted = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![
          SqlType::Int8,
          SqlType::Text,
          SqlType::Text,
          SqlType::Text,
          SqlType::Int8,
        ],
        vec![SortKeySpec {
          col: 4,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut sorted).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0][4], OwnedDatum::Int8(10));
    assert_eq!(row_li[1][4], OwnedDatum::Int8(30));
    assert_eq!(row_li[2][4], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_wide_duplicate_build_rows_stay_within_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let payload = "w".repeat(64);
    let build_row_li: Vec<DataRow> = (0..120)
      .map(|value| {
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Text(format!("{payload}{value}").into()),
        ]
      })
      .collect();
    let probe_row_li = vec![vec![OwnedDatum::Int8(1)]];
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Text], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
    )
    .with_work_mem(4_096)
    .with_spill(hio_spill(4_096))
    .with_probe_spill(hio_spill(4_096));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 120);
    assert!(
      row_li
        .iter()
        .all(|row| row[0] == OwnedDatum::Int8(1) && row[1] == OwnedDatum::Int8(1))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_duplicate_fanout_resumes_across_output_batches() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut build_row_li: Vec<DataRow> = (0..1_500)
      .map(|value| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(value)])
      .collect();
    build_row_li.extend((0..3_000).map(|value| vec![OwnedDatum::Null, OwnedDatum::Int8(value)]));
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(240 * 1024)
    .with_spill(hio_spill(240 * 1024))
    .with_probe_spill(hio_spill(240 * 1024));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let mut run_ctx = ctx();
    let mut chunk_cnt = 0usize;
    let mut row_cnt = 0usize;
    let mut sum = 0i64;
    while let Some(chunk) = exec.next_chunk(&mut run_ctx).await? {
      chunk_cnt = chunk_cnt.saturating_add(1);
      for row in chunk.row_iter() {
        row_cnt = row_cnt.saturating_add(1);
        let OwnedDatum::Int8(value) = row[2] else {
          return Err("duplicate fanout produced a non-integer build value".into());
        };
        sum = sum.saturating_add(value);
      }
    }
    assert_eq!(row_cnt, 1_500);
    assert!(chunk_cnt > 1, "duplicate fanout must resume across batches");
    assert_eq!(sum, 1_124_250);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_fits_path_accounts_hash_and_match_budget() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut build_row_li: Vec<DataRow> = (0..1_500)
      .map(|value| vec![OwnedDatum::Int8(1), OwnedDatum::Int8(value)])
      .collect();
    build_row_li.extend((0..3_000).map(|value| vec![OwnedDatum::Null, OwnedDatum::Int8(value)]));
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(160 * 1024)
    .with_spill(hio_spill(160 * 1024))
    .with_probe_spill(hio_spill(160 * 1024));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 1_500);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_small_budget_skips_runtime_filter_without_error() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let build_row_li: Vec<DataRow> = (0..32)
      .map(|value| vec![OwnedDatum::Text(format!("k{value}").into())])
      .collect();
    let probe_row_li = build_row_li.clone();
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Text], build_row_li),
      value_exec(vec![SqlType::Text], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Text, SqlType::Text],
    )
    .with_work_mem(1)
    .with_spill(hio_spill(1))
    .with_probe_spill(hio_spill(1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 32);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv9_26_build_hash_li_counts_toward_work_mem_and_triggers_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 4,096 rows of 1 Int8 column:
    // - payload ~32 KiB, RowHandle ~32 KiB, bucket ~64 KiB, build_hash_li ~64 KiB (16 B/row).
    // A 160 KiB budget fits without build_hash_li (~130 KiB), but must spill once
    // build_hash_li is included (~194 KiB > 160 KiB).
    let row_cnt = 4_096_i64;
    let build_row_li: Vec<DataRow> = (0..row_cnt).map(|v| vec![OwnedDatum::Int8(v)]).collect();
    let probe_row_li: Vec<DataRow> = (0..16).map(|v| vec![OwnedDatum::Int8(v)]).collect();
    let tight_budget = 160 * 1024;

    let mut no_spill = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(vec![SqlType::Int8], build_row_li.clone()),
        value_exec(vec![SqlType::Int8], probe_row_li.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8],
      )
      .with_work_mem(tight_budget),
    ));
    let mut run_ctx = ctx();
    let err = no_spill
      .next_chunk(&mut run_ctx)
      .await
      .expect_err("tight budget including build_hash_li must request spill");
    assert!(matches!(err, Error::WorkMemExceeded));

    let with_spill = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(tight_budget)
    .with_spill(hio_spill(tight_budget))
    .with_probe_spill(hio_spill(tight_budget));
    let mut with_spill = PhysExec::HashJoin(Box::new(with_spill));
    assert_eq!(collect(&mut with_spill).await?.len(), 16);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
