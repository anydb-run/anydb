use super::*;

#[test]
fn gv1_34_grace_block_output_bytes_stay_bounded_and_keep_full_outer_rows() -> TestResult {
  let rt = Runtime::new()?;
  let dir = SpillDir::new("grace-out-bytes")?;
  rt.block_on(Box::pin(async {
    const BUDGET: usize = 8 * 1024;
    const MATCHED_CNT: usize = 100_000;
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Text];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
    ];
    let narrow = "b".to_owned();
    let wide_build = "U".repeat(1024);
    let mut build_rows: Vec<DataRow> = (0..MATCHED_CNT as i64)
      .map(|id| {
        vec![
          OwnedDatum::Int8(7),
          OwnedDatum::Int8(0),
          OwnedDatum::Int8(id),
          OwnedDatum::Text(narrow.clone().into()),
        ]
      })
      .collect();
    // Unmatched build rows: two narrow rows precede an over-budget row so a
    // non-empty pending batch must flush before the overwide row is emitted.
    for offset in 0..10_i64 {
      let id = MATCHED_CNT as i64 + offset;
      let text = match offset {
        0 | 1 => "u".to_owned(),
        2 => "W".repeat(BUDGET),
        _ => wide_build.clone(),
      };
      build_rows.push(vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Int8(5),
        OwnedDatum::Int8(id),
        OwnedDatum::Text(text.into()),
      ]);
    }
    let mut probe_rows = vec![vec![
      OwnedDatum::Int8(7),
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(0),
      OwnedDatum::Text("P".repeat(512).into()),
    ]];
    // NULL-key probes route to GRACE_NULL_PART and exercise unmatched-probe
    // batching. Two narrow rows precede a row that exceeds the budget alone.
    let null_narrow = "N".repeat(1024);
    for id in 0..2_i64 {
      probe_rows.push(vec![
        OwnedDatum::Null,
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(300 + id),
        OwnedDatum::Text(null_narrow.clone().into()),
      ]);
    }
    probe_rows.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(0),
      OwnedDatum::Int8(200),
      OwnedDatum::Text("N".repeat(BUDGET).into()),
    ]);
    for id in 0..12_i64 {
      probe_rows.push(vec![
        OwnedDatum::Null,
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(100 + id),
        OwnedDatum::Text(null_narrow.clone().into()),
      ]);
    }
    // The residual keeps flag-5 build rows unmatched while flag-0 rows fan out.
    let residual = Predicate::Gt(ScalarExpr::Col(1), ScalarExpr::Col(5));
    let keys = vec![ScalarExpr::Col(0)];

    let mut mem_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), build_rows.clone()),
        values_exec(schema.clone(), probe_rows.clone()),
        keys.clone(),
        keys.clone(),
        JoinKind::Full,
        out_ty.clone(),
      )
      .with_work_mem(usize::MAX)
      .with_residual(residual.clone()),
    ));
    let mut mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut expected = drain_exec(&mut mem_exec, &mut mem_ctx).await?;
    expected.sort_by_key(row_order_key);

    let mut grace_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), build_rows.clone()),
        values_exec(schema.clone(), probe_rows),
        keys.clone(),
        keys,
        JoinKind::Full,
        out_ty.clone(),
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET))
      .with_probe_spill(dir.spill(BUDGET))
      .with_residual(residual),
    ));
    let mut grace_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let (mut got, batch_row_cnt_li) =
      drain_verified_batches(&mut grace_exec, &mut grace_ctx, BUDGET).await?;
    let max_batch_rows = batch_row_cnt_li.iter().copied().max().unwrap_or(0);
    assert!(
      max_batch_rows < DEFAULT_CHUNK_ROW_CNT,
      "byte budget must cap rows below the row-count batch cap"
    );
    assert!(
      batch_row_cnt_li.iter().any(|&cnt| cnt > 1),
      "expected multi-row batches under the byte budget"
    );
    assert!(
      got.iter().any(|row| row_logical_bytes(row) > BUDGET),
      "expected an over-budget output row"
    );

    let mut matched_ids: Vec<i64> = got
      .iter()
      .filter_map(|row| match (&row[0], &row[4], &row[6]) {
        (OwnedDatum::Int8(_), OwnedDatum::Int8(_), OwnedDatum::Int8(id)) => Some(*id),
        _ => None,
      })
      .collect();
    matched_ids.sort_unstable();
    let expected_ids: Vec<i64> = (0..MATCHED_CNT as i64).collect();
    assert_eq!(
      matched_ids, expected_ids,
      "matched fan-out lost or duplicated build rows"
    );
    let unmatched_probe_cnt = got
      .iter()
      .filter(|row| row[0].is_null() && row[4].is_null())
      .count();
    let mut unmatched_build_ids: Vec<i64> = got
      .iter()
      .filter_map(|row| match (&row[0], &row[4], &row[6]) {
        (OwnedDatum::Null, OwnedDatum::Int8(_), OwnedDatum::Int8(id)) => Some(*id),
        _ => None,
      })
      .collect();
    unmatched_build_ids.sort_unstable();
    assert_eq!(unmatched_probe_cnt, 15);
    assert_eq!(
      unmatched_build_ids,
      (MATCHED_CNT as i64..MATCHED_CNT as i64 + 10).collect::<Vec<_>>()
    );

    got.sort_by_key(row_order_key);
    assert_eq!(
      got, expected,
      "grace spill result differs from the in-memory path"
    );

    // Overwide build row at id = 0 sits alone in the first block-mode build
    // block, so it flushes as [1] before the remaining narrow rows emit [2].
    const MATCH_OVERWIDE_BUDGET: usize = 4096;
    let matched_build: Vec<DataRow> = (0..3_i64)
      .map(|id| {
        let text = if id == 0 {
          "B".repeat(MATCH_OVERWIDE_BUDGET)
        } else {
          "b".to_owned()
        };
        vec![
          OwnedDatum::Int8(9),
          OwnedDatum::Int8(0),
          OwnedDatum::Int8(id),
          OwnedDatum::Text(text.into()),
        ]
      })
      .collect();
    let matched_probe = vec![vec![
      OwnedDatum::Int8(9),
      OwnedDatum::Int8(1),
      OwnedDatum::Int8(0),
      OwnedDatum::Text("p".into()),
    ]];
    let mut matched_mem_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), matched_build.clone()),
        values_exec(schema.clone(), matched_probe.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        out_ty.clone(),
      )
      .with_work_mem(usize::MAX),
    ));
    let mut matched_mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut matched_expected = drain_exec(&mut matched_mem_exec, &mut matched_mem_ctx).await?;
    matched_expected.sort_by_key(row_order_key);
    let mut overwide_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), matched_build),
        values_exec(schema.clone(), matched_probe),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Inner,
        out_ty,
      )
      .with_work_mem(MATCH_OVERWIDE_BUDGET)
      .with_spill(dir.spill(MATCH_OVERWIDE_BUDGET))
      .with_probe_spill(dir.spill(MATCH_OVERWIDE_BUDGET)),
    ));
    let mut overwide_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(MATCH_OVERWIDE_BUDGET)
        .with_spill_dir(dir.0.clone());
    let (overwide_out, overwide_batches) =
      drain_verified_batches(&mut overwide_exec, &mut overwide_ctx, MATCH_OVERWIDE_BUDGET).await?;
    assert_eq!(overwide_out.len(), 3);
    let overwide_cnt = overwide_out
      .iter()
      .filter(|row| row_logical_bytes(row) > MATCH_OVERWIDE_BUDGET)
      .count();
    assert_eq!(overwide_cnt, 1, "expected one over-budget matched row");
    assert_eq!(
      overwide_batches,
      vec![1, 2],
      "overwide leading build row must stay isolated in its own batch"
    );
    let mut got_overwide = overwide_out;
    got_overwide.sort_by_key(row_order_key);
    assert_eq!(
      got_overwide, matched_expected,
      "overwide matched rows lost or duplicated"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_34_grace_resident_partition_overwide_rows_stay_isolated() -> TestResult {
  let rt = Runtime::new()?;
  let dir = SpillDir::new("grace-resident-out")?;
  rt.block_on(Box::pin(async {
    const BUDGET: usize = 32 * 1024;
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Text];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
    ];
    // Four-column row header; the wide build row stays below the partition
    // budget while its joined output exceeds the budget on its own.
    let fixed_byte = 4 * size_of::<OwnedDatum>() + 24;
    let wide_build_byte = BUDGET - 2048;
    let wide_build_text = "W".repeat(wide_build_byte.saturating_sub(fixed_byte));
    let mut build_rows = vec![
      // Duplicate chains iterate newest-first, so the wide build row is
      // inserted first to emit the narrow match ahead of it.
      vec![
        OwnedDatum::Int8(9),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(2),
        OwnedDatum::Text(wide_build_text.into()),
      ],
      vec![
        OwnedDatum::Int8(9),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(1),
        OwnedDatum::Text("b".into()),
      ],
    ];
    // Extra keys push the build side into Grace while each keyed partition
    // still fits in `work_mem` and is probed through the resident path.
    for id in 0..4_i64 {
      build_rows.push(vec![
        OwnedDatum::Int8(100 + id),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(id),
        OwnedDatum::Text("x".repeat(10_000).into()),
      ]);
    }
    let probe_rows = vec![
      vec![
        OwnedDatum::Int8(9),
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(0),
        OwnedDatum::Text("P".repeat(5000).into()),
      ],
      // Key 10 has no build rows: both probes are unmatched and stay in one
      // resident partition, narrow first then over-budget.
      vec![
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(10),
        OwnedDatum::Text("n".into()),
      ],
      vec![
        OwnedDatum::Int8(10),
        OwnedDatum::Int8(0),
        OwnedDatum::Int8(11),
        OwnedDatum::Text("O".repeat(BUDGET).into()),
      ],
    ];
    let keys = vec![ScalarExpr::Col(0)];
    let mut mem_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), build_rows.clone()),
        values_exec(schema.clone(), probe_rows.clone()),
        keys.clone(),
        keys.clone(),
        JoinKind::Left,
        out_ty.clone(),
      )
      .with_work_mem(usize::MAX),
    ));
    let mut mem_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut expected = drain_exec(&mut mem_exec, &mut mem_ctx).await?;
    expected.sort_by_key(row_order_key);

    let mut grace_exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        values_exec(schema.clone(), build_rows),
        values_exec(schema, probe_rows),
        keys.clone(),
        keys,
        JoinKind::Left,
        out_ty,
      )
      .with_work_mem(BUDGET)
      .with_spill(dir.spill(BUDGET))
      .with_probe_spill(dir.spill(BUDGET)),
    ));
    let mut grace_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(BUDGET)
        .with_spill_dir(dir.0.clone());
    let (got, _batch_row_cnt_li) =
      drain_verified_batches(&mut grace_exec, &mut grace_ctx, BUDGET).await?;
    assert_eq!(
      got.len(),
      4,
      "resident grace output lost or duplicated rows"
    );
    assert_eq!(
      got
        .iter()
        .filter(|row| row_logical_bytes(row) > BUDGET)
        .count(),
      2,
      "expected the wide matched row and the wide unmatched probe"
    );
    let mut got_sorted = got;
    got_sorted.sort_by_key(row_order_key);
    assert_eq!(
      got_sorted, expected,
      "resident grace output differs from the in-memory path"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
