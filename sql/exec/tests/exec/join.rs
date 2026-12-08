#[test]
fn hash_join_supports_every_kind_and_not_in_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn merge_join_and_external_sort_are_ordered() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let left = value_exec(vec![SqlType::Int8], vec![int(&[3]), int(&[1]), int(&[2])]);
    let right = value_exec(vec![SqlType::Int8], vec![int(&[2]), int(&[3]), int(&[4])]);
    let exec = MergeJoinExec::new(
      left,
      right,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::MergeJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 2);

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
      .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1)),
    ));
    let row_li = collect(&mut sorted).await?;
    assert_eq!(row_li, vec![int(&[1]), int(&[3]), int(&[5]), int(&[9])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_empty_build_pads_left_and_keeps_anti_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn merge_join_null_keys_never_match() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let exec = MergeJoinExec::new(
      value_exec(vec![SqlType::Int8], vec![vec![OwnedDatum::Null], int(&[1])]),
      value_exec(vec![SqlType::Int8], vec![vec![OwnedDatum::Null], int(&[1])]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::MergeJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0], int(&[1, 1]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_is_per_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn top_n_offset_keeps_a_bounded_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    assert_eq!(row_li, vec![vec![OwnedDatum::Int8(2)], vec![OwnedDatum::Int8(3)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_handles_null_probe_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn grace_hash_join_streams_partitions_under_tight_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
    .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?.len(), 64);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grace_anti_null_aware_keeps_per_column_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
    .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(collect(&mut exec).await?, vec![vec![cell(2), cell(3)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grace_anti_null_aware_checks_null_probe_against_all_build_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
    .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert_eq!(
      collect(&mut exec).await?,
      vec![vec![OwnedDatum::Null, cell(6)]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grace_hash_join_keeps_every_build_row_beyond_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
    .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    // Every probe key matches both spilled build copies even though the build
    // partition is rescanned in many one-row blocks under `work_mem = 1`.
    assert_eq!(collect(&mut exec).await?.len(), 300);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn grace_hash_join_full_join_emits_spilled_unmatched_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
    .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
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
  })?;
  Ok(())
}

#[test]
fn grace_hash_join_semi_and_anti_keep_one_copy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      .with_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1))
      .with_probe_spill(SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), 1));
      let mut exec = PhysExec::HashJoin(Box::new(exec));
      assert_eq!(collect(&mut exec).await?, expected, "join kind {kind:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
