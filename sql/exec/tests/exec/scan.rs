#[test]
fn index_lookup_streams_index_pages_and_applies_residual() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let index = IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    let mut meta = table_meta();
    meta.index_li = vec![index.clone()];
    let store = TableStore::new(meta, ColId::new(1))?;
    for (id, name) in [(1, "delta"), (2, "alpha"), (3, "charlie"), (4, "bravo")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    let txn = SqlTxnOwner::new(txn);
    let exec = IndexLookUpExec::from_index(
      store,
      txn.handle(),
      index,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )?
    .with_residual(Predicate::Ne(
      ScalarExpr::Col(1),
      ScalarExpr::Const(OwnedDatum::Text("charlie".into())),
    ))
    .with_batch_size(2)
    .with_index_page(1, 2);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![OwnedDatum::Int8(2), OwnedDatum::Text("alpha".into())],
        vec![OwnedDatum::Int8(4), OwnedDatum::Text("bravo".into())],
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("delta".into())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn portal_limit_is_root_only_above_project_and_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..6).map(|value| int(&[value])).collect(),
    );
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      input,
      vec![ScalarExpr::Col(0)],
      vec![SqlType::Int8],
    )));
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      project,
      Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(0))),
      vec![SqlType::Int8],
    )));
    let mut exec = PhysExec::Limit(LimitExec::new(filter, vec![SqlType::Int8], 6, 0));
    let mut context = ctx().with_max_row(Some(2));
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.pull_portal(&mut context).await? {
      row_li.extend(chunk.row_iter());
      if context.suspended {
        context.resume(Some(2));
      }
    }
    assert_eq!(row_li.len(), 6);
    assert_eq!(row_li[0], int(&[0]));
    assert_eq!(row_li[5], int(&[5]));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn single_handle_point_get_matches_batch_and_scan_with_and_without_locks() -> TestResult {
  use anydb_exec::ScanStat;
  use anydb_plan::SystemColumn;

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    for (id, name) in [(1, "alpha"), (2, "bravo"), (3, "charlie")] {
      store.insert(
        &mut seed,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    seed.commit().await?;

    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new().pessimistic()).await?);

    // Unlocked single-handle path without `xmin` (routes through `get_projected_row`).
    let stat = Rc::new(RefCell::new(ScanStat::default()));
    let mut stat_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_scan_stat(Rc::clone(&stat));
    let mut single_no_xmin = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        owner.handle(),
        vec![Handle::Int(2)],
        vec![ColId::new(2), ColId::new(1)],
        vec![SqlType::Text, SqlType::Int8, SqlType::Oid, SqlType::Text],
      )
      .with_sys_col_li(vec![SystemColumn::TableOid, SystemColumn::Ctid]),
    )));
    let mut single_rows = Vec::new();
    while let Some(chunk) = single_no_xmin.next_chunk(&mut stat_ctx).await? {
      single_rows.extend(chunk.row_iter());
    }
    assert_eq!(stat.borrow().request_cnt, 1);

    let mut batch_no_xmin = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        owner.handle(),
        vec![Handle::Int(2), Handle::Int(999)],
        vec![ColId::new(2), ColId::new(1)],
        vec![SqlType::Text, SqlType::Int8, SqlType::Oid, SqlType::Text],
      )
      .with_sys_col_li(vec![SystemColumn::TableOid, SystemColumn::Ctid]),
    )));
    assert_eq!(single_rows, collect(&mut batch_no_xmin).await?);

    // Unlocked single-handle path with `xmin` and residual predicate.
    let mut single_xmin = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        owner.handle(),
        vec![Handle::Int(2)],
        vec![ColId::new(1)],
        vec![SqlType::Int8, SqlType::Uint4, SqlType::Text],
      )
      .with_sys_col_li(vec![SystemColumn::Xmin, SystemColumn::Ctid])
      .with_residual(Predicate::Eq(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(2)),
      )),
    )));
    let single_xmin_rows = collect(&mut single_xmin).await?;
    assert_eq!(
      single_xmin_rows,
      vec![vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Uint4(FIRST_NORMAL_TXID as u32),
        OwnedDatum::Text("(0,1)".into()),
      ]]
    );

    // Unlocked single-handle miss returns zero rows.
    let mut single_miss = PhysExec::Scan(Box::new(ScanExec::Point(PointGetExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      owner.handle(),
      vec![Handle::Int(999)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    ))));
    assert!(collect(&mut single_miss).await?.is_empty());

    // Unlocked single-handle residual filtering out the row returns zero rows.
    let mut single_filtered = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        owner.handle(),
        vec![Handle::Int(2)],
        vec![ColId::new(1)],
        vec![SqlType::Int8],
      )
      .with_residual(Predicate::Eq(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(999)),
      )),
    )));
    assert!(collect(&mut single_filtered).await?.is_empty());

    // Locked single-handle (`FOR UPDATE`) acquires the row lock and matches `TableScanExec`.
    let mut locked_single = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        owner.handle(),
        vec![Handle::Int(3)],
        vec![ColId::new(2), ColId::new(1)],
        vec![SqlType::Text, SqlType::Int8, SqlType::Uint4, SqlType::Text],
      )
      .with_sys_col_li(vec![SystemColumn::Xmin, SystemColumn::Ctid])
      .with_lock(LockStrength::Update, LockWait::Block),
    )));
    let locked_rows = collect(&mut locked_single).await?;
    assert_eq!(
      locked_rows,
      vec![vec![
        OwnedDatum::Text("charlie".into()),
        OwnedDatum::Int8(3),
        OwnedDatum::Uint4(FIRST_NORMAL_TXID as u32),
        OwnedDatum::Text("(0,1)".into()),
      ]]
    );

    // A second transaction using `SKIP LOCKED` skips the single locked row cleanly.
    let contender = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new().pessimistic()).await?);
    let mut skipped = PhysExec::Scan(Box::new(ScanExec::Point(
      PointGetExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        contender.handle(),
        vec![Handle::Int(3)],
        vec![ColId::new(1)],
        vec![SqlType::Int8],
      )
      .with_lock(LockStrength::Update, LockWait::SkipLocked),
    )));
    assert!(collect(&mut skipped).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
