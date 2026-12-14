fn returning_sys(item_li: Vec<ScalarExpr>) -> ReturningSpec {
  ReturningSpec {
    item_li,
    old_new: false,
    returning_into_li: Vec::new(),
    sys_col_li: vec![
      SystemColumn::TableOid,
      SystemColumn::Xmin,
      SystemColumn::Xmax,
      SystemColumn::Ctid,
    ],
  }
}

fn sys_out_ty() -> Vec<SqlType> {
  vec![SqlType::Oid, SqlType::Uint4, SqlType::Uint4, SqlType::Text]
}

fn expected_xid(start_ts: u64) -> u32 {
  u32::try_from(start_ts & u64::from(u32::MAX))
    .unwrap_or(u32::MAX)
    .max(1)
}

#[test]
fn update_returning_reports_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let start_ts = txn.start_ts();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: sys_out_ty(),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("beta")))])
      .with_returning(returning_sys(vec![
        ScalarExpr::Col(3),
        ScalarExpr::Col(4),
        ScalarExpr::Col(5),
        ScalarExpr::Col(6),
      ])),
    ));
    let row_li = collect(&mut exec).await?;
    let xid = expected_xid(start_ts);
    assert_eq!(
      row_li[0],
      vec![
        OwnedDatum::Oid(FIRST_USER_OID),
        OwnedDatum::Uint4(xid),
        OwnedDatum::Uint4(xid),
        text("(0,0)"),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_returning_reports_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let start_ts = txn.start_ts();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: sys_out_ty(),
    };
    let mut exec = PhysExec::Delete(Box::new(DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn,
      input,
      cfg,
    )
    .with_returning(returning_sys(vec![
      ScalarExpr::Col(3),
      ScalarExpr::Col(4),
      ScalarExpr::Col(5),
      ScalarExpr::Col(6),
    ]))));
    let row_li = collect(&mut exec).await?;
    let xid = expected_xid(start_ts);
    assert_eq!(
      row_li[0],
      vec![
        OwnedDatum::Oid(FIRST_USER_OID),
        OwnedDatum::Uint4(xid),
        OwnedDatum::Uint4(xid),
        text("(0,0)"),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_returning_reports_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let start_ts = txn.start_ts();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("beta")]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    }];
    let cfg = MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: sys_out_ty(),
      where_pred: None,
    };
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        target,
        source,
        Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2)),
        cfg,
      )
      .with_when_li(when)
      .with_returning(returning_sys(vec![
        ScalarExpr::Col(2),
        ScalarExpr::Col(3),
        ScalarExpr::Col(4),
        ScalarExpr::Col(5),
      ])),
    ));
    let row_li = collect(&mut exec).await?;
    let xid = expected_xid(start_ts);
    assert_eq!(
      row_li[0],
      vec![
        OwnedDatum::Oid(FIRST_USER_OID),
        OwnedDatum::Uint4(xid),
        OwnedDatum::Uint4(xid),
        text("(0,0)"),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
