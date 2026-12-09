/// Builds a bound expression that reads the scalar subquery result.
fn subquery_expr(shared: &SubqueryCell) -> ScalarExpr {
  let mut plan = PlanIr::default();
  plan.expr_node_li.push(ExprNode::Param(0));
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  ScalarExpr::Bound {
    plan: Rc::new(plan),
    expr: ExprId(0),
    slot: SlotValue {
      subquery_shared: Some(Rc::clone(shared)),
      ..SlotValue::default()
    },
  }
}

/// Scalar subquery returning the second column of the current outer row.
fn outer_name_correlated(outer: &OuterRowCell, shared: &SubqueryCell) -> DmlCorrelatedSubquery {
  let outer_ref = Rc::clone(outer);
  let factory: SubqueryFactory = Box::new(move || {
    let value = outer_ref
      .borrow()
      .first()
      .and_then(|row| row.get(1))
      .cloned()
      .unwrap_or(OwnedDatum::Null);
    Ok(Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text],
      vec![vec![value]],
    ))))
  });
  DmlCorrelatedSubquery::new(
    vec![CorrelatedSubqueryPlan {
      kind: SubqueryKind::Scalar,
      left_li: Vec::new(),
      elem_ty: SqlType::Unknown,
      mode: CorrelatedExecMode::PerRow(factory),
      index: 0,
    }],
    Rc::clone(outer),
    Rc::clone(shared),
  )
}

#[test]
fn update_correlated_subquery_reads_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let outer = OuterRowCell::default();
    let shared = SubqueryCell::default();
    let corr = outer_name_correlated(&outer, &shared);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, subquery_expr(&shared))])
      .with_correlated(corr),
    ));
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty()))
      .await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get(&mut guard, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0].1, text("alice"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_correlated_subquery_filters_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let outer = OuterRowCell::default();
    let shared = SubqueryCell::default();
    let corr = outer_name_correlated(&outer, &shared);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: Some(Predicate::Eq(
        subquery_expr(&shared),
        ScalarExpr::Const(text("alice")),
      )),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Delete(Box::new(
      DeleteExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )
      .with_correlated(corr),
    ));
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty()))
      .await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    assert!(
      read
        .get(&mut guard, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_none(),
      "the locked row name matches the correlated predicate"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_correlated_subquery_runs_before_with_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let outer = OuterRowCell::default();
    let shared = SubqueryCell::default();
    let corr = outer_name_correlated(&outer, &shared);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("allowed")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_check(Predicate::Eq(
        subquery_expr(&shared),
        ScalarExpr::Const(text("allowed")),
      ))
      .with_correlated(corr),
    ));
    collect(&mut exec).await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    assert!(
      read
        .get(&mut guard, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_some()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_correlated_subquery_reads_the_locked_target() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let outer = OuterRowCell::default();
    let shared = SubqueryCell::default();
    let corr = outer_name_correlated(&outer, &shared);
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
      condition: Some(Predicate::Eq(
        subquery_expr(&shared),
        ScalarExpr::Const(text("alpha")),
      )),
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
      out_ty: Vec::new(),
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
      .with_correlated(corr),
    ));
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty()))
      .await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get(&mut guard, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("merged row missing")?;
    assert_eq!(row[0].1, text("beta"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
