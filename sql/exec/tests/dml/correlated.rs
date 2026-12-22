use core::ops::Range;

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
  ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: ExprId(0),
    slot: Rc::new(SlotValue {
      subquery_shared: Some(Rc::clone(shared)),
      ..SlotValue::default()
    }),
  }))
}

/// Scalar subquery returning the second column of the current outer row.
fn outer_name_correlated(
  outer: &OuterRowCell,
  shared: &SubqueryCell,
) -> DmlCorrelatedSubquery<ScopedMemKvStore> {
  let mut plan = PlanIr::default();
  let outer_slot = plan
    .push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))
    .expect("outer slot");
  let outer_expr = plan
    .push_expr(
      ExprNode::Param(outer_slot),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: true,
      },
    )
    .expect("outer expr");
  let bound = ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: outer_expr,
    slot: Rc::new(SlotValue {
      outer_shared: Some(Rc::clone(outer)),
      ..SlotValue::default()
    }),
  }));
  let child = Box::new(PhysExec::Values(ValuesExec::from_expr_li(
    vec![SqlType::Text],
    vec![vec![bound]],
  )));
  DmlCorrelatedSubquery::new(
    vec![CorrelatedSubqueryPlan {
      kind: SubqueryKind::Scalar,
      left_li: Vec::new(),
      elem_ty: SqlType::Unknown,
      mode: CorrelatedExecMode::PerRow(child),
      index: 0,
      cacheable: false,
      cached: None,
    }],
    Rc::clone(outer),
    Rc::clone(shared),
  )
}

#[test]
fn update_correlated_subquery_reads_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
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
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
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
    let cluster = MockKvCluster::new();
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
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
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
    let cluster = MockKvCluster::new();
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

/// Leaf builder that lowers the compiled `UPDATE` node and attaches the
/// per-row correlated plans the compiler hands it.
struct CorrelatedDmlLeaf {
  plan: PlanIr,
  meta: TableMeta,
  txn: Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
  input_ty: Vec<SqlType>,
  input_row_li: Vec<DataRow>,
}

impl CorrelatedDmlLeaf {
  fn scalar(&self, expr: ExprId, shared: &SubqueryCell) -> ScalarExpr {
    ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(self.plan.clone()),
      expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(shared)),
        ..SlotValue::default()
      }),
    }))
  }
}

impl LeafBuilder<ScopedMemKvStore> for CorrelatedDmlLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(None)
  }

  fn build_leaf_with_ctx(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    ctx: LeafBuildCtx<'_, ScopedMemKvStore>,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Update(node)) = plan.node(id) else {
      return Ok(None);
    };
    let store = TableStore::new(self.meta.clone(), ColId::new(1)).map_err(ExecError::from)?;
    let projection = store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      self.input_ty.clone(),
      self.input_row_li.clone(),
    )));
    let cfg = UpdateCfg {
      projection: projection.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: node
        .filter
        .map(|expr| Predicate::Bound(self.scalar(expr, ctx.subquery_shared))),
    };
    let mut set_li = Vec::new();
    if let Some(assignment_li) = plan
      .assignment_li
      .get(node.assignment_li.start as usize..node.assignment_li.end as usize)
    {
      for assignment in assignment_li {
        let slot = projection
          .iter()
          .position(|col| *col == assignment.col_id)
          .ok_or(ExecError::Invalid("assignment column is not projected"))?;
        set_li.push((slot, self.scalar(assignment.value, ctx.subquery_shared)));
      }
    }
    let mut exec =
      UpdateExec::new(store, Rc::clone(&self.txn), input, cfg)?.with_assignment_li(set_li);
    if let Some(corr) = ctx.dml_correlated {
      exec = exec.with_correlated(corr);
    }
    Ok(Some(Box::new(PhysExec::Update(Box::new(exec)))))
  }
}

fn int_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  }
}

fn bool_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  }
}

fn push_assignment(
  plan: &mut PlanIr,
  col: ColId,
  value: ExprId,
) -> Result<Range<u32>, Box<dyn error::Error>> {
  let start = u32::try_from(plan.assignment_li.len())?;
  plan.assignment_li.push(Assignment { col_id: col, value });
  let end = u32::try_from(plan.assignment_li.len())?;
  Ok(start..end)
}

fn update_plan(
  plan: &mut PlanIr,
  filter: ExprId,
  set_li: &[(ColId, ExprId)],
) -> Result<(), Box<dyn error::Error>> {
  let mut assignment_li = Vec::new();
  for (col, value) in set_li {
    assignment_li.push(push_assignment(plan, *col, *value)?);
  }
  let start = assignment_li.first().map_or(0, |range| range.start);
  let end = assignment_li.last().map_or(0, |range| range.end);
  let update_id = plan.push_node(PlanNode::Update(Box::new(UpdateNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    assignment_li: start..end,
    from_plan_li: 0..0,
    filter: Some(filter),
    check: None,
    returning_li: 0..0,
    returning_into_li: Vec::new(),
    returning_old_new: None,
    sys_col_li: Vec::new(),
    fk_li: 0..0,
  })))?;
  plan.root = update_id;
  Ok(())
}

#[test]
fn compiled_update_evaluates_an_in_subquery_per_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 10).await?;
    let txn = Rc::new(Mutex::new(txn));

    let mut plan = PlanIr::default();
    let v10 = plan.push_expr(ExprNode::Int8(10), int_ty())?;
    let v20 = plan.push_expr(ExprNode::Int8(20), int_ty())?;
    let rstart = u32::try_from(plan.expr_ref_li.len())?;
    plan.push_expr_ref(v10)?;
    plan.push_expr_ref(v20)?;
    let rend = u32::try_from(plan.expr_ref_li.len())?;
    let sub_id = plan.push_node(PlanNode::Values(ValuesNode {
      item_li: rstart..rend,
      col_len: 1,
    }))?;
    let left = plan.push_expr(ExprNode::Column(2), int_ty())?;
    let lstart = u32::try_from(plan.expr_arg_li.len())?;
    plan.push_expr_arg(left)?;
    let lend = u32::try_from(plan.expr_arg_li.len())?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_id,
      kind: SubqueryKind::In,
      left_li: lstart..lend,
      elem_ty: SqlType::Unknown,
    }))?;
    let filter = plan.push_expr(ExprNode::Param(slot), bool_ty())?;
    let col = plan.push_expr(ExprNode::Column(2), int_ty())?;
    let one = plan.push_expr(ExprNode::Int8(1), int_ty())?;
    let plus = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: one,
      },
      int_ty(),
    )?;
    update_plan(&mut plan, filter, &[(ColId::new(3), plus)])?;

    let leaf = Rc::new(RefCell::new(CorrelatedDmlLeaf {
      plan: plan.clone(),
      meta: table_meta(),
      txn: Rc::clone(&txn),
      input_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      input_row_li: vec![vec![int(1), text("a"), int(10)]],
    }));
    let mut exec = compile_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0], int(11));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiled_update_evaluates_an_outer_ref_subquery_per_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 10).await?;
    let txn = Rc::new(Mutex::new(txn));

    let mut plan = PlanIr::default();
    let value = plan.push_expr(ExprNode::Int8(1), int_ty())?;
    let rstart = u32::try_from(plan.expr_ref_li.len())?;
    plan.push_expr_ref(value)?;
    let rend = u32::try_from(plan.expr_ref_li.len())?;
    let values_id = plan.push_node(PlanNode::Values(ValuesNode {
      item_li: rstart..rend,
      col_len: 1,
    }))?;
    let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    let outer = plan.push_expr(ExprNode::Param(outer_slot), int_ty())?;
    let inner = plan.push_expr(ExprNode::Column(0), int_ty())?;
    let pred = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner,
        right: outer,
      },
      bool_ty(),
    )?;
    let filter_id = plan.push_node(PlanNode::Filter {
      input: values_id,
      pred,
    })?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: filter_id,
      kind: SubqueryKind::Exists,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let where_expr = plan.push_expr(ExprNode::Param(slot), bool_ty())?;
    let replacement = plan.push_expr(ExprNode::Int8(99), int_ty())?;
    update_plan(&mut plan, where_expr, &[(ColId::new(3), replacement)])?;

    let leaf = Rc::new(RefCell::new(CorrelatedDmlLeaf {
      plan: plan.clone(),
      meta: table_meta(),
      txn: Rc::clone(&txn),
      input_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      input_row_li: vec![vec![int(1), text("a"), int(10)]],
    }));
    let mut exec = compile_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0], int(99));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_correlated_subquery_reads_the_locked_target() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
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
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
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
