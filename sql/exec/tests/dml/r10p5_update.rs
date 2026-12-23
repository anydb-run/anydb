// Cross-partition `UPDATE` projection and repeated `UPDATE ... FROM` hits.

fn parent_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.name = "parent".into();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "a", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "b", SqlType::Int8),
  ];
  meta.constraint_li.clear();
  meta.index_li.clear();
  meta
}

fn child_meta(phys_table_id: i64, table_id: u64, column_li: Vec<ColumnMeta>) -> TableMeta {
  let mut meta = parent_meta();
  meta.name = "p".into();
  meta.phys_table_id = phys_table_id;
  meta.table_id = TableId::new(table_id);
  meta.column_li = column_li;
  meta
}

/// Builds `seq + delta` as a bound `int8` expression.
fn seq_plus(delta: i64) -> ScalarExpr {
  let mut plan = PlanIr::default();
  let ty = ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  };
  let col = plan
    .push_expr(ExprNode::Column(2), ty)
    .expect("column expr");
  let lit = plan
    .push_expr(ExprNode::Int8(delta), ty)
    .expect("literal expr");
  let sum = plan
    .push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: lit,
      },
      ty,
    )
    .expect("add expr");
  ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: sum,
    slot: Rc::new(SlotValue::default()),
  }))
}

#[test]
fn r10p5_cross_partition_update_keeps_parent_column_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let p1_meta = child_meta(
      5120,
      5,
      vec![
        ColumnMeta::new(ColId::new(12), "b", SqlType::Int8),
        ColumnMeta::new(ColId::new(11), "a", SqlType::Int8),
      ],
    );
    let p2_meta = child_meta(
      6144,
      6,
      vec![
        ColumnMeta::new(ColId::new(21), "a", SqlType::Int8),
        ColumnMeta::new(ColId::new(22), "b", SqlType::Int8),
      ],
    );
    let p1_store = TableStore::new(p1_meta.clone(), ColId::new(11))?;
    let p2_store = TableStore::new(p2_meta.clone(), ColId::new(21))?;
    p1_store.insert(
      &mut txn,
      &Handle::Int(5),
      &[
        (ColId::new(12), int(999)),
        (ColId::new(11), int(5)),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(5), int(999)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(parent_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(0, ScalarExpr::Const(int(15)))]);
    let p1_route = p1_meta.clone();
    let p2_route = p2_meta.clone();
    let mut host = TestDmlHost::new(parent_meta()).on_route_partition(move |_, row, view| {
      let a_value = if view.0.meta().phys_table_id == p1_route.phys_table_id {
        row[1].clone()
      } else {
        row[0].clone()
      };
      let (meta, projection, handle_col) = if a_value == int(5) {
        (
          &p1_route,
          vec![ColId::new(11), ColId::new(12)],
          ColId::new(11),
        )
      } else {
        (
          &p2_route,
          vec![ColId::new(21), ColId::new(22)],
          ColId::new(21),
        )
      };
      let store = TableStore::new(meta.clone(), handle_col)?;
      Ok(Some(PartitionTarget {
        store,
        projection,
        fence: SchemaFence::from_meta(meta),
      }))
    });
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(exec.affected_cnt(), 1);
    let mut guard = txn.lock().await;
    assert!(
      p1_store
        .get_projected_row(
          &mut guard,
          &Handle::Int(5),
          &[ColId::new(12), ColId::new(11)]
        )
        .await?
        .is_none(),
      "the source partition must lose the moved row"
    );
    let moved = p2_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(15),
        &[ColId::new(21), ColId::new(22)],
      )
      .await?
      .ok_or("the destination partition must receive the row")?;
    assert_eq!(moved, vec![int(15), int(999)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p5_repeated_update_from_hit_skips_before_reevaluation() -> TestResult {
  use anydb_exec::BeforeOutcome;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let start = i64::MAX - 10_000;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), int(1)),
        (ColId::new(2), text("a")),
        (ColId::new(3), int(start)),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(0)],
        vec![int(1), text("a"), int(0)],
      ],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(2, seq_plus(10_000))]);
    let before_cnt = Rc::new(Cell::new(0u32));
    let hook_cnt = Rc::clone(&before_cnt);
    let mut host = TestDmlHost::new(table_meta()).on_before_row(move |_, _, _, _| {
      hook_cnt.set(hook_cnt.get().saturating_add(1));
      Ok(BeforeOutcome::Keep)
    });
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(exec.affected_cnt(), 1);
    assert_eq!(before_cnt.get(), 1, "the repeated hit must skip row hooks");
    let mut guard = txn.lock().await;
    let row = store
      .get(&mut guard, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("updated row is missing")?;
    assert_eq!(row[0].1, int(i64::MAX));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
