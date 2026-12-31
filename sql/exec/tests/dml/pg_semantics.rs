use anydb_index::Error as AnydbIndexError;
use anydb_store::Error as AnydbStoreError;

fn unique_index(id: u64, col_li: Vec<ColId>) -> IndexMeta {
  let mut index = IndexMeta::new(IndexId::new(id), "uq", FIRST_USER_OID + id as u32, col_li);
  index.unique = true;
  index
}

/// An expression index over the identity of the `name` slot.
fn name_expr_index(id: u64) -> IndexMeta {
  let raw = encode_expr(&[ExprNode::Column(2)], &[], ExprId(0)).expect("expr bytes");
  let mut index = IndexMeta::new(
    IndexId::new(id),
    "uq_expr",
    FIRST_USER_OID + id as u32,
    Vec::new(),
  );
  index.unique = true;
  index.expr_raw = Some(raw);
  index
}

/// A compiled partial unique index over `name` guarded by `seq > 0`.
fn partial_seq_index(id: u64) -> IndexMeta {
  let raw = encode_expr(
    &[
      ExprNode::Column(3),
      ExprNode::Int8(0),
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: ExprId(0),
        right: ExprId(1),
      },
    ],
    &[],
    ExprId(2),
  )
  .expect("predicate bytes");
  let mut index = unique_index(id, vec![ColId::new(2)]);
  index.pred_raw = Some(raw);
  index
}

/// A compiled partial unique index over `name` guarded by `seq / 0 > 0`.
fn partial_div_zero_index(id: u64) -> IndexMeta {
  let raw = encode_expr(
    &[
      ExprNode::Column(3),
      ExprNode::Int8(0),
      ExprNode::Binary {
        op: BinaryOp::Div,
        left: ExprId(0),
        right: ExprId(1),
      },
      ExprNode::Int8(0),
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: ExprId(2),
        right: ExprId(3),
      },
    ],
    &[],
    ExprId(4),
  )
  .expect("predicate bytes");
  let mut index = unique_index(id, vec![ColId::new(2)]);
  index.pred_raw = Some(raw);
  index
}

#[test]
fn partial_unique_predicate_error_propagates_during_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let mut meta = table_meta();
    meta.index_li = vec![partial_div_zero_index(1)];
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let mut cfg = insert_cfg(Vec::new());
    cfg.col_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(meta, ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    )?));
    let err = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("a failing partial predicate must propagate its evaluation error");
    assert_eq!(err.sqlstate(), "22012");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn nulls_distinct_rows_never_conflict_or_use_handle_zero() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.index_li = vec![unique_index(1, vec![ColId::new(2)])];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    // A real row at handle zero must not be mistaken for a demoted NULL entry.
    seed_row(&store, &mut txn, 0, "z", 0).await?;
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), OwnedDatum::Null],
        vec![int(2), OwnedDatum::Null],
        vec![int(3), OwnedDatum::Null],
      ],
    )));
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      txn.handle(),
      input,
      insert_cfg(Vec::new()),
    )?));
    collect(&mut exec).await?;
    let mut guard = txn.lease()?;
    let read = TableStore::new(meta, ColId::new(1))?;
    for id in [1, 2, 3] {
      assert!(
        read
          .get(&mut guard, &Handle::Int(id), &[ColId::new(1)])
          .await?
          .is_some(),
        "each NULLS DISTINCT NULL row must be stored"
      );
    }
    let zero = read
      .get(&mut guard, &Handle::Int(0), &[ColId::new(2)])
      .await?
      .ok_or("the seeded handle-zero row must survive")?;
    assert_eq!(zero[0].1, text("z"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sql_text_index_raw_is_rejected_at_table_open() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut meta = table_meta();
    let mut expr = IndexMeta::new(IndexId::new(1), "uq_expr", FIRST_USER_OID + 1, Vec::new());
    expr.unique = true;
    expr.expr_raw = Some(b"lower(name)".to_vec());
    let mut pred = unique_index(2, vec![ColId::new(3)]);
    pred.pred_raw = Some(b"seq > 0".to_vec());
    meta.index_li = vec![expr, pred];
    let err = match TableStore::new(meta, ColId::new(1)) {
      Ok(_) => panic!("an SQL-text index payload must not be skipped"),
      Err(err) => err,
    };
    assert!(matches!(
      err,
      AnydbStoreError::Index(AnydbIndexError::BadExprRaw)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn compiled_expr_magic_partial_unique_rejects_duplicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.index_li = vec![partial_seq_index(3)];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 1).await?;
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(2), text("a"), int(1)]],
    )));
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(meta, ColId::new(1))?,
      txn.handle(),
      input,
      InsertCfg {
        col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_col_li: vec![ColId::new(1)],
        where_pred: None,
        out_ty: Vec::new(),
      },
    )?));
    let err = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("the compiled predicate index must reject the duplicate");
    assert_eq!(err.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn expression_arbiter_absorbs_only_its_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.index_li = vec![name_expr_index(7)];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 0).await?;
    let txn = SqlTxnOwner::new(txn);

    // The expression arbiter matches the existing `a` row and is absorbed.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("a")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        txn.handle(),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Nothing,
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      })
      .with_arbiter_index_li(vec![IndexId::new(7)]),
    ));
    collect(&mut exec).await?;

    // The primary key is not the arbiter, so a primary-key collision alone is
    // still a `23505`.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta, ColId::new(1))?,
        txn.handle(),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Nothing,
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      })
      .with_arbiter_index_li(vec![IndexId::new(7)]),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("a primary-key collision is not the expression arbiter");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn multi_unique_arbiter_is_probed_before_other_constraints() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    // The non-arbiter `name` index comes first, reproducing catalog order.
    meta.index_li = vec![
      unique_index(1, vec![ColId::new(2)]),
      unique_index(2, vec![ColId::new(3)]),
    ];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 10).await?;
    let txn = SqlTxnOwner::new(txn);
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Nothing,
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    };

    // Both `name` and `seq` collide, but the arbiter `seq` absorbs the row.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(2), text("x"), int(10)]],
    )));
    let mut cfg = insert_cfg(Vec::new());
    cfg.col_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        txn.handle(),
        input,
        cfg.clone(),
      )?
      .with_conflict(conflict.clone())
      .with_conflict_target(vec![ColId::new(3)]),
    ));
    collect(&mut exec).await?;

    // Only the non-arbiter `name` collides: PostgreSQL reports `23505`.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(3), text("x"), int(99)]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta, ColId::new(1))?,
        txn.handle(),
        input,
        cfg,
      )?
      .with_conflict(conflict)
      .with_conflict_target(vec![ColId::new(3)]),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("the non-arbiter unique constraint still violates");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn on_conflict_do_update_affecting_an_inserted_row_is_21000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn.handle(),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Const(text("b")))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("a later input may not update an inserted row");
    assert_eq!(error.sqlstate(), "21000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn on_conflict_do_update_changing_primary_key_is_21000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    seed_row(&store, &mut seed, 1, "alpha", 0).await?;
    seed.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("first")], vec![int(2), text("second")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn.handle(),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(0, ScalarExpr::Const(int(2)))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("a later input may not update the moved primary key");
    assert_eq!(error.sqlstate(), "21000");
    drop(exec);
    txn.rollback().await?;

    let mut check = begin(&cluster, SqlTxnCfg::new()).await?;
    let original = store
      .get_projected_row(
        &mut check,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the original row must survive the rejected statement")?;
    assert_eq!(original[0], int(1));
    assert_eq!(original[1], text("alpha"));
    check.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn update_from_skips_a_match_filtered_by_where() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = SqlTxnOwner::new(txn);
    // The first join match fails `WHERE`; the second must still update.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), text("alice"), int(0), int(0)],
        vec![int(1), text("alice"), int(0), int(1)],
      ],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: Some(Predicate::Eq(ScalarExpr::Col(3), ScalarExpr::Const(int(1)))),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn.handle(),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))]),
    ));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    let row = read
      .get(&mut guard, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0].1, text("updated"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dml_correlated_subqueries_are_classified_as_per_row() {
  let mut plan = PlanIr::default();
  plan.node_li.push(PlanNode::Insert(Box::new(InsertNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    col_li: 0..0,
    source_plan: None,
    source_li: 0..1,
    row_len: 1,
    check: None,
    returning_li: 0..0,
    returning_into_li: Vec::new(),
    returning_old_new: None,
    deferred_auto_id_li: Vec::new(),
    on_conflict: None,
    sys_col_li: Vec::new(),
  })));
  plan.expr_ref_li.push(ExprId(0));
  // The insert source reads a scalar subquery.
  plan.expr_node_li.push(ExprNode::Param(0));
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: PlanId(1),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  // The subquery filters on the enclosing insert row.
  plan.node_li.push(PlanNode::Filter {
    input: PlanId(2),
    pred: ExprId(1),
  });
  plan.expr_node_li.push(ExprNode::Param(1));
  plan.slot_li.push(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 0,
  }));
  plan.node_li.push(PlanNode::SingleRow);

  let reference_li = anydb_exec::dml_correlated_subquery_li(&PlanIr::as_ref(&plan), PlanId(0));
  assert_eq!(reference_li.len(), 1);
  assert_eq!(reference_li[0].plan, PlanId(1));
}
