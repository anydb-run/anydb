/// Handle and target physical table id of one index maintenance call.
type IndexLog = Rc<RefCell<Vec<(Handle, i64)>>>;

fn synthetic_host(meta: TableMeta, start_id: i64, index_log: IndexLog) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_synthetic_pk(start_id)
    .on_maintain_index(move |_, handle, store, _, _| {
      index_log
        .borrow_mut()
        .push((handle.handle.clone(), store.meta().phys_table_id));
      Ok(())
    })
}

fn no_pk_cfg(out_ty: Vec<SqlType>) -> InsertCfg {
  InsertCfg {
    col_li: vec![ColId::new(1), ColId::new(2)],
    table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    pk_col_li: Vec::new(),
    where_pred: None,
    out_ty,
  }
}

#[test]
fn insert_without_primary_key_uses_the_host_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(7), text("a")]],
    )));
    let mut exec = InsertExec::new(store, txn.handle(), input, no_pk_cfg(Vec::new()))?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = synthetic_host(host_store.meta().clone(), 100, Rc::clone(&log));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    let row = read_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(100),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the synthetic handle must own the row")?;
    assert_eq!(row[1], text("a"));
    assert_eq!(
      log.borrow().as_slice(),
      &[(Handle::Int(100), 4096)],
      "index maintenance must observe the written handle and target store"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

async fn seed_no_pk(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  handle: Handle,
) -> TestResult {
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), int(1)),
      (ColId::new(2), text("a")),
      (ColId::new(3), int(0)),
    ],
  )?;
  Ok(())
}

#[test]
fn update_without_primary_key_decodes_the_scanned_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_no_pk(&store, &mut txn, Handle::Int(55)).await?;
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0), int(55)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: Vec::new(),
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn.handle(),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]),
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    let row = read_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(55),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the scanned handle must still own the row")?;
    assert_eq!(row[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn delete_without_primary_key_decodes_the_scanned_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_no_pk(&store, &mut txn, Handle::Int(55)).await?;
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0), int(55)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: Vec::new(),
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = PhysExec::Delete(Box::new(DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    assert!(
      read_store
        .get(&mut guard, &Handle::Int(55), &[ColId::new(1)])
        .await?
        .is_none(),
      "the scanned handle must be deleted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn update_from_evaluates_assignments_over_the_extra_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 0).await?;
    let txn = SqlTxnOwner::new(txn);
    // Three target columns followed by one `FROM` column.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0), int(42)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: Some(Predicate::Eq(
        ScalarExpr::Col(3),
        ScalarExpr::Const(int(42)),
      )),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn.handle(),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(2, ScalarExpr::Col(3))]),
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    let row = read_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[2], int(42));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn delete_using_filters_over_the_extra_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "a", 0).await?;
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0), int(2)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: Some(Predicate::Eq(ScalarExpr::Col(3), ScalarExpr::Const(int(1)))),
    };
    let mut exec = PhysExec::Delete(Box::new(DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    pull(&mut exec, &mut ctx).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    assert!(
      read_store
        .get(&mut guard, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_some(),
      "a row that fails the USING predicate must survive"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn returning_appends_system_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let returning = ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(3),
        ScalarExpr::Col(4),
        ScalarExpr::Col(5),
        ScalarExpr::Col(6),
      ],
      old_new: false,
      returning_into_li: Vec::new(),
      sys_col_li: vec![
        SystemColumn::TableOid,
        SystemColumn::Xmin,
        SystemColumn::Xmax,
        SystemColumn::Ctid,
      ],
    };
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        store,
        txn.handle(),
        input,
        insert_cfg(vec![
          SqlType::Oid,
          SqlType::Uint4,
          SqlType::Uint4,
          SqlType::Text,
        ]),
      )?
      .with_returning(returning),
    ));
    let row_li = collect(&mut exec).await?;
    let xid = FIRST_NORMAL_TXID as u32;
    assert_eq!(
      row_li[0],
      vec![
        OwnedDatum::Oid(FIRST_USER_OID),
        OwnedDatum::Uint4(xid),
        OwnedDatum::Uint4(0),
        text("(0,0)"),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn remap_host(meta: TableMeta, target: TableMeta, captured: Rc<Cell<u32>>) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_fixed_partition(
      target,
      ColId::new(11),
      Some(vec![ColId::new(11), ColId::new(12), ColId::new(13)]),
    )
    .on_capture_transition(move |_, _, _, _| {
      captured.set(captured.get().saturating_add(1));
      Ok(())
    })
}

fn child_table_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.phys_table_id = 5120;
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(11), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(12), "name", SqlType::Text),
    ColumnMeta::new(ColId::new(13), "seq", SqlType::Int8),
  ];
  meta
}

#[test]
fn route_partition_remaps_column_ids_and_captures_transitions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      insert_cfg(Vec::new()),
    )?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let captured = Rc::new(Cell::new(0));
    let mut host = remap_host(
      host_store.meta().clone(),
      child_table_meta(),
      Rc::clone(&captured),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let target_store = TableStore::new(child_table_meta(), ColId::new(11))?;
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lease()?;
    let child_row = target_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(11), ColId::new(12), ColId::new(13)],
      )
      .await?
      .ok_or("the routed child must own the row")?;
    assert_eq!(child_row[1], text("a"));
    assert!(
      source_store
        .get(&mut guard, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_none(),
      "the parent must not receive a routed row"
    );
    assert_eq!(captured.get(), 1, "the transition capture hook must run");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_to_formats_the_child_pipeline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(2), text("b")]],
    )));
    let mut exec = PhysExec::CopyTo(Box::new(CopyToExec::new(input, CopyFormat::Text)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut payload = String::new();
    while let Some(chunk) = pull(&mut exec, &mut ctx).await? {
      for row in chunk.row_iter().collect::<Vec<_>>() {
        if let Some(OwnedDatum::Text(text)) = row.first() {
          payload.push_str(text.as_str());
        }
      }
    }
    assert_eq!(payload, "1\ta\n2\tb\n");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
