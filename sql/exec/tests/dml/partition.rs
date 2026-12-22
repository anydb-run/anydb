fn synthetic_route_host(
  meta: TableMeta,
  target: TableMeta,
  handle_col: ColId,
  start_id: i64,
  index_log: IndexLog,
) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_synthetic_pk(start_id)
    .with_fixed_partition(target, handle_col, None)
    .on_maintain_index(move |_, handle, store, _, _| {
      index_log
        .borrow_mut()
        .push((handle.handle.clone(), store.meta().phys_table_id));
      Ok(())
    })
}

fn seed_child(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  handle: Handle,
  name: &str,
) -> TestResult {
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(11), int(1)),
      (ColId::new(12), text(name)),
      (ColId::new(13), int(0)),
    ],
  )?;
  Ok(())
}

#[test]
fn insert_on_conflict_routes_to_the_child_partition() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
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
    });
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = synthetic_route_host(
      host_store.meta().clone(),
      child_meta,
      ColId::new(11),
      0,
      Rc::new(RefCell::new(Vec::new())),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    let row = child_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(11), ColId::new(12), ColId::new(13)],
      )
      .await?
      .ok_or("the child must own the conflicted row")?;
    assert_eq!(row[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn upsert_cross_partition_move_registers_destination_row_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut part_a = table_meta();
    part_a.phys_table_id = 2048;
    let mut part_b = table_meta();
    part_b.phys_table_id = 3072;
    let store_a = TableStore::new(part_a.clone(), ColId::new(1))?;
    let store_b = TableStore::new(part_b.clone(), ColId::new(1))?;
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    store_a.insert(
      &mut seed,
      &Handle::Int(1),
      &[
        (ColId::new(1), int(1)),
        (ColId::new(2), text("A")),
        (ColId::new(3), int(0)),
      ],
    )?;
    seed.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("A")], vec![int(1), text("B")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Const(text("B")))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = two_partition_host(parent_store.meta().clone(), vec![part_a, part_b]);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let error = exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await
      .expect_err("a later input may not update the moved row again");
    assert_eq!(error.sqlstate(), "21000");
    drop(exec);
    drop(host);
    txn.lock().await.rollback().await?;

    let mut check = begin(&cluster, SqlTxnCfg::new()).await?;
    let source = store_a
      .get_projected_row(
        &mut check,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the source partition row must survive the rejected statement")?;
    assert_eq!(source[1], text("A"));
    assert!(
      store_b
        .get_projected_row(
          &mut check,
          &Handle::Int(1),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?
        .is_none(),
      "the destination partition must stay empty after rollback"
    );
    check.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_routes_to_a_child_with_different_column_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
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
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = synthetic_route_host(
      host_store.meta().clone(),
      child_meta,
      ColId::new(11),
      0,
      Rc::new(RefCell::new(Vec::new())),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    let row = child_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(11), ColId::new(12), ColId::new(13)],
      )
      .await?
      .ok_or("the routed child must own the updated row")?;
    assert_eq!(row[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_pk_less_cross_partition_uses_the_host_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_no_pk(&source_store, &mut txn, Handle::Int(55)).await?;
    let txn = Rc::new(Mutex::new(txn));
    let mut child_meta = child_table_meta();
    child_meta.constraint_li.clear();
    child_meta.index_li.clear();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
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
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("moved")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = synthetic_route_host(
      host_store.meta().clone(),
      child_meta,
      ColId::new(11),
      100,
      Rc::new(RefCell::new(Vec::new())),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    assert!(
      source_store
        .get(&mut guard, &Handle::Int(55), &[ColId::new(1)])
        .await?
        .is_none(),
      "the source row must be deleted"
    );
    let moved = child_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(100),
        &[ColId::new(11), ColId::new(12), ColId::new(13)],
      )
      .await?
      .ok_or("the destination must own the moved row")?;
    assert_eq!(moved[1], text("moved"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
