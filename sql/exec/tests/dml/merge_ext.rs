fn no_pk_merge_cfg() -> MergeCfg {
  MergeCfg {
    target_projection: vec![ColId::new(1), ColId::new(2)],
    pk_col_li: Vec::new(),
    out_ty: Vec::new(),
    where_pred: None,
  }
}


#[test]
fn merge_insert_pk_less_uses_resolve_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      Vec::new(),
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(7), text("a")]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::NotMatchedByTarget,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Insert {
        col_li: vec![0, 1],
        value_li: vec![ScalarExpr::Col(2), ScalarExpr::Col(3)],
      },
    }];
    let mut exec = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2)),
      no_pk_merge_cfg(),
    )
    .with_when_li(when);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = SyntheticHost {
      inner: DmlHost::new(&host_store),
      next_id: Cell::new(100),
      index_log: Rc::clone(&log),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get(
        &mut guard,
        &Handle::Int(100),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the synthetic handle must own the merged row")?;
    assert_eq!(row[1].1, text("a"));
    assert_eq!(log.borrow().as_slice(), &[(Handle::Int(100), 1024)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_update_pk_less_reads_the_scanned_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_no_pk(&store, &mut txn, Handle::Int(55)).await?;
    let txn = Rc::new(Mutex::new(txn));
    // The PK-less target scan appends the raw handle after the projection.
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(55)]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Const(text("b")))],
      },
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        target,
        source,
        Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2)),
        no_pk_merge_cfg(),
      )
      .with_when_li(when),
    ));
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk(&mut ctx).await?;
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get(
        &mut guard,
        &Handle::Int(55),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("the scanned handle must still own the row")?;
    assert_eq!(row[1].1, text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_delete_skips_returning_when_the_row_is_gone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    // The target scan saw a row that a concurrent transaction then deleted.
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Delete,
    }];
    let mut exec = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn,
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2)),
      merge_cfg(),
    )
    .with_when_li(when)
    .with_returning(ReturningSpec {
      item_li: vec![ScalarExpr::Col(0)],
      old_new: false,
      sys_col_li: Vec::new(),
    });
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = RecordHost {
      inner: DmlHost::new(&host_store),
      log: Rc::clone(&log),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::new(Cell::new(0)),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    let out = exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert!(out.is_none(), "a vanished row must not be returned");
    assert!(
      !log.borrow().contains(&"after_row"),
      "the AFTER trigger must not fire for a row that was already deleted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_insert_evaluates_a_volatile_default_through_the_host() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let mut meta = table_meta();
    meta.column_li[2] = ColumnMeta {
      default_val: Some(OwnedDatum::Text("nextval('s')".into())),
      ..meta.column_li[2].clone()
    };
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      Vec::new(),
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::NotMatchedByTarget,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Insert {
        col_li: vec![0, 1],
        value_li: vec![ScalarExpr::Col(3), ScalarExpr::Col(4)],
      },
    }];
    let cfg = MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = MergeExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3)),
      cfg,
    )
    .with_when_li(when);
    let host_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let seq = Rc::new(Cell::new(0));
    let mut host = RecordHost {
      inner: DmlHost::new(&host_store),
      log: Rc::new(RefCell::new(Vec::new())),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::clone(&seq),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(seq.get(), 1, "the omitted nextval default must be evaluated");
    let read = TableStore::new(meta, ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("merged row missing")?;
    assert_eq!(row[2].1, int(1));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_update_moves_a_partitioned_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &source_store).await?;
    let mut target_meta = table_meta();
    target_meta.phys_table_id = 2048;
    let target_store = TableStore::new(target_meta.clone(), ColId::new(1))?;
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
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
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = MergeExec::new(
      store,
      Rc::clone(&txn),
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2)),
      merge_cfg(),
    )
    .with_when_li(when);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = ReadOnlyRouteHost {
      inner: DmlHost::new(&host_store),
      log: Rc::new(RefCell::new(Vec::new())),
      target: target_meta,
    };
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    assert!(
      source_store
        .get(&mut guard, &Handle::Int(1), &[ColId::new(1)])
        .await?
        .is_none(),
      "the source partition must lose the moved row"
    );
    let moved = target_store
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(1), ColId::new(2)])
      .await?
      .ok_or("the destination partition must receive the row")?;
    assert_eq!(moved[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// `MERGE` over a parent whose physical rows all live in child partitions.
fn partitioned_merge_cfg() -> MergeCfg {
  MergeCfg {
    target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    pk_col_li: vec![ColId::new(1)],
    out_ty: Vec::new(),
    where_pred: None,
  }
}

fn partitioned_merge_host<'a>(
  parent_store: &'a TableStore,
  child_meta: TableMeta,
) -> SyntheticRouteHost<'a> {
  SyntheticRouteHost {
    inner: DmlHost::new(parent_store),
    target: child_meta,
    handle_col: ColId::new(11),
    next_id: Cell::new(100),
    index_log: Rc::new(RefCell::new(Vec::new())),
  }
}

#[test]
fn merge_update_routes_a_partitioned_target_to_its_child() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(4))],
      },
    }];
    let mut exec = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3)),
      partitioned_merge_cfg(),
    )
    .with_when_li(when);
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = partitioned_merge_host(&parent_store, child_meta);
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    let row = child_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(11), ColId::new(12), ColId::new(13)],
      )
      .await?
      .ok_or("the child partition must own the merged row")?;
    assert_eq!(row[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_delete_routes_a_partitioned_target_to_its_child() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Delete,
    }];
    let mut exec = MergeExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      target,
      source,
      Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3)),
      partitioned_merge_cfg(),
    )
    .with_when_li(when);
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = partitioned_merge_host(&parent_store, child_meta);
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    assert!(
      child_store
        .get(&mut guard, &Handle::Int(1), &[ColId::new(11)])
        .await?
        .is_none(),
      "the child partition must lose the merged row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
