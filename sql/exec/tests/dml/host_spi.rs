fn record_host(
  meta: TableMeta,
  log: Rc<RefCell<Vec<&'static str>>>,
  before_trigger: bool,
  partition_key: bool,
  default_seq: Rc<Cell<u64>>,
) -> TestDmlHost {
  TestDmlHost::recording(meta, log, before_trigger, partition_key, default_seq)
}

/// An insert routes before probing, so the arbiter sees the final partition.
const INSERT_HOST_ORDER: &[&str] = &[
  "before_stmt",
  "before_row",
  "generated",
  "route",
  "check",
  "fk",
  "index",
  "after_row",
  "after_stmt",
];

/// `UPDATE`/`DELETE` locate the physical leaf before locking and route the
/// rewritten row again before writing.
const ROUTED_HOST_ORDER: &[&str] = &[
  "before_stmt",
  "route",
  "before_row",
  "generated",
  "check",
  "route",
  "fk",
  "index",
  "after_row",
  "after_stmt",
];

#[test]
fn insert_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(store, txn.handle(), input, insert_cfg(Vec::new()))?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = record_host(
      host_store.meta().clone(),
      Rc::clone(&log),
      false,
      false,
      Rc::new(Cell::new(0)),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), INSERT_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

async fn seed(
  cluster: &MockKvCluster,
  txn: SqlTxnHandle<ScopedMemKvStore>,
  store: &TableStore,
) -> TestResult {
  let input = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Text],
    vec![vec![int(1), text("a")]],
  )));
  let exec = InsertExec::new(
    TableStore::new(table_meta(), ColId::new(1))?,
    txn.clone(),
    input,
    insert_cfg(Vec::new()),
  )?;
  let mut exec = PhysExec::Insert(Box::new(exec));
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  pull(&mut exec, &mut ctx).await?;
  let _ = (cluster, store);
  Ok(())
}

#[test]
fn update_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &seed_store).await?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = UpdateExec::new(store, txn.handle(), input, cfg)?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = record_host(
      host_store.meta().clone(),
      Rc::clone(&log),
      false,
      false,
      Rc::new(Cell::new(0)),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn delete_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &seed_store).await?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = DeleteExec::new(store, txn.handle(), input, cfg);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = record_host(
      host_store.meta().clone(),
      Rc::clone(&log),
      false,
      false,
      Rc::new(Cell::new(0)),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn merge_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &seed_store).await?;
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let cfg = MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec =
      MergeExec::new(store, txn.handle(), target, source, on, cfg).with_when_li(vec![MergeWhen {
        matched: MergeMatch::Matched,
        condition: None,
        using_filter: None,
        check: None,
        delete_where: None,
        action: MergeActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Col(4))],
        },
      }]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = record_host(
      host_store.meta().clone(),
      Rc::clone(&log),
      false,
      false,
      Rc::new(Cell::new(0)),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    // `MERGE` resolves the physical source leaf before locking, then routes
    // the rewritten target row again, matching `UPDATE` / `DELETE`.
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn wrapper_host_overrides_block_deferred_autoid() -> TestResult {
  let cluster = MockKvCluster::new();
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let auto = deferred_auto_id(
    auto_id_cache(&cluster)?,
    AutoIdKey::column(1, 2, 0, 3),
    AutoIdKind::Int8,
    2,
    true,
  );
  let projection = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
  let arbiter = [ColId::new(1)];
  let free = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Const(text("x")))],
      where_clause: None,
    },
    using_filter: None,
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  let host = record_host(
    store.meta().clone(),
    Rc::new(RefCell::new(Vec::new())),
    false,
    false,
    Rc::new(Cell::new(0)),
  );
  assert!(
    host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "the default delegation must allow a safe deferral"
  );
  let host = host.with_before_insert_trigger(true);
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an outer BEFORE INSERT trigger must block the inner host's deferral"
  );
  let host = host
    .with_before_insert_trigger(false)
    .with_partition_key(true);
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an outer partition key must block the inner host's deferral"
  );
  Ok(())
}

fn read_only_route_host(
  meta: TableMeta,
  log: Rc<RefCell<Vec<&'static str>>>,
  target: TableMeta,
) -> TestDmlHost {
  let route_log = Rc::clone(&log);
  let index_log = log;
  TestDmlHost::new(meta)
    .on_route_partition(move |_, _, _| {
      route_log.borrow_mut().push("route");
      let store = TableStore::new(target.clone(), ColId::new(1))?;
      let projection = store.full_projection();
      Ok(Some(PartitionTarget {
        store,
        projection,
        fence: SchemaFence::from_meta(&target),
      }))
    })
    .on_maintain_index(move |_, _, _, _, _| {
      index_log.borrow_mut().push("index");
      Ok(())
    })
}

#[test]
fn rejected_storage_write_does_not_maintain_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut target = table_meta();
    target.tier_policy.write_policy = TierWritePolicy::ReadOnly;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(store, txn.handle(), input, insert_cfg(Vec::new()))?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = read_only_route_host(host_store.meta().clone(), Rc::clone(&log), target);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert!(matches!(
      exec.next_chunk_with_host(&mut ctx, &mut host).await,
      Err(ExecError::ReadOnlyTier)
    ));
    assert!(
      !log.borrow().contains(&"index"),
      "a rejected storage write must not touch the custom index"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cross_partition_update_deletes_the_old_row_and_inserts_the_new_one() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &source_store).await?;
    let mut target_meta = table_meta();
    target_meta.phys_table_id = 5120;
    let target_store = TableStore::new(target_meta.clone(), ColId::new(1))?;
    let full = source_store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: full.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = read_only_route_host(
      host_store.meta().clone(),
      Rc::new(RefCell::new(Vec::new())),
      target_meta,
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lease()?;
    assert!(
      source_store
        .get(&mut guard, &Handle::Int(1), &full)
        .await?
        .is_none(),
      "the old partition must lose the row"
    );
    let moved = target_store
      .get_projected_row(&mut guard, &Handle::Int(1), &full)
      .await?
      .ok_or("the new partition must receive the row")?;
    assert_eq!(moved[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn failed_delete_does_not_maintain_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &source_store).await?;
    let mut target = table_meta();
    target.phys_table_id = 5120;
    target.tier_policy.write_policy = TierWritePolicy::ReadOnly;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: source_store.full_projection(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    );
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = read_only_route_host(host_store.meta().clone(), Rc::clone(&log), target);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert!(matches!(
      exec.next_chunk_with_host(&mut ctx, &mut host).await,
      Err(ExecError::ReadOnlyTier)
    ));
    assert!(
      !log.borrow().contains(&"index"),
      "a failed delete must not touch the custom index"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cross_partition_update_checks_the_target_secondary_unique_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, txn.handle(), &source_store).await?;
    let mut target_meta = meta_with_unique();
    target_meta.phys_table_id = 5120;
    let target_store = TableStore::new(target_meta.clone(), ColId::new(1))?;
    {
      let mut guard = txn.lease()?;
      target_store.insert(
        &mut guard,
        &Handle::Int(2),
        &[
          (ColId::new(1), int(2)),
          (ColId::new(2), text("b")),
          (ColId::new(3), int(0)),
        ],
      )?;
    }
    let full = source_store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: full,
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = read_only_route_host(
      host_store.meta().clone(),
      Rc::new(RefCell::new(Vec::new())),
      target_meta,
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let error = exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await
      .expect_err("the destination partition already owns the secondary key");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
